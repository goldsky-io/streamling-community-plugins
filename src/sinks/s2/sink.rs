//! S2 (s2.dev) sink - appends each Arrow row as a JSON record to an S2 stream.
//!
//! ## Configuration
//!
//! Required:
//! - access_token (secret) — supply via env STREAMLING__PLUGIN__S2_SINK__ACCESS_TOKEN
//!   when possible; YAML inlining is supported but logs WARN.
//! - basin — S2 basin name. Must already exist.
//! - Exactly one of:
//!   - stream — a fixed S2 stream name within the basin;
//!   - stream_template — a per-row stream name with `{column}` placeholders,
//!     e.g. `events/{tenant}` — records fan out across streams by the row's
//!     column values, composing with the s2_source's `stream_prefix`
//!     discovery on the read side. Placeholder columns must be non-null and
//!     stringify to a valid stream name that contains no '/' (values must
//!     not escape the template's namespace); a row that violates this fails
//!     the batch — and, since the host fails the pipeline on batch errors,
//!     upstream data must uphold it. Per-stream record order follows row
//!     order. Producers are created (and streams ensured) lazily per distinct
//!     resolved name; producers idle for five minutes are closed at
//!     checkpoint markers, so high-cardinality routing stays bounded.
//!
//! Optional:
//! - ensure_stream (default true) — create target streams if missing
//!   (idempotent): at init for a fixed `stream`, on first use per resolved
//!   `stream_template` name. Disable if the access token only has append
//!   scope, or when the basin has `create_stream_on_append` enabled — the
//!   natural pairing for `stream_template`, where the first append creates
//!   each stream server-side with no extra RPCs.
//! - endpoint — optional S2-compatible endpoint, useful for s2-lite.
//! - request_timeout_ms (default 5000) — per-request HTTP timeout passed to
//!   S2Config::with_request_timeout.
//! - linger_ms (default 5) - how long the SDK Producer waits for more records
//!   before flushing a partial batch.
//!
//! Each option can be overridden by the matching STREAMLING__PLUGIN__S2_SINK__<KEY>
//! env var; the env var wins when both are set.
//!
//! ## Metrics
//!
//! - `s2_sink.records_submitted` (count) — records handed to the Producer.
//! - `s2_sink.records_acknowledged` (count) — records durably appended.
//! - `s2_sink.pending_records` (gauge) — submitted-but-unacknowledged records.
//! - `s2_sink.checkpoint_flush_latency` (latency) — time spent draining
//!   pending acks at a checkpoint marker.
//! - `s2_sink.open_producers` (gauge) — producers currently open (template
//!   targets only; idle ones are closed at checkpoint markers).
//!
//! ## Delivery
//!
//! Each process_batch converts the incoming RecordBatch's rows into JSON
//! AppendRecords and submits them to the s2-sdk Producer. The Producer batches
//! records internally and uses an append session for high-throughput appends.
//! process_batch returns once records have been accepted by the Producer; the
//! checkpoint marker is the durability barrier.
//!
//! A checkpoint marker calls `Producer::flush` on every open producer before
//! returning, immediately cutting any partial batch (without waiting out
//! `linger`) so the dispatcher only acknowledges the checkpoint after S2 has
//! durably appended every record submitted before the marker. Termination
//! closes every Producer (flushing remaining records) and closes the S2 client.
//!
//! Every record carries a Debezium-style `dbz.op` header with the row kind
//! from streamling's `_gs_op` column (i→c, u→u, d→d — the same encoding as
//! streamling's Kafka sink), so CDC updates and deletes are distinguishable
//! out-of-band by consumers. The `_gs_op` column itself is stripped from the
//! JSON body: the header is the canonical channel, and internal plumbing
//! stays out of the payload.
//!
//! Delivery is at-least-once: appends are retried even when the outcome of a
//! previous attempt is unknown (AppendRetryPolicy::All), and a pipeline
//! restart replays from the last finalized checkpoint — either can duplicate
//! records on the stream.

use arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow::util::display::{ArrayFormatter, FormatOptions, array_value_to_string};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use s2_sdk::{
    producer::{AppendSessionStatus, Producer, ProducerConfig},
    types::{AppendRecord, AppendRetryPolicy, Header, RetryConfig, StreamName},
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use streamling_plugin::r#api::PluginStateBackendFactory;
use streamling_plugin::api::{STREAMLING_COLUMN_NAME_OP, SupportsGracefulShutdown};
use streamling_plugin::r#async::PluginAsyncRuntimeObj;
use streamling_plugin::ffi::PluginMetricsRecorder;
use streamling_plugin::{CheckpointEpoch, PluginError, PluginInitializationError, SinkPlugin};
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};

use crate::sinks::s2::config::{S2SinkConfig, Segment, StreamTarget, parse_config};
use crate::utils::plugin_options::{PluginOptions, configuration_error};
use crate::utils::record_batch_json;
use crate::utils::s2::{DBZ_OP_HEADER, dbz_op_from_row_kind, s2_client};

/// Idle template producers are closed at checkpoint markers after this long
/// without a submit, so high-cardinality routing does not grow the producer
/// map (and its append sessions) without bound.
const PRODUCER_IDLE_TTL: Duration = Duration::from_secs(300);

struct TrackedProducer {
    producer: Arc<Producer>,
    reported_acked: u64,
    last_used: tokio::time::Instant,
}

impl TrackedProducer {
    fn new(producer: Producer) -> Self {
        Self {
            producer: Arc::new(producer),
            reported_acked: 0,
            last_used: tokio::time::Instant::now(),
        }
    }

    /// Advances `reported_acked` to `acked` and returns records durably
    /// acknowledged since the last report.
    fn record_acked(&mut self, acked: u64) -> u64 {
        let delta = acked.saturating_sub(self.reported_acked);
        self.reported_acked = self.reported_acked.max(acked);
        delta
    }

    /// Returns records durably acknowledged since the last report for this
    /// producer.
    fn take_newly_acked(&mut self) -> u64 {
        self.record_acked(self.producer.state().acked_records)
    }
}

/// One producer per target stream, created lazily as template streams are
/// first resolved. A fixed `stream` is pre-populated at initialization.
struct SinkState {
    /// Underlying S2 client; closed on terminate to tear down pooled
    /// connections immediately.
    client: s2_sdk::S2,
    /// Control-plane handle with the SDK's default (finite) retries:
    /// ensure_stream runs on the record-submit path for template streams, and
    /// unbounded retries there would wedge the sink (and with it checkpoint
    /// and terminate handling) instead of surfacing an error.
    ensure_basin: s2_sdk::S2Basin,
    /// Data-plane handle with unbounded append retries — appends must not be
    /// dropped; the checkpoint barrier bounds the exposure. Derived from
    /// `ensure_basin` via `with_retry`, sharing `client`'s HTTP/2 pool.
    producer_basin: s2_sdk::S2Basin,
    producer_config: ProducerConfig,
    ensure_stream: bool,
    producers: Mutex<HashMap<StreamName, TrackedProducer>>,
}

impl SinkState {
    fn lock_producers(&self) -> MutexGuard<'_, HashMap<StreamName, TrackedProducer>> {
        self.producers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Removes and returns open producers that have no unacknowledged records
    /// and have not been submitted to for `PRODUCER_IDLE_TTL`.
    fn take_idle_producers(&self) -> Vec<(StreamName, TrackedProducer)> {
        self.lock_producers()
            .extract_if(|_, p| {
                let state = p.producer.state();
                state.is_open()
                    && state.unacked_records == 0
                    && p.last_used.elapsed() >= PRODUCER_IDLE_TTL
            })
            .collect()
    }

    /// Returns the producer handle for `stream`, ensuring the stream and
    /// opening its producer lazily on first use without holding the producer
    /// map lock across network I/O.
    async fn ensure_producer(&self, stream: &StreamName) -> Result<Arc<Producer>, PluginError> {
        {
            let mut producers = self.lock_producers();
            if let Some(tracked) = producers.get_mut(stream) {
                tracked.last_used = tokio::time::Instant::now();
                return Ok(tracked.producer.clone());
            }
        }

        if self.ensure_stream {
            self.ensure_basin
                .ensure_stream(stream.clone())
                .await
                .map_err(|e| {
                    PluginError::Internal(format!("failed to ensure S2 stream '{stream}': {e}"))
                })?;
        }

        let mut producers = self.lock_producers();
        if let Some(tracked) = producers.get_mut(stream) {
            tracked.last_used = tokio::time::Instant::now();
            return Ok(tracked.producer.clone());
        }
        let producer = self
            .producer_basin
            .stream(stream.clone())
            .producer(self.producer_config.clone())
            .map_err(|e| {
                PluginError::Internal(format!(
                    "failed to open S2 Producer for stream '{stream}': {e}"
                ))
            })?;
        let tracked = TrackedProducer::new(producer);
        let handle = tracked.producer.clone();
        producers.insert(stream.clone(), tracked);
        info!(stream = %stream, "S2 sink opened producer for stream");
        Ok(handle)
    }
}

pub struct S2Sink {
    config: S2SinkConfig,
    access_token: String,
    /// Log/error label: `basin/stream` or `basin/<template>`.
    stream_id: String,
    state: OnceCell<SinkState>,
    metrics: PluginMetricsRecorder,
    running: Arc<AtomicBool>,
}

impl S2Sink {
    pub fn new(
        _schema: SchemaRef,
        _rt: PluginAsyncRuntimeObj,
        _state_backend_factory: PluginStateBackendFactory,
        metric_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError> {
        let opts = PluginOptions::new(options, "s2_sink", "STREAMLING__PLUGIN__S2_SINK");
        let config = parse_config(&opts).map_err(configuration_error)?;
        let access_token = opts.get_secret("access_token").ok_or_else(|| {
            PluginInitializationError::Configuration(
                "s2_sink: access_token is not specified".into(),
            )
        })?;
        let stream_id = match &config.target {
            StreamTarget::Fixed(stream) => format!("{}/{stream}", config.basin),
            StreamTarget::Template(_) => format!(
                "{}/{}",
                config.basin,
                opts.get_or("stream_template", "<template>")
            ),
        };

        Ok(S2Sink {
            config,
            access_token,
            stream_id,
            state: OnceCell::new(),
            metrics: metric_recorder,
            running: Arc::new(AtomicBool::new(true)),
        })
    }

    fn state(&self) -> Result<&SinkState, PluginError> {
        self.state
            .get()
            .ok_or_else(|| PluginError::Internal("S2 sink is not initialized".to_string()))
    }

    fn with_stream_context(&self, e: PluginError) -> PluginError {
        match e {
            PluginError::Internal(msg) => {
                PluginError::Internal(format!("stream '{}': {}", self.stream_id, msg))
            }
            other => other,
        }
    }

    /// Resolves each record's target stream and groups them into consecutive
    /// same-stream runs (preserving per-stream order); a fixed target is one
    /// run.
    fn route(
        &self,
        records: Vec<AppendRecord>,
        batch: &RecordBatch,
    ) -> Result<Vec<(StreamName, Vec<AppendRecord>)>, PluginError> {
        match &self.config.target {
            StreamTarget::Fixed(stream) => Ok(vec![(stream.clone(), records)]),
            StreamTarget::Template(segments) => {
                let streams = resolve_streams(segments, batch)?;
                // Routing determines where data lands: zipping a mismatched
                // stream list would silently truncate and misroute records.
                if streams.len() != records.len() {
                    return Err(PluginError::Internal(format!(
                        "resolved stream count {} does not match record count {}",
                        streams.len(),
                        records.len()
                    )));
                }
                Ok(group_by_stream(records, streams))
            }
        }
    }

    /// Submits each run of records to its stream's producer.
    async fn submit_records(
        &self,
        runs: Vec<(StreamName, Vec<AppendRecord>)>,
    ) -> Result<(usize, u64), PluginError> {
        let state = self.state()?;

        // Surface asynchronous failures on any open producer early (even when
        // the current batch routes only to sibling streams).
        if let Some((stream, err)) = state.lock_producers().iter().find_map(|(stream, p)| {
            p.producer
                .state()
                .into_failure()
                .map(|e| (stream.clone(), e))
        }) {
            return Err(PluginError::Internal(format!(
                "stream '{stream}': failed to append pending S2 Producer record: {err}"
            )));
        }

        for (stream, run) in runs {
            let producer = state.ensure_producer(&stream).await?;
            for record in run {
                let _ticket = producer.submit(record).await.map_err(|e| {
                    PluginError::Internal(format!(
                        "failed to submit record to S2 Producer for stream '{stream}': {e}"
                    ))
                })?;
            }
        }

        let (pending_records, acknowledged_records) =
            state
                .lock_producers()
                .values_mut()
                .fold((0usize, 0u64), |(pending, acked), p| {
                    let snapshot = p.producer.state();
                    (
                        pending + snapshot.unacked_records,
                        acked + p.record_acked(snapshot.acked_records),
                    )
                });
        Ok((pending_records, acknowledged_records))
    }

    /// Flushes every producer with pending work concurrently so all records
    /// submitted before the checkpoint marker are durably appended.
    async fn flush_pending_records(&self) -> Result<u64, PluginError> {
        let state = self.state()?;
        let mut targets = Vec::new();
        let mut failed = None;
        for (stream, p) in state.lock_producers().iter() {
            let snapshot = p.producer.state();
            match snapshot.status {
                AppendSessionStatus::Open if snapshot.unacked_records == 0 => {}
                AppendSessionStatus::Open | AppendSessionStatus::Closing => {
                    targets.push((stream.clone(), p.producer.clone()));
                }
                AppendSessionStatus::Closed => {}
                AppendSessionStatus::Failed(err) => {
                    failed = failed.or_else(|| Some((stream.clone(), err)));
                }
            }
        }

        // join_all, not try_join_all: flush every active stream to completion
        // so a failure on one does not leave sibling streams half-flushed.
        let results =
            futures::future::join_all(targets.into_iter().map(|(stream, producer)| async move {
                producer.flush().await.map_err(|e| {
                    PluginError::Internal(format!(
                        "stream '{stream}': failed to flush S2 Producer: {e}"
                    ))
                })
            }))
            .await;
        results.into_iter().collect::<Result<(), _>>()?;
        if let Some((stream, err)) = failed {
            return Err(PluginError::Internal(format!(
                "stream '{stream}': failed to flush S2 Producer: {err}"
            )));
        }

        let flushed_records = state
            .lock_producers()
            .values_mut()
            .map(TrackedProducer::take_newly_acked)
            .sum();
        Ok(flushed_records)
    }

    async fn process_batch_inner(&self, batch: RecordBatch) -> Result<(), PluginError> {
        let ops = dbz_ops_from_batch(&batch)?;
        let payload = without_op_column(&batch)?;
        let json_rows = record_batch_json::record_batch_to_line_delimited_json(&payload, false)
            .map_err(|e| PluginError::Internal(format!("failed to convert batch to JSON: {e}")))?;
        let total = json_rows.len();
        let records = append_records_from_json_rows(json_rows, &ops)?;
        let runs = self.route(records, &batch)?;
        let (pending_records, acknowledged_records) = self.submit_records(runs).await?;

        self.metrics
            .record_count("s2_sink.records_submitted", total as u64);
        self.metrics
            .record_count("s2_sink.records_acknowledged", acknowledged_records);
        self.metrics
            .record_gauge("s2_sink.pending_records", pending_records as u64);

        debug!(
            stream_id = %self.stream_id,
            rows = total,
            acknowledged_records,
            pending_records,
            "Submitted records to S2 Producer"
        );
        Ok(())
    }

    async fn process_checkpoint_marker_inner(
        &self,
        epoch: CheckpointEpoch,
    ) -> Result<(), PluginError> {
        let flush_started_at = std::time::Instant::now();
        let flushed_records = self.flush_pending_records().await?;
        self.metrics.record_latency(
            "s2_sink.checkpoint_flush_latency",
            flush_started_at.elapsed(),
        );
        self.metrics
            .record_count("s2_sink.records_acknowledged", flushed_records);
        self.metrics.record_gauge("s2_sink.pending_records", 0);

        // The flush above emptied every pending queue, so this is a safe
        // point to close template producers that have gone idle. The fixed
        // target keeps its single producer for the sink's lifetime.
        if matches!(self.config.target, StreamTarget::Template(_)) {
            let state = self.state()?;
            for (stream, producer_state) in state.take_idle_producers() {
                if let Err(e) = producer_state.producer.close().await {
                    warn!(stream = %stream, error = %e, "failed to close idle S2 Producer");
                }
                info!(stream = %stream, "S2 sink closed idle producer");
            }
            self.metrics.record_gauge(
                "s2_sink.open_producers",
                state.lock_producers().len() as u64,
            );
        }

        info!(
            stream_id = %self.stream_id,
            ?epoch,
            flushed_records,
            "S2 sink flushed pending records for checkpoint marker"
        );
        Ok(())
    }
}

/// Groups row-ordered (record, stream) pairs into runs of consecutive
/// same-stream records, preserving per-stream order.
fn group_by_stream(
    records: Vec<AppendRecord>,
    streams: Vec<StreamName>,
) -> Vec<(StreamName, Vec<AppendRecord>)> {
    let mut runs: Vec<(StreamName, Vec<AppendRecord>)> = Vec::new();
    for (record, stream) in records.into_iter().zip(streams) {
        match runs.last_mut() {
            Some((last, run)) if *last == stream => run.push(record),
            _ => runs.push((stream, vec![record])),
        }
    }
    runs
}

#[async_trait]
impl SupportsGracefulShutdown for S2Sink {
    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    async fn terminate(&self) -> Result<(), PluginError> {
        self.running.store(false, Ordering::SeqCst);

        let Some(state) = self.state.get() else {
            return Ok(());
        };
        let producers: Vec<(StreamName, TrackedProducer)> =
            state.lock_producers().drain().collect();

        let results = futures::future::join_all(producers.into_iter().map(
            |(stream, mut producer_state)| async move {
                producer_state.producer.close().await.map_err(|e| {
                    PluginError::Internal(format!(
                        "stream '{stream}': failed to close S2 Producer: {e}"
                    ))
                })?;
                Ok(producer_state.take_newly_acked())
            },
        ))
        .await;

        state.client.close();

        let flushed_records: u64 = results.into_iter().sum::<Result<u64, _>>()?;

        info!(
            stream_id = %self.stream_id,
            flushed_records,
            "S2 sink terminated after closing Producers"
        );
        Ok(())
    }
}

#[async_trait]
impl SinkPlugin for S2Sink {
    async fn initialize(&self) -> Result<(), PluginError> {
        self.state
            .get_or_try_init(|| async {
                // Appends retry without bound — a record handed to the sink
                // must not be dropped, and the checkpoint barrier bounds the
                // exposure. Control-plane calls (ensure_stream) keep the
                // SDK's finite default so failures surface instead of
                // wedging the submit path. Both handles share one HTTP/2
                // connection pool via `S2Basin::with_retry`.
                let client = s2_client(
                    self.access_token.clone(),
                    self.config.request_timeout,
                    self.config.endpoints.clone(),
                )?;
                let ensure_basin = client.basin(self.config.basin.clone());
                let producer_basin = ensure_basin
                    .with_retry(
                        RetryConfig::new()
                            .with_max_attempts(u32::MAX)
                            .with_min_base_delay(Duration::from_millis(250))
                            .with_max_base_delay(Duration::from_secs(15))
                            .with_append_retry_policy(AppendRetryPolicy::All),
                    )
                    .map_err(|e| PluginError::Internal(format!("invalid S2 retry config: {e}")))?;

                let state = SinkState {
                    client,
                    ensure_basin,
                    producer_basin,
                    producer_config: ProducerConfig::new().with_linger(self.config.linger),
                    ensure_stream: self.config.ensure_stream,
                    producers: Mutex::new(HashMap::new()),
                };
                // A fixed stream is ensured and its producer opened up front,
                // so configuration problems fail initialization rather than
                // the first batch. Template streams are only known per row;
                // they are ensured and opened lazily on first use.
                if let StreamTarget::Fixed(stream) = &self.config.target {
                    state
                        .ensure_producer(stream)
                        .await
                        .map_err(|e| self.with_stream_context(e))?;
                }

                info!(
                    stream_id = %self.stream_id,
                    ensure_stream = self.config.ensure_stream,
                    request_timeout = ?self.config.request_timeout,
                    linger = ?self.config.linger,
                    "S2 sink initialized successfully"
                );
                Ok(state)
            })
            .await?;
        Ok(())
    }

    async fn process_batch(&self, batch: RecordBatch) -> Result<(), PluginError> {
        if !self.is_running() {
            return Err(PluginError::Internal(
                "S2 sink is not running, cannot process batch".to_string(),
            ));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.process_batch_inner(batch)
            .await
            .map_err(|e| self.with_stream_context(e))
    }

    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError> {
        self.process_checkpoint_marker_inner(epoch)
            .await
            .map_err(|e| self.with_stream_context(e))
    }

    async fn process_checkpoint_finalizer(
        &self,
        _epoch: CheckpointEpoch,
    ) -> Result<(), PluginError> {
        Ok(())
    }
}

/// Maps the batch's `_gs_op` row kinds to Debezium ops (i→c, u→u, d→d).
/// The column is required — streamling delivers it with every sink batch,
/// and silently omitting the header would degrade CDC updates/deletes to
/// inserts on the read side.
pub(crate) fn dbz_ops_from_batch(batch: &RecordBatch) -> Result<Vec<&'static str>, PluginError> {
    fn to_op(value: &str) -> Result<&'static str, PluginError> {
        dbz_op_from_row_kind(value).ok_or_else(|| {
            PluginError::Internal(format!(
                "invalid '{}' row kind '{}' (expected i/u/d)",
                STREAMLING_COLUMN_NAME_OP, value
            ))
        })
    }

    let column = batch
        .column_by_name(STREAMLING_COLUMN_NAME_OP)
        .ok_or_else(|| {
            PluginError::Internal(format!(
                "batch is missing the '{}' column",
                STREAMLING_COLUMN_NAME_OP
            ))
        })?;
    if let Some(strings) = column.as_any().downcast_ref::<StringArray>() {
        strings.iter().map(|op| to_op(op.unwrap_or(""))).collect()
    } else {
        // Other string encodings (e.g. dictionary) — render per row.
        (0..column.len())
            .map(|row| {
                if column.is_null(row) {
                    return to_op("");
                }
                let value = array_value_to_string(column, row).map_err(|e| {
                    PluginError::Internal(format!(
                        "failed to read '{}' at row {}: {}",
                        STREAMLING_COLUMN_NAME_OP, row, e
                    ))
                })?;
                to_op(&value)
            })
            .collect()
    }
}

/// Projects out the `_gs_op` column: the row kind travels as a record
/// header, not payload.
pub(crate) fn without_op_column(batch: &RecordBatch) -> Result<RecordBatch, PluginError> {
    let Ok(op_index) = batch.schema().index_of(STREAMLING_COLUMN_NAME_OP) else {
        return Ok(batch.clone());
    };
    let keep: Vec<usize> = (0..batch.num_columns())
        .filter(|index| *index != op_index)
        .collect();
    batch.project(&keep).map_err(PluginError::ArrowError)
}

/// Resolves the target stream name for each row of the batch. Placeholder
/// columns must exist, be non-null, and yield a valid stream name.
pub(crate) fn resolve_streams(
    segments: &[Segment],
    batch: &RecordBatch,
) -> Result<Vec<StreamName>, PluginError> {
    // One formatter per placeholder column for the whole batch — building
    // one per row (as `array_value_to_string` would) is measurable on the
    // per-record path.
    let format_options = FormatOptions::default();
    let columns: HashMap<&str, (&ArrayRef, ArrayFormatter)> = segments
        .iter()
        .filter_map(|segment| match segment {
            Segment::Column(name) => Some(name.as_str()),
            Segment::Literal(_) => None,
        })
        .map(|name| {
            let column = batch.column_by_name(name).ok_or_else(|| {
                PluginError::Internal(format!(
                    "s2_sink: stream_template column '{name}' not found in batch"
                ))
            })?;
            let formatter =
                ArrayFormatter::try_new(column.as_ref(), &format_options).map_err(|e| {
                    PluginError::Internal(format!(
                        "s2_sink: cannot render stream_template column '{name}': {e}"
                    ))
                })?;
            Ok((name, (column, formatter)))
        })
        .collect::<Result<_, PluginError>>()?;

    // Template columns are typically low-cardinality; memoize the rendered
    // name → parsed StreamName so repeated rows skip validation.
    let mut parsed: HashMap<String, StreamName> = HashMap::new();
    let mut resolved = Vec::with_capacity(batch.num_rows());
    let mut name = String::new();
    for row in 0..batch.num_rows() {
        name.clear();
        for segment in segments {
            match segment {
                Segment::Literal(literal) => name.push_str(literal),
                Segment::Column(column) => {
                    let (array, formatter) = &columns[column.as_str()];
                    if array.is_null(row) {
                        return Err(PluginError::Internal(format!(
                            "s2_sink: stream_template column '{column}' is null at row {row}"
                        )));
                    }
                    let start = name.len();
                    formatter.value(row).write(&mut name).map_err(|e| {
                        PluginError::Internal(format!(
                            "s2_sink: failed to render stream_template column \
                             '{column}' at row {row}: {e}"
                        ))
                    })?;
                    // '/' delimits the S2 stream namespace; a value containing
                    // it would escape the template's intended prefix (e.g.
                    // tenant "a/b" under "events/{tenant}" landing in
                    // "events/a/b", visible to a reader of "events/a").
                    if name[start..].contains('/') {
                        return Err(PluginError::Internal(format!(
                            "s2_sink: stream_template column '{column}' value '{}' at \
                             row {row} contains '/', which would escape the stream namespace",
                            &name[start..]
                        )));
                    }
                }
            }
        }
        if let Some(stream) = parsed.get(&name) {
            resolved.push(stream.clone());
            continue;
        }
        let stream: StreamName = name.parse().map_err(|e| {
            PluginError::Internal(format!(
                "s2_sink: stream_template resolved to invalid stream name '{name}': {e}"
            ))
        })?;
        parsed.insert(name.clone(), stream.clone());
        resolved.push(stream);
    }
    Ok(resolved)
}

pub(crate) fn append_records_from_json_rows(
    json_rows: Vec<bytes::Bytes>,
    ops: &[&'static str],
) -> Result<Vec<AppendRecord>, PluginError> {
    if ops.len() != json_rows.len() {
        return Err(PluginError::Internal(format!(
            "op count {} does not match row count {}",
            ops.len(),
            json_rows.len()
        )));
    }
    json_rows
        .into_iter()
        .zip(ops)
        .map(|(row, op)| {
            let row_len = row.len();
            let record = AppendRecord::new(row).with_headers([Header::new(DBZ_OP_HEADER, *op)]);
            record.validate().map_err(|e| {
                PluginError::Internal(format!(
                    "failed to build S2 AppendRecord (row {} bytes): {}",
                    row_len, e
                ))
            })?;
            Ok(record)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sinks::s2::config::parse_stream_template;
    use arrow::array::{ArrayRef, Int64Array};
    use arrow_schema::{Field, Schema};

    #[test]
    fn test_empty_rows_produce_no_append_records() {
        let records = append_records_from_json_rows(Vec::new(), &[]).expect("convert empty");
        assert!(records.is_empty());
    }

    #[test]
    fn test_json_rows_are_converted_to_append_records_in_order() {
        let rows = vec![
            bytes::Bytes::from_static(br#"{"id":1}"#),
            bytes::Bytes::from_static(br#"{"id":2}"#),
        ];
        let records = append_records_from_json_rows(rows, &["c", "c"]).expect("convert rows");

        assert_eq!(records.len(), 2);
        assert_eq!(records[0].body().as_ref(), br#"{"id":1}"#);
        assert_eq!(records[1].body().as_ref(), br#"{"id":2}"#);
    }

    #[test]
    fn test_oversized_json_row_returns_error() {
        let rows = vec![bytes::Bytes::from(vec![b'y'; 1024 * 1024])];
        let err =
            append_records_from_json_rows(rows, &["c"]).expect_err("oversized row should fail");

        assert!(
            err.to_string().contains("failed to build S2 AppendRecord"),
            "unexpected error: {err}"
        );
    }

    fn op_batch(ops: Vec<&str>) -> RecordBatch {
        let rows = ops.len();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new(
                    STREAMLING_COLUMN_NAME_OP,
                    arrow_schema::DataType::Utf8,
                    false,
                ),
                Field::new("id", arrow_schema::DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(ops)) as ArrayRef,
                Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef,
            ],
        )
        .expect("valid batch")
    }

    fn routing_batch() -> RecordBatch {
        use arrow::array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("tenant", DataType::Utf8, true),
                Field::new("id", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("acme"), Some("globex"), None])),
                Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            ],
        )
        .expect("valid batch")
    }

    #[test]
    fn test_gs_op_maps_to_dbz_ops() {
        let ops = dbz_ops_from_batch(&op_batch(vec!["i", "u", "d"])).expect("map ops");
        assert_eq!(ops, vec!["c", "u", "d"]);

        let err = dbz_ops_from_batch(&op_batch(vec!["x"])).expect_err("invalid op should fail");
        assert!(err.to_string().contains("row kind"), "got {err}");
    }

    #[test]
    fn test_dictionary_encoded_op_column_is_supported() {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;
        let ops: DictionaryArray<Int32Type> = vec!["i", "d", "i"].into_iter().collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                STREAMLING_COLUMN_NAME_OP,
                ops.data_type().clone(),
                false,
            )])),
            vec![Arc::new(ops) as ArrayRef],
        )
        .expect("valid batch");
        assert_eq!(
            dbz_ops_from_batch(&batch).expect("map ops"),
            vec!["c", "d", "c"]
        );
    }

    #[test]
    fn test_batch_without_op_column_is_an_error() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef],
        )
        .expect("valid batch");
        let err = dbz_ops_from_batch(&batch).expect_err("missing op column should fail");
        assert!(err.to_string().contains("missing"), "got {err}");
    }

    #[test]
    fn test_op_column_is_stripped_from_payload() {
        let payload = without_op_column(&op_batch(vec!["i"])).expect("project");
        assert_eq!(payload.num_columns(), 1);
        assert_eq!(payload.schema().field(0).name(), "id");
    }

    #[test]
    fn test_ops_become_dbz_op_headers() {
        let rows = vec![
            bytes::Bytes::from_static(br#"{"id":1}"#),
            bytes::Bytes::from_static(br#"{"id":2}"#),
        ];
        let records = append_records_from_json_rows(rows, &["c", "d"]).expect("convert rows");

        let headers = records[1].headers();
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].name.as_ref(), DBZ_OP_HEADER.as_bytes());
        assert_eq!(headers[0].value.as_ref(), b"d");

        let err = append_records_from_json_rows(
            vec![bytes::Bytes::from_static(br#"{"id":1}"#)],
            &["c", "d"],
        )
        .expect_err("mismatched op count should fail");
        assert!(err.to_string().contains("does not match"), "got {err}");
    }

    #[test]
    fn test_resolves_stream_names_per_row() {
        let segments = parse_stream_template("events/{tenant}/{id}").expect("valid template");
        let streams =
            resolve_streams(&segments, &routing_batch().slice(0, 2)).expect("resolvable rows");
        let names: Vec<String> = streams.iter().map(ToString::to_string).collect();
        assert_eq!(names, vec!["events/acme/1", "events/globex/2"]);
    }

    fn offline_sink_state(linger: Duration) -> SinkState {
        use s2_sdk::S2;
        use s2_sdk::types::{BasinName, S2Config, S2Endpoints};

        let s2 = S2::new(
            S2Config::new("token")
                .with_endpoints(S2Endpoints::single("http://127.0.0.1:1").unwrap()),
        )
        .expect("offline client");
        let basin: BasinName = "test-basin".parse().expect("valid basin");
        SinkState {
            client: s2.clone(),
            ensure_basin: s2.basin(basin.clone()),
            producer_basin: s2.basin(basin),
            producer_config: ProducerConfig::new().with_linger(linger),
            ensure_stream: false,
            producers: Mutex::new(HashMap::new()),
        }
    }

    fn offline_initialized_sink(linger: Duration) -> S2Sink {
        use crate::utils::test_support;

        let config = parse_config(&PluginOptions::for_test(
            "s2_sink",
            "STREAMLING__PLUGIN__S2_SINK_UNIT_TEST",
            &[
                ("basin", "test-basin"),
                ("stream_template", "events/{tenant}"),
                ("ensure_stream", "false"),
            ],
        ))
        .expect("valid test config");
        let state = OnceCell::new();
        state
            .set(offline_sink_state(linger))
            .ok()
            .expect("state unset");
        S2Sink {
            config,
            access_token: "token".to_string(),
            stream_id: "test-basin/events/{tenant}".to_string(),
            state,
            metrics: test_support::metrics_recorder(),
            running: Arc::new(AtomicBool::new(true)),
        }
    }

    #[test]
    fn test_group_by_stream_preserves_consecutive_runs() {
        let mk = |s: &str| s.parse::<StreamName>().expect("valid stream");
        let records = (0..4)
            .map(|i| AppendRecord::new(format!("{i}")))
            .collect::<Vec<_>>();
        let streams = vec![mk("a"), mk("a"), mk("b"), mk("a")];
        let runs = group_by_stream(records, streams);

        let summary: Vec<(&str, Vec<&[u8]>)> = runs
            .iter()
            .map(|(s, r)| {
                (
                    s.as_ref(),
                    r.iter().map(|rec| rec.body().as_ref()).collect(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("a", vec![b"0".as_slice(), b"1".as_slice()]),
                ("b", vec![b"2".as_slice()]),
                ("a", vec![b"3".as_slice()]),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_idle_producers_evicts_only_open_empty_expired_producers() {
        // Long linger keeps offline `pending` buffered in memory with zero network I/O.
        let state = offline_sink_state(Duration::from_secs(3600));

        let idle: StreamName = "idle".parse().expect("valid stream");
        let active: StreamName = "active".parse().expect("valid stream");
        let pending: StreamName = "pending".parse().expect("valid stream");
        let failed: StreamName = "failed".parse().expect("valid stream");

        state.ensure_producer(&idle).await.expect("open idle");
        state.ensure_producer(&active).await.expect("open active");
        let pending_p = state.ensure_producer(&pending).await.expect("open pending");
        let _ticket = pending_p
            .submit(AppendRecord::new("in-flight"))
            .await
            .expect("accept pending record");
        let failed_p = state.ensure_producer(&failed).await.expect("open failed");
        let _ticket = failed_p
            .submit(AppendRecord::new("will-abort"))
            .await
            .expect("accept record before abort");
        failed_p.abort();
        assert!(failed_p.state().failure().is_some());

        tokio::time::advance(PRODUCER_IDLE_TTL).await;
        state
            .lock_producers()
            .get_mut(&active)
            .expect("active exists")
            .last_used = tokio::time::Instant::now();

        let evicted = state.take_idle_producers();
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].0.as_ref(), "idle");
        {
            let producers = state.lock_producers();
            assert!(!producers.contains_key(&idle));
            assert!(producers.contains_key(&active));
            assert!(
                producers.contains_key(&pending),
                "producer with unacked records must not be evicted"
            );
            assert!(
                producers.contains_key(&failed),
                "failed producer must not be silently evicted"
            );
        }
        state.client.close();
    }

    #[tokio::test]
    async fn test_submit_records_fails_fast_on_failed_sibling() {
        let sink = offline_initialized_sink(Duration::from_secs(3600));
        let state = sink.state().expect("initialized");

        let healthy: StreamName = "healthy".parse().expect("valid stream");
        let broken: StreamName = "broken".parse().expect("valid stream");
        let healthy_p = state.ensure_producer(&healthy).await.expect("open healthy");
        let broken_p = state.ensure_producer(&broken).await.expect("open broken");
        let _ticket = broken_p
            .submit(AppendRecord::new("boom"))
            .await
            .expect("accept before abort");
        broken_p.abort();

        let err = sink
            .submit_records(vec![(healthy.clone(), vec![AppendRecord::new("{}")])])
            .await
            .expect_err("failed sibling must abort batch before submitting");
        assert!(
            err.to_string().contains("stream 'broken'"),
            "expected failing sibling name in error, got: {err}"
        );
        assert_eq!(
            healthy_p.state().unacked_records,
            0,
            "must not submit records to healthy sibling after detecting a failed producer"
        );
        state.client.close();
    }

    #[tokio::test]
    async fn test_flush_pending_records_skips_idle_and_surfaces_failed_producer() {
        let sink = offline_initialized_sink(Duration::from_secs(3600));
        let state = sink.state().expect("initialized");

        assert_eq!(sink.flush_pending_records().await.expect("empty map"), 0);

        let idle: StreamName = "idle".parse().expect("valid stream");
        state.ensure_producer(&idle).await.expect("open idle");
        assert_eq!(
            sink.flush_pending_records()
                .await
                .expect("idle open producer skips network flush"),
            0
        );

        let broken: StreamName = "broken".parse().expect("valid stream");
        let broken_p = state.ensure_producer(&broken).await.expect("open broken");
        let _ticket = broken_p
            .submit(AppendRecord::new("boom"))
            .await
            .expect("accept before abort");
        broken_p.abort();

        let err = sink
            .flush_pending_records()
            .await
            .expect_err("failed producer must fail checkpoint flush");
        assert!(
            err.to_string()
                .contains("stream 'broken': failed to flush S2 Producer"),
            "unexpected error: {err}"
        );
        state.client.close();
    }

    #[tokio::test]
    async fn test_terminate_drains_and_closes_client_even_when_a_producer_failed() {
        let sink = offline_initialized_sink(Duration::from_secs(3600));
        let state = sink.state().expect("initialized");

        let idle: StreamName = "idle".parse().expect("valid stream");
        let broken: StreamName = "broken".parse().expect("valid stream");
        state.ensure_producer(&idle).await.expect("open idle");
        let broken_p = state.ensure_producer(&broken).await.expect("open broken");
        let _ticket = broken_p
            .submit(AppendRecord::new("boom"))
            .await
            .expect("accept before abort");
        broken_p.abort();

        let err = sink
            .terminate()
            .await
            .expect_err("failed producer should propagate from terminate");
        assert!(
            err.to_string()
                .contains("stream 'broken': failed to close S2 Producer"),
            "unexpected error: {err}"
        );
        assert!(!sink.is_running());
        assert!(state.lock_producers().is_empty());

        let after: StreamName = "after".parse().expect("valid stream");
        let open_err = state
            .producer_basin
            .stream(after)
            .producer(ProducerConfig::new())
            .expect_err("client must be closed even when producer close failed");
        assert!(
            matches!(open_err, s2_sdk::error::AppendError::ClientClosed(_)),
            "expected ClientClosed, got: {open_err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_tracked_producer_record_acked_is_monotonic() {
        let state = offline_sink_state(Duration::from_secs(3600));
        let producer = state
            .producer_basin
            .stream("s".parse().unwrap())
            .producer(ProducerConfig::new())
            .unwrap();
        let mut tracked = TrackedProducer::new(producer);
        assert_eq!(tracked.record_acked(0), 0);
        assert_eq!(tracked.record_acked(5), 5);
        assert_eq!(tracked.record_acked(5), 0);
        assert_eq!(tracked.record_acked(12), 7);
        assert_eq!(tracked.record_acked(10), 0);
        assert_eq!(tracked.record_acked(12), 0);
        assert_eq!(tracked.record_acked(15), 3);
        state.client.close();
    }

    #[test]
    fn test_placeholder_values_must_not_escape_the_namespace() {
        use arrow::array::StringArray;
        use arrow_schema::{DataType, Schema};
        let segments = parse_stream_template("events/{tenant}").expect("valid template");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "tenant",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["acme/evil"]))],
        )
        .expect("valid batch");
        let err = resolve_streams(&segments, &batch).expect_err("'/' in value should fail");
        assert!(err.to_string().contains("escape"), "got {err}");
    }

    #[test]
    fn test_constructor_rejects_bad_config() {
        use crate::utils::test_support;

        let new_sink = |pairs: &[(&str, &str)]| {
            S2Sink::new(
                Arc::new(Schema::new(vec![Field::new(
                    "id",
                    arrow_schema::DataType::Int64,
                    false,
                )])),
                test_support::async_runtime(),
                test_support::state_backend_factory("test_s2_sink"),
                test_support::metrics_recorder(),
                pairs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            )
        };

        let ok = &[
            ("basin", "my-basin"),
            ("stream", "events"),
            ("access_token", "token"),
        ];
        assert!(new_sink(ok).is_ok());
        for bad in [
            vec![("stream", "events"), ("access_token", "token")], // no basin
            vec![("basin", "my-basin"), ("access_token", "token")], // no target
            vec![("basin", "my-basin"), ("stream", "events")],     // no access_token
            vec![
                ("basin", "my-basin"),
                ("stream_template", "e/{ten"), // unclosed
                ("access_token", "token"),
            ],
            vec![
                ("basin", "my-basin"),
                ("stream", "a"),
                ("stream_template", "b/{c}"),
                ("access_token", "token"),
            ],
        ] {
            let err = new_sink(&bad).err().expect("bad config must fail");
            assert!(matches!(
                err,
                PluginInitializationError::Configuration(_)
                    | PluginInitializationError::Execution(_)
            ));
        }
    }

    #[test]
    fn test_resolve_errors_are_specific() {
        let segments = parse_stream_template("events/{tenant}").expect("valid template");

        let err =
            resolve_streams(&segments, &routing_batch()).expect_err("null tenant should fail");
        assert!(err.to_string().contains("null at row 2"), "got {err}");

        let missing = parse_stream_template("events/{nope}").expect("valid template");
        let err = resolve_streams(&missing, &routing_batch()).expect_err("missing column");
        assert!(err.to_string().contains("'nope' not found"), "got {err}");

        // "." is not a valid S2 stream name.
        use arrow::array::StringArray;
        use arrow_schema::{DataType, Field, Schema};
        let dot_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "tenant",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["."]))],
        )
        .expect("valid batch");
        let err = resolve_streams(&segments[1..], &dot_batch).expect_err("invalid name");
        assert!(err.to_string().contains("invalid stream name"), "got {err}");
    }
}
