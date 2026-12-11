//! Per-stream background readers over long-lived S2 read sessions.
//!
//! Each active stream gets one task that tails the stream via
//! `S2Stream::read_batch_session` (the SDK resumes the session transparently on
//! retryable errors; the task reopens it with backoff otherwise) and pushes
//! record batches into a bounded channel — when the channel is full the task
//! stops pulling from S2, giving natural backpressure. With `stream_prefix`,
//! a refresh task fetches one listing page per interval, starting readers as
//! streams are discovered and stopping deleted-stream readers after each
//! complete scan.

use crate::sources::s2::config::{S2SourceConfig, StartPosition};
use crate::sources::s2::convert::SourceRecord;
use s2_sdk::error::ReadError;
use s2_sdk::types::{ListStreamsInput, ReadBatch, ReadInput, ReadStart, StreamName};
use s2_sdk::{S2Basin, S2Stream};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;
use streamling_plugin::ffi::PluginMetricsRecorder;
use streamling_plugin::{PluginError, PluginStateBackend};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// Reopen backoff bounds for a read session the SDK gave up on.
const REOPEN_DELAY_MIN: Duration = Duration::from_secs(1);
const REOPEN_DELAY_MAX: Duration = Duration::from_secs(30);
/// S2's maximum stream-listing page size.
const STREAM_LIST_PAGE_LIMIT: usize = 1_000;

/// Progress through one eventually consistent scan of a stream prefix.
///
/// Pages are committed only after all of their readers have been ensured. A
/// failed list or ensure therefore retries the same page without losing the
/// names accumulated by earlier pages.
#[derive(Debug, Default)]
struct PrefixScan {
    start_after: Option<String>,
    seen: BTreeSet<String>,
}

impl PrefixScan {
    fn list_input(&self, prefix: &str) -> ListStreamsInput {
        let input = ListStreamsInput::new()
            .with_prefix(prefix)
            .with_limit(STREAM_LIST_PAGE_LIMIT);
        match &self.start_after {
            Some(start_after) => input.with_start_after(start_after.clone()),
            None => input,
        }
    }

    /// Records a successfully processed page. Returns the complete set of
    /// names only at the end of a scan, when it is safe to prune readers.
    fn record_page(
        &mut self,
        names: &[StreamName],
        next_start_after: Option<String>,
    ) -> Option<BTreeSet<String>> {
        self.seen.extend(names.iter().map(ToString::to_string));
        if let Some(start_after) = next_start_after {
            self.start_after = Some(start_after);
            None
        } else {
            self.start_after = None;
            Some(std::mem::take(&mut self.seen))
        }
    }
}

pub(crate) struct StreamReaders {
    basin: S2Basin,
    config: Arc<S2SourceConfig>,
    state: Arc<PluginStateBackend<u64>>,
    tx: mpsc::Sender<Vec<SourceRecord>>,
    metrics: PluginMetricsRecorder,
    /// The configured exact streams; a prefix refresh never stops these.
    exact_streams: BTreeSet<String>,
    tasks: Mutex<HashMap<String, JoinHandle<()>>>,
    /// Next sequence number to be *emitted* per stream — advanced by the
    /// source as batches are delivered; snapshotted for checkpoints. Contains
    /// exactly the streams with a running reader task.
    positions: Mutex<BTreeMap<String, u64>>,
}

impl StreamReaders {
    pub fn new(
        basin: S2Basin,
        config: Arc<S2SourceConfig>,
        state: Arc<PluginStateBackend<u64>>,
        tx: mpsc::Sender<Vec<SourceRecord>>,
        metrics: PluginMetricsRecorder,
    ) -> Self {
        Self {
            basin,
            exact_streams: config.streams.iter().map(ToString::to_string).collect(),
            config,
            state,
            tx,
            metrics,
            tasks: Mutex::new(HashMap::new()),
            positions: Mutex::new(BTreeMap::new()),
        }
    }

    /// Starts readers for the configured streams; with a prefix, also fetches
    /// the first listing page (so errors fail initialization) and returns the
    /// periodic scan task.
    pub async fn start(self: &Arc<Self>) -> Result<Option<JoinHandle<()>>, PluginError> {
        for name in self.config.streams.clone() {
            self.ensure_stream(&name, self.config.start_position)
                .await?;
        }
        if self.config.stream_prefix.is_none() {
            return Ok(None);
        }
        let mut scan = PrefixScan::default();
        self.refresh_streams_page(&mut scan).await?;

        let readers = self.clone();
        let refresh_interval = Duration::from_secs(self.config.update_streams_interval_secs);
        Ok(Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(refresh_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await; // immediate first tick; start() already refreshed
            loop {
                interval.tick().await;
                if let Err(e) = readers.refresh_streams_page(&mut scan).await {
                    warn!(error = %e, "s2_source: failed to refresh stream list");
                }
            }
        })))
    }

    /// Fetches one page of streams matching the prefix and starts readers for
    /// new ones. Readers missing from S2 are stopped only after the terminal
    /// page completes the scan.
    async fn refresh_streams_page(&self, scan: &mut PrefixScan) -> Result<(), PluginError> {
        let prefix = self
            .config
            .stream_prefix
            .as_deref()
            .expect("refresh_streams_page requires a stream_prefix");
        let page = self
            .basin
            .list_streams(scan.list_input(prefix))
            .await
            .map_err(|e| {
                PluginError::Internal(format!("s2_source: failed to list streams page: {e}"))
            })?;

        // Advance from the unfiltered page, including deleting streams, so an
        // all-deleted page does not stall the scan. `list_streams` rejects
        // empty pages with `has_more = true` as a protocol error, so
        // `next_start_after()` is unambiguous.
        let next_start_after = page.next_start_after();
        // list_streams includes streams that are being deleted; the previous
        // list_all_streams call filtered them by default.
        let names: Vec<StreamName> = page
            .values
            .into_iter()
            .filter(|info| info.deleted_at.is_none())
            .map(|info| info.name)
            .collect();

        for name in &names {
            self.ensure_stream(name, self.config.start_position).await?;
        }

        let Some(listed) = scan.record_page(&names, next_start_after) else {
            return Ok(());
        };
        self.prune_unlisted_streams(&listed).await;
        Ok(())
    }

    /// Stops prefix-discovered readers absent from a completed scan. Exact
    /// configured streams remain protected even when they share the prefix.
    async fn prune_unlisted_streams(&self, listed: &BTreeSet<String>) {
        let removed: Vec<String> = {
            let mut tasks = self.tasks.lock().await;
            let removed: Vec<String> = tasks
                .keys()
                .filter(|name| !listed.contains(*name) && !self.exact_streams.contains(*name))
                .cloned()
                .collect();
            for name in &removed {
                if let Some(task) = tasks.remove(name) {
                    task.abort();
                }
            }
            if !removed.is_empty() {
                self.metrics
                    .record_gauge("s2_source.open_readers", tasks.len() as u64);
            }
            removed
        };
        if !removed.is_empty() {
            let mut positions = self.positions.lock().await;
            for name in &removed {
                positions.remove(name);
            }
            drop(positions);
            for name in &removed {
                // The stream is gone from S2; drop its checkpoint so a
                // recreated stream (sequence numbers restart at 0) is not
                // resumed from the old incarnation's position.
                if let Err(e) = self.state.remove_kv(name).await {
                    warn!(stream = %name, error = %e, "s2_source: failed to remove checkpoint for deleted stream");
                }
                info!(stream = %name, "s2_source: stopped reading deleted stream");
            }
        }
    }

    /// Starts a reader for the stream unless one is already running, resuming
    /// from the persisted checkpoint, then `fallback`.
    async fn ensure_stream(
        &self,
        name: &StreamName,
        fallback: StartPosition,
    ) -> Result<(), PluginError> {
        let key = name.to_string();
        if self.tasks.lock().await.contains_key(&key) {
            return Ok(());
        }

        let stream = self.basin.stream(name.clone());
        let next_seq_num = match self.state.get_kv(&key).await.map_err(PluginError::State)? {
            Some(seq_num) => seq_num,
            None => match fallback {
                StartPosition::Earliest => 0,
                StartPosition::Latest => {
                    stream
                        .check_tail()
                        .await
                        .map_err(|e| {
                            PluginError::Internal(format!(
                                "s2_source: failed to check tail of stream '{key}': {e}"
                            ))
                        })?
                        .seq_num
                }
            },
        };

        let mut tasks = self.tasks.lock().await;
        self.positions
            .lock()
            .await
            .insert(key.clone(), next_seq_num);
        let task = tokio::spawn(read_stream(
            stream,
            Arc::from(key.as_str()),
            next_seq_num,
            self.tx.clone(),
            self.metrics.clone(),
        ));
        tasks.insert(key.clone(), task);
        self.metrics
            .record_gauge("s2_source.open_readers", tasks.len() as u64);
        info!(stream = %key, next_seq_num, "s2_source: started stream reader");
        Ok(())
    }

    /// Advances per-stream positions after a batch has been delivered.
    /// Positions only move forward, and only for streams that still have a
    /// reader: records buffered from a since-pruned (or pruned-and-re-added)
    /// stream must not resurrect or regress its position.
    pub async fn record_emitted(&self, updates: &BTreeMap<String, u64>) {
        let mut positions = self.positions.lock().await;
        for (stream, next_seq_num) in updates {
            if let Some(position) = positions.get_mut(stream) {
                *position = (*position).max(*next_seq_num);
            }
        }
    }

    pub async fn snapshot_positions(&self) -> BTreeMap<String, u64> {
        self.positions.lock().await.clone()
    }

    pub async fn shutdown(&self) {
        for (_, task) in self.tasks.lock().await.drain() {
            task.abort();
        }
    }
}

/// Converts an S2 `ReadBatch` into data `SourceRecord`s, filtering out
/// S2-internal command records (fence/trim).
fn extract_data_records(stream_name: &Arc<str>, batch: ReadBatch) -> Vec<SourceRecord> {
    let mut records = Vec::new();
    let mut iter = batch.records.into_iter();
    while let Some(record) = iter.next() {
        if record.is_command() {
            continue;
        }
        if records.is_empty() {
            records.reserve(1 + iter.len());
        }
        records.push(SourceRecord {
            stream: stream_name.clone(),
            seq_num: record.seq_num,
            timestamp: record.timestamp,
            headers: record
                .headers
                .into_iter()
                .map(|header| (header.name, header.value))
                .collect(),
            body: record.body,
        });
    }
    records
}

/// Tails one stream forever, pushing record batches into the channel.
/// Returns only when the channel is closed (source terminated), the S2 client
/// is closed, or the task is aborted.
async fn read_stream(
    stream: S2Stream,
    stream_name: Arc<str>,
    mut next_seq_num: u64,
    tx: mpsc::Sender<Vec<SourceRecord>>,
    metrics: PluginMetricsRecorder,
) {
    let mut reopen_delay = REOPEN_DELAY_MIN;
    loop {
        let input = ReadInput::new(ReadStart::SeqNum(next_seq_num)).with_clamp(true);

        match stream.read_batch_session(input) {
            Ok(mut session) => {
                while let Some(result) = session.next().await {
                    match result {
                        Ok(batch) => {
                            reopen_delay = REOPEN_DELAY_MIN;
                            let records = extract_data_records(&stream_name, batch);
                            if records.is_empty() {
                                continue;
                            }
                            metrics.record_count("s2_source.records_read", records.len() as u64);
                            if tx.send(records).await.is_err() {
                                return;
                            }
                        }
                        Err(ReadError::ClientClosed(_) | ReadError::Aborted(_)) => return,
                        Err(e) => {
                            warn!(
                                stream = %stream_name,
                                error = %e,
                                "s2_source: read session failed; reopening"
                            );
                            break;
                        }
                    }
                }
                // `ReadBatchSession` advances `next_seq_num` before yielding
                // each batch (including command-only batches) and on clamped
                // heartbeats, and retains it after close.
                if let Some(seq) = session.next_seq_num() {
                    next_seq_num = seq;
                }
            }
            Err(ReadError::ClientClosed(_) | ReadError::Aborted(_)) => return,
            Err(e) => {
                warn!(
                    stream = %stream_name,
                    error = %e,
                    "s2_source: failed to open read session; retrying"
                );
            }
        }
        metrics.record_count("s2_source.read_session_reopens", 1);
        tokio::time::sleep(reopen_delay).await;
        reopen_delay = (reopen_delay * 2).min(REOPEN_DELAY_MAX);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::plugin_options::PluginOptions;
    use crate::utils::test_support;
    use s2_sdk::S2;
    use s2_sdk::types::S2Config;

    fn test_readers() -> Arc<StreamReaders> {
        let opts = PluginOptions::for_test(
            "s2_source",
            "STREAMLING__PLUGIN__S2_SOURCE_READER_TEST",
            &[("basin", "test-basin"), ("streams", "events")],
        );
        let config = Arc::new(crate::sources::s2::config::parse_config(&opts).unwrap());
        let s2 = S2::new(S2Config::new("token")).unwrap();
        let (tx, _rx) = mpsc::channel(1);
        Arc::new(StreamReaders::new(
            s2.basin(config.basin.clone()),
            config,
            test_support::state_backend_factory("test_s2_source").create(),
            tx,
            test_support::metrics_recorder(),
        ))
    }

    fn stream_name(name: &str) -> StreamName {
        name.parse().expect("valid stream name")
    }

    #[test]
    fn prefix_scan_fetches_one_page_at_a_time_and_prunes_only_when_complete() {
        let prefix = "events-";
        let mut scan = PrefixScan::default();

        let first_input = scan.list_input(prefix);
        assert_eq!(first_input.prefix(), prefix);
        assert_eq!(first_input.limit(), Some(STREAM_LIST_PAGE_LIMIT));
        assert_eq!(first_input.start_after(), "");

        let first_page = vec![stream_name("events-a"), stream_name("events-b")];
        let completed = scan.record_page(&first_page, Some(first_page[1].to_string()));
        assert!(
            completed.is_none(),
            "a partial scan must not trigger pruning"
        );

        let second_input = scan.list_input(prefix);
        assert_eq!(second_input.prefix(), prefix);
        assert_eq!(second_input.limit(), Some(STREAM_LIST_PAGE_LIMIT));
        assert_eq!(
            second_input.start_after(),
            "events-b",
            "the next interval must resume after the prior page"
        );

        // An all-deleted page yields no live names, but `next_start_after`
        // from the unfiltered page must still advance the scan without
        // prematurely completing or adding the deleting stream to `seen`.
        let all_deleted_completed = scan.record_page(&[], Some("events-b-deleting".to_string()));
        assert!(
            all_deleted_completed.is_none(),
            "an all-deleted intermediate page must not trigger pruning"
        );
        let third_input = scan.list_input(prefix);
        assert_eq!(third_input.start_after(), "events-b-deleting");

        let final_page = vec![stream_name("events-c")];
        let completed = scan
            .record_page(&final_page, None)
            .expect("the terminal page completes the scan");
        assert_eq!(
            completed,
            BTreeSet::from([
                "events-a".to_string(),
                "events-b".to_string(),
                "events-c".to_string(),
            ])
        );

        let next_scan_input = scan.list_input(prefix);
        assert_eq!(next_scan_input.limit(), Some(STREAM_LIST_PAGE_LIMIT));
        assert_eq!(next_scan_input.start_after(), "");
        assert!(
            scan.seen.is_empty(),
            "completed names must not leak into the next scan"
        );

        let next_completed = scan
            .record_page(&[stream_name("events-c")], None)
            .expect("a one-page scan completes immediately");
        assert_eq!(next_completed, BTreeSet::from(["events-c".to_string()]));
    }

    #[test]
    fn extract_data_records_filters_command_records_and_preserves_fields() {
        use s2_sdk::types::{Header, SequencedRecord};

        let stream_name: Arc<str> = Arc::from("events");
        let batch = ReadBatch::new(
            vec![
                SequencedRecord::new(9, "token", vec![Header::new("", "fence")], 999),
                SequencedRecord::new(10, r#"{"id":1}"#, vec![Header::new("dbz.op", "u")], 1_000),
                SequencedRecord::new(
                    11,
                    10u64.to_be_bytes().to_vec(),
                    vec![Header::new("", "trim")],
                    1_001,
                ),
                SequencedRecord::new(12, r#"{"id":2}"#, vec![], 1_002),
            ],
            None,
        );
        let records = extract_data_records(&stream_name, batch);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].stream.as_ref(), "events");
        assert_eq!(records[0].seq_num, 10);
        assert_eq!(records[0].timestamp, 1_000);
        assert_eq!(records[0].body.as_ref(), br#"{"id":1}"#);
        assert_eq!(
            records[0].headers,
            vec![(
                bytes::Bytes::from_static(b"dbz.op"),
                bytes::Bytes::from_static(b"u")
            )]
        );
        assert_eq!(records[1].seq_num, 12);
        assert_eq!(records[1].body.as_ref(), br#"{"id":2}"#);
        assert!(records[1].headers.is_empty());

        let command_only = ReadBatch::new(
            vec![SequencedRecord::new(
                13,
                "token",
                vec![Header::new("", "fence")],
                1_003,
            )],
            None,
        );
        assert!(extract_data_records(&stream_name, command_only).is_empty());
    }

    #[tokio::test]
    async fn read_stream_exits_immediately_when_client_is_closed() {
        use s2_sdk::types::S2Endpoints;

        let s2 = S2::new(
            S2Config::new("token")
                .with_endpoints(S2Endpoints::single("http://127.0.0.1:1").unwrap()),
        )
        .unwrap();
        let stream = s2
            .basin("test-basin".parse().unwrap())
            .stream(stream_name("events"));
        s2.close();

        let (tx, _rx) = mpsc::channel(1);
        tokio::time::timeout(
            Duration::from_millis(200),
            read_stream(
                stream,
                Arc::from("events"),
                0,
                tx,
                test_support::metrics_recorder(),
            ),
        )
        .await
        .expect("read_stream must exit immediately on ClientClosed without sleeping");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn record_emitted_is_monotonic_and_ignores_untracked_streams() {
        let readers = test_readers();
        readers.positions.lock().await.insert("a".to_string(), 10);

        // Advances forward.
        readers
            .record_emitted(&BTreeMap::from([("a".to_string(), 20)]))
            .await;
        assert_eq!(readers.snapshot_positions().await["a"], 20);

        // A stale lower update (buffered rows from a replaced reader) must
        // not regress the position.
        readers
            .record_emitted(&BTreeMap::from([("a".to_string(), 15)]))
            .await;
        assert_eq!(readers.snapshot_positions().await["a"], 20);

        // A pruned (untracked) stream must not be resurrected.
        readers
            .record_emitted(&BTreeMap::from([("gone".to_string(), 5)]))
            .await;
        assert!(!readers.snapshot_positions().await.contains_key("gone"));
    }
}
