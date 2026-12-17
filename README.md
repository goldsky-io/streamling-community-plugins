# Streamling Community Plugins

Community-maintained plugins for [Streamling](https://github.com/goldsky-io/streamling).

## How to Use

Build the plugins as a shared library (`cargo build --profile release-optimized --lib`) or download a pre-built release from the GitHub releases page. 
Then set the `STREAMLING__PLUGIN__PATH` environment variable to the path of the compiled `.so`/`.dylib`/`.dll` file and run `streamling` as usual.

## Available Plugins

### S3 Sink (`s3_sink`)

Writes data as Parquet files to S3-compatible storage. Supports optional Hive-style partitioning.

All YAML options can also be set via `STREAMLING__PLUGIN__S3_SINK__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Description |
|---|---|---|
| `bucket` | yes | S3 bucket name |
| `region` | yes | AWS region |
| `access_key_id` | yes, unless `role_arn` | AWS access key (env var preferred) |
| `secret_access_key` | yes, unless `role_arn` | AWS secret key (env var preferred) |
| `session_token` | no | STS session token (env var preferred) |
| `role_arn` | no | IAM role to assume before writing, e.g. a role in the bucket owner's account. It is assumed with the default credential chain, so it cannot be combined with the static credentials above, `endpoint` or `allow_http` |
| `external_id` | no | External ID sent with `sts:AssumeRole`. Read only from `STREAMLING__PLUGIN__S3_SINK__EXTERNAL_ID`, never YAML, so whoever runs the pipeline chooses it rather than its author. Ignored without `role_arn` |
| `role_session_name` | no | Session name for the assumed role (default: `streamling-s3-sink`) |
| `prefix` | no | Key prefix (trailing `/` is stripped) |
| `endpoint` | no | Custom S3-compatible endpoint URL |
| `allow_http` | no | Allow plain HTTP (auto-detected from `endpoint`) |
| `partition_columns` | no | Comma-separated column names for Hive partitioning |
| `max_concurrent_partition_uploads` | no | Max parallel partition uploads (default: 16) |
| `compression` | no | Parquet codec: `zstd`, `gzip`, `brotli`, `snappy`, `lz4_raw` or `uncompressed` (default: `uncompressed`) |
| `compression_level` | no | Only with `zstd` (1–22, default 3), `gzip` (0–9, default 6) or `brotli` (0–11, default 1); rejected for other codecs |

Assumed-role credentials are refreshed automatically before they expire. Environment variables apply to every `s3_sink` in a pipeline, so a sink with `role_arn` cannot share a pipeline with one whose static credentials come from env vars.

The sink supports the node-level `parallelism:` setting. Each instance writes its own `batch_<uuid>.parquet` objects, so files do not collide, but object order no longer follows input order.

### MySQL Sink (`mysql_sink`)

Writes to MySQL with upsert/delete (CDC) support. Rows with `_gs_op = "d"` are deleted; all others are upserted.

All YAML options can also be set via `STREAMLING__PLUGIN__MYSQL_SINK__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `host` | yes | — | MySQL host |
| `port` | no | `3306` | MySQL port |
| `user` | yes | — | MySQL user |
| `password` | yes | — | MySQL password |
| `database` | yes | — | Database name |
| `table` | yes | — | Target table (auto-created if missing) |
| `primary_key` | no | — | Comma-separated PK columns for upsert/delete |
| `on_conflict` | no | `update` | `update` (upsert) or `nothing` (`INSERT IGNORE`) |
| `sslmode` | no | `disabled` | `disabled`, `preferred`, `required`, `verify_ca`, `verify_identity` |
| `batch_size` | no | `1000` | Max rows per INSERT statement |

### SQS Sink (`sqs`)

Sends rows as JSON messages to an AWS SQS queue. Handles SQS 10-message batch limits, keeps every request within the 1 MiB SQS payload limit, and retries partial failures.

All YAML options can also be set via `STREAMLING__PLUGIN__SQS_SINK__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `queue_url` | yes | — | SQS queue URL |
| `region` | no | from `queue_url` | AWS region of the queue. Defaults to the region in a standard `queue_url` (`sqs.<region>.amazonaws.com`). The AWS credential chain and role assumption use the host's region, falling back to this one |
| `endpoint_url` | no | — | Custom SQS endpoint (e.g. LocalStack). Applies to SQS only; role assumption still calls STS |
| `access_key_id` | no | — | AWS access key (env var preferred). Must be set together with `secret_access_key` |
| `secret_access_key` | no | — | AWS secret key (env var preferred) |
| `session_token` | no | — | STS session token (env var preferred) |
| `role_arn` | no | — | IAM role to assume before sending, e.g. a role in the queue owner's account. The static keys above, or the default credential chain, are used to assume it |
| `external_id` | no | — | External ID sent with `sts:AssumeRole`. Read only from `STREAMLING__PLUGIN__SQS_SINK__EXTERNAL_ID`, never YAML, so whoever runs the pipeline chooses it rather than its author. Ignored without `role_arn` |
| `role_session_name` | no | `streamling-sqs-sink` | Session name for the assumed role |
| `one_row_per_request` | no | `true` | `true` sends one message per row (`{...}`). `false` packs several rows into one message as a JSON array (`[{...},{...}]`) |
| `max_message_bytes` | no | `1048576` | Byte budget per message and per `SendMessageBatch` request. Lower it to match a queue whose `MaximumMessageSize` attribute is below the 1 MiB AWS default |
| `compact_decimals` | no | `false` | `true` writes `decimal_arb` values without fractional trailing zeros: `"5"`, `"1.5"` instead of `"5.000000000000000000"`, `"1.500000000000000000"`. Values stay JSON strings |

Assumed-role credentials are refreshed automatically before they expire.

#### Batching rows into one message

With `one_row_per_request: false`, each message body is a JSON array of row objects. Array size follows the batches the sink receives, so pair the flag with the node-level `batch_size` / `batch_flush_interval` — with neither set, the engine skips the rebatch step entirely and arrays are whatever size the upstream batches happen to be.

```yaml
sinks:
  sqs_sink:
    type: sqs
    from: filtered
    queue_url: https://sqs.us-east-1.amazonaws.com/123456789012/my-queue
    region: us-east-1
    one_row_per_request: false
    batch_size: 100
    batch_flush_interval: 5s
```

Arrays are additionally capped by `max_message_bytes` (1 MiB by default, the AWS limit for both a single message and the summed message lengths of one `SendMessageBatch`), so a large `batch_size` can still be split across several messages. A single row that exceeds that budget on its own fails the batch rather than being dropped or truncated.

Example pipeline: [`examples/pipeline-sqs-sink.yaml`](examples/pipeline-sqs-sink.yaml)

### S2 Sink (`s2_sink`)

Appends each row as a JSON record to a stream on [s2.dev](https://s2.dev) — a durable streaming service — via the `s2-sdk` Producer. Rows are JSON-serialized and submitted to the Producer, which batches them internally; checkpoint markers drain pending record tickets, so the dispatcher only acknowledges a checkpoint after S2 has durably appended every record submitted before it. Each record carries a Debezium-style `dbz.op` header with the row kind, like the built-in Kafka sink; the `_gs_op` column is stripped from record bodies. Delivery is at-least-once — ambiguous append retries and checkpoint replay can duplicate records.

All YAML options can also be set via `STREAMLING__PLUGIN__S2_SINK__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `access_token` | yes | — | S2 access token (env var preferred) |
| `basin` | yes | — | S2 basin name (must already exist) |
| `stream` | one of | — | Fixed S2 stream name within the basin |
| `stream_template` | one of | — | Per-row stream name with `{column}` placeholders (e.g. `events/{tenant}`); streams are created lazily as names resolve |
| `ensure_stream` | no | `true` | Create target streams if missing (idempotent). Disable if the token only has append scope, or when the basin has `create_stream_on_append` enabled (the natural pairing for `stream_template`) |
| `endpoint` | no | — | Custom S2-compatible endpoint URL (e.g. for s2-lite) |
| `request_timeout_ms` | no | `5000` | Per-request HTTP timeout (ms) |
| `linger_ms` | no | `5` | How long the Producer waits for more records before flushing a partial batch (ms) |

### S2 Source (`s2_source`)

Reads records from streams on [s2.dev](https://s2.dev) into Arrow batches, tailing each stream over a long-lived read session; with `stream_prefix`, newly created streams are picked up automatically. Emits either the raw record envelope (`stream`, `seq_num`, `timestamp`, `headers`, `body`) or, with `schema`, typed columns decoded from JSON bodies. Delivery is at-least-once with checkpointed per-stream resume — see the module docs in [`src/sources/s2/mod.rs`](src/sources/s2/mod.rs) for details.

All YAML options can also be set via `STREAMLING__PLUGIN__S2_SOURCE__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `access_token` | yes | — | S2 access token (env var preferred) |
| `basin` | yes | — | S2 basin name |
| `streams` | one of | — | Exact stream name(s), comma-separated |
| `stream_prefix` | one of | — | Read every stream whose name starts with this prefix |
| `schema` | no | — | Typed mode: `name:type` columns decoded from JSON bodies (`bool`, `int8..64`, `uint8..64`, `float32/64`, `string`, `date`, `timestamp[_s/_ms/_us/_ns]`; `?` suffix = nullable) |
| `include_metadata` | no | `false` | Typed mode: append `_s2_stream`, `_s2_seq_num`, `_s2_timestamp` columns |
| `on_malformed` | no | `error` | Typed mode: `error` fails (and retries) the batch on an undecodable body; `skip` drops it with a WARN |
| `start_position` | no | `earliest` | Where to start any stream with no checkpointed position: `earliest` or `latest`, regardless of when it is discovered |
| `batch_size` | no | `1000` | Max records per generated Arrow batch |
| `update_streams_interval_secs` | no | `60` | How often `stream_prefix` fetches the next page (up to 1,000 streams); removals apply after a complete scan |
| `endpoint` | no | — | Custom S2-compatible endpoint URL (e.g. for s2-lite) |
| `request_timeout_ms` | no | `5000` | Per-request HTTP timeout (ms) |

### CloudTrail Source (`cloudtrail_source`)

Polls the AWS CloudTrail [LookupEvents API](https://docs.aws.amazon.com/awscloudtrail/latest/APIReference/API_LookupEvents.html)
and emits management events with an Athena-style typed schema: scalar columns
(`event_id`, `event_time`, `event_name`, `event_source`, ...) plus raw-JSON
string columns for nested fields (`user_identity`, `request_parameters`, ...).
No trail, S3 bucket, or SQS queue to set up — the only requirement is the
`cloudtrail:LookupEvents` IAM permission. Delivery is at-least-once with a
checkpointed time watermark; a restart re-emits the `lookback_secs` window —
see the module docs in [`src/sources/cloudtrail/mod.rs`](src/sources/cloudtrail/mod.rs)
for details.

LookupEvents limits apply: management events only, 90-day retention, events
appear with a delivery lag (typically up to 15 minutes), and the 2 req/s
API budget (shared with the console Event history) caps throughput at roughly
50 events/s — high-volume accounts need a trail-based integration instead. One
source covers one region; run one source per region for multi-region coverage.

All YAML options can also be set via `STREAMLING__PLUGIN__CLOUDTRAIL_SOURCE__<KEY>`
environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `region` | no | SDK chain | AWS region |
| `endpoint_url` | no | — | Custom endpoint (e.g. LocalStack) |
| `access_key_id` / `secret_access_key` | no | SDK chain | Static credentials, both-or-neither (env vars preferred); omit to use the default chain |
| `session_token` | no | — | Session token for temporary static credentials |
| `start_time` | no | `now` | Where a source with no checkpoint starts: `now`, `earliest` (full 90-day retention), or an RFC 3339 timestamp |
| `poll_interval_secs` | no | `60` | Delay between poll cycles once caught up |
| `lookback_secs` | no | `1800` | How far each cycle re-scans behind its watermark to catch late-delivered events; events delivered later than this are lost |
| `max_window_secs` | no | `3600` | Max span of one poll window (bounds backfill memory); must be > `lookback_secs` |
| `batch_size` | no | `1024` | Max records per generated Arrow batch |
| `lookup_attribute_key` / `lookup_attribute_value` | no | — | Server-side filter, both-or-neither; key is one of `EventId`, `EventName`, `ReadOnly`, `Username`, `ResourceType`, `ResourceName`, `EventSource`, `AccessKeyId` (case-insensitive) |
| `on_malformed` | no | `error` | `error` fails (and retries) the poll cycle on an unparsable event; `skip` drops it with a WARN |

Tip: management events are dominated by reads. Set `lookup_attribute_key: ReadOnly`
with `lookup_attribute_value: "false"` to keep only mutating API calls and cut
most of the noise server-side.

### Postgres CDC Source (`postgres_cdc_source`)

Streams Postgres logical-replication changes (an initial table copy followed by
continuous CDC) by embedding the [`supabase/etl`](https://github.com/supabase/etl)
pipeline. One source instance replicates exactly one table. The output is the
table's own typed columns plus a `_gs_op` column (`i` = insert/copy, `u` =
update, `d` = delete) — no CDC envelope. Sinks should upsert by primary key and
delete on `_gs_op = "d"`; delivery is at-least-once, so replays are idempotent.

Sources that share a `slot_name` share one replication slot and one etl pipeline
(coordinated fan-out and acks); give each source its own `slot_name` otherwise.

**Before-images.** By default an `UPDATE` emits only its new image, which is all
an upserting sink needs. Aggregating sinks need more: to keep a running total
correct they have to subtract what the row used to contribute before adding what
it contributes now. Setting `emit_update_before_row: true` precedes each update's
new image with a `d` row carrying the old image, so downstream can retract the
prior state. It requires `ALTER TABLE ... REPLICA IDENTITY FULL`; updates that arrive
without a full old image are logged and pass through as the new image alone.
Leave it off for sinks that upsert by primary key — they would see the extra `d`
row as a delete.

**Requirements & caveats:**

- **Postgres >= 14** and `wal_level = logical` (Postgres 13 does not work).
- The connecting role needs specific privileges; see **Permissions** below.
- **Schema evolution is not supported.** The output schema is fixed at startup
  from the table's columns; columns added later are dropped, dropped columns
  become null, and type/constraint changes are not applied. Recreate the source
  after DDL.
- `UPDATE`/`DELETE` carry a full old-row image only with
  `ALTER TABLE ... REPLICA IDENTITY FULL`; the default emits key-only images for
  deletes (and unchanged-TOAST columns are null on updates).
- **Metadata storage:** etl's replication state (table schemas, sync progress,
  slot state) is persisted via Streamling's configured state backend, keyed by
  `slot_name`. Durability follows that backend: an in-memory backend loses etl
  state on restart, which re-runs the initial table copy (at-least-once; the
  replication slot itself persists in Postgres). etl also installs an `etl`
  schema (helper functions + a DDL trigger) in the source database on start.
- **Memory backpressure can stall live changes.** etl pauses its replication
  apply stream while *system-wide* memory use exceeds
  `memory_backpressure_activate_threshold` (default 85%), resuming only once it
  drops below `memory_backpressure_resume_threshold` (default 75%). On hosts that
  sit above the resume threshold — common on local/dev machines where reported memory 
  use stays high — the stream stays paused, so live changes stop arriving after 
  the initial copy. Set `memory_backpressure_enabled: false` to turn it off for 
  local/dev, or raise the thresholds.

**Permissions**

The connecting role needs the `REPLICATION` attribute (for logical replication)
and `SELECT` on the replicated table (for the initial copy). Because
`auto_create_publication` is on by default, the role must also be able to
create/alter the publication and etl's metadata schema: grant `CREATE` on the
database, and the role must **own** the replicated table(s) — only the owner
(or a superuser) can add a table to a publication. Example least-privilege
setup:

```sql
-- A login role with the REPLICATION attribute.
CREATE ROLE cdc_user WITH LOGIN REPLICATION PASSWORD 'change-me';

-- Run these in the database you replicate from:
GRANT CONNECT ON DATABASE mydb TO cdc_user;
GRANT USAGE  ON SCHEMA public TO cdc_user;
GRANT SELECT ON TABLE public.users TO cdc_user;   -- initial table copy
GRANT CREATE ON DATABASE mydb TO cdc_user;         -- publication + etl schema

-- The role must own the table to add it to a publication. Either create the
-- table as cdc_user, or transfer ownership:
ALTER TABLE public.users OWNER TO cdc_user;
```

If the role can't own the tables (or you'd rather manage the publication
yourself), create the publication with a privileged role and set
`auto_create_publication: false`.

All YAML options can also be set via `STREAMLING__PLUGIN__POSTGRES_CDC_SOURCE__<KEY>`
environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `host` | yes | — | Postgres host |
| `database` | yes | — | Database name |
| `username` | yes | — | Role with `REPLICATION` |
| `password` | no | — | Postgres password (env var preferred) |
| `port` | no | `5432` | Postgres port |
| `publication_name` | yes | — | Logical-replication publication (auto-created by default; disable with `auto_create_publication: false`) |
| `table` | yes | — | Replicated table, `schema.name` (bare names default to `public`) |
| `slot_name` | yes | — | Replication-slot group key; sources sharing it share one slot |
| `auto_create_publication` | no | `true` | Create the publication if missing and add any registered tables not yet in it (needs CREATE on the DB + table ownership) |
| `emit_update_before_row` | no | `false` | Precede each update's new image with a `d` row carrying the old image, for sinks that retract prior state. Requires `REPLICA IDENTITY FULL` |
| `tls_enabled` | no | `false` | Require TLS |
| `trusted_root_certs` | no | — | PEM-encoded CA bundle |
| `batch_max_fill_ms` | no | `1000` | etl batch fill window |
| `batch_max_bytes` | no | `8388608` | etl batch byte budget |
| `max_table_sync_workers` | no | `4` | Parallel initial-copy workers |
| `batch_size` | no | `1000` | Max rows per generated output batch |
| `batch_interval_ms` | no | `100` | Max wait for the first row of a batch |
| `max_buffered_units` | no | `8` | Bounded in-flight write-unit buffer |
| `memory_backpressure_enabled` | no | `true` | Pause the replication apply stream while *system* memory use exceeds the activate threshold. Disable (`false`) on hosts whose system memory stays high, where the pause otherwise stalls live changes (see caveats) |
| `memory_backpressure_activate_threshold` | no | `0.85` | System-memory ratio above which backpressure activates (ignored when disabled) |
| `memory_backpressure_resume_threshold` | no | `0.75` | System-memory ratio below which backpressure releases; must be `<` the activate threshold (ignored when disabled) |

### Iceberg Sink (`iceberg_sink`)

Appends rows to an [Apache Iceberg](https://iceberg.apache.org) table through a [REST catalog](https://iceberg.apache.org/rest-catalog-spec/). The sink writes Parquet data files as batches arrive. At each Streamling checkpoint, it commits the files in one fast-append snapshot. The snapshot summary records `streamling.checkpoint-epoch` and `streamling.writer-id`. Epochs without rows commit nothing. Delivery is at-least-once: a crash after a commit and before the checkpoint acknowledgment appends the epoch again.

Each commit adds a snapshot and small data files. Keep the Streamling checkpoint interval at one minute or longer. Run table maintenance from an engine such as Spark: `rewrite_data_files`, `expire_snapshots`, and `remove_orphan_files`. The sink is append-only, because iceberg-rust 0.10 cannot commit delete files. By default the table keeps the `_gs_op` column, so CDC input lands as a changelog that you apply downstream with `MERGE INTO`. The type mapping, delivery details, and limitations are in the module docs in [`src/sinks/iceberg/mod.rs`](src/sinks/iceberg/mod.rs).

All YAML options can also be set via `STREAMLING__PLUGIN__ICEBERG_SINK__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `catalog_uri` | yes | — | REST catalog base URL |
| `warehouse` | no | — | Warehouse name or location passed to the catalog |
| `token` | no | — | Static bearer token (env var preferred) |
| `credential` | no | — | OAuth2 client credentials `client_id:client_secret` (env var preferred) |
| `s3_endpoint` / `s3_region` | no | — | S3-compatible endpoint and region |
| `s3_access_key_id` / `s3_secret_access_key` / `s3_session_token` | no | — | Static S3 credentials (env var preferred). Omit them to use vended credentials or the AWS default chain |
| `s3_path_style_access` | no | — | Path-style S3 URLs (MinIO and most S3-compatible stores) |
| `catalog_properties` | no | — | Extra comma-separated `key=value` catalog and FileIO properties, for example `scope=PRINCIPAL_ROLE:ALL` |
| `table` | yes | — | Target table, `namespace.table` |
| `auto_create` | no | `true` | Create the namespace and the table from the input schema if they do not exist |
| `partition_by` | no | — | Partition spec for a created table: `col`, `year(col)`, `month(col)`, `day(col)`, `hour(col)`, `bucket(N, col)`, `truncate(W, col)` |
| `format_version` | no | `2` | Format version (`1` or `2`) for a created table |
| `table_properties` | no | — | Extra comma-separated `key=value` properties for a created table. Defaults: `write.parquet.compression-codec=zstd`, `write.metadata.delete-after-commit.enabled=true`, `write.metadata.previous-versions-max=100` |
| `include_op_column` | no | `true` | Keep `_gs_op` as a table column, so the table is an append-only changelog. If `false`, the column is dropped and a row with `_gs_op` other than `i` fails the batch |

The catalog requests vended credentials (`X-Iceberg-Access-Delegation: vended-credentials`) by default. Example pipeline: [`examples/pipeline-iceberg-sink.yaml`](examples/pipeline-iceberg-sink.yaml)

### Iceberg Source (`iceberg_source`)

Reads an Apache Iceberg table through a REST catalog. With `start_position: earliest`, the source scans the current snapshot and then reads each new `append` snapshot (Flink `TABLE_SCAN_THEN_INCREMENTAL`). The output is `_gs_op` (always `i`) followed by the table columns. The schema is fixed when the source starts. `replace` snapshots (compaction) are skipped. `overwrite` and `delete` snapshots stop the source unless `on_non_append_snapshot: skip` is set. Delivery is at-least-once, with a checkpointed position that resumes at the exact row. If the checkpointed snapshot was expired, the source fails at start. Keep snapshot retention longer than the longest expected downtime. Details are in the module docs in [`src/sources/iceberg/mod.rs`](src/sources/iceberg/mod.rs).

All YAML options can also be set via `STREAMLING__PLUGIN__ICEBERG_SOURCE__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `catalog_uri` … `catalog_properties` | — | — | Same catalog options as `iceberg_sink` |
| `table` | yes | — | Table to read, `namespace.table` |
| `start_position` | no | `earliest` | Start of a source with no checkpoint: `earliest` (scan the current snapshot, then new snapshots) or `latest` (only snapshots committed after start) |
| `poll_interval_secs` | no | `60` | How often to reload table metadata after the source reads all snapshots |
| `batch_size` | no | `1000` | Max rows per generated Arrow batch |
| `on_non_append_snapshot` | no | `error` | `error` stops the source on an `overwrite` or `delete` snapshot, `skip` ignores it |

Example pipeline: [`examples/pipeline-iceberg-source.yaml`](examples/pipeline-iceberg-source.yaml)
### ERC-7984 Decode Transform (`erc7984_decode`)

Decodes the three ERC-7984 events (`ConfidentialTransfer`, `OperatorSet`, `AmountDisclosed`) from raw EVM logs into plain columns, so downstream SQL or `zama_decrypt` never parse topics. Each input row is a raw log (`address`, topics, `data`); matching rows get ten nullable text columns appended (`erc7984_event`, `erc7984_token`, `erc7984_from`, `erc7984_to`, `erc7984_amount_handle`, `erc7984_holder`, `erc7984_operator`, `erc7984_until`, `erc7984_encrypted_amount`, `erc7984_amount`), other rows pass through with them null. See the module docs in [`src/transforms/erc7984_decode/mod.rs`](src/transforms/erc7984_decode/mod.rs).

| YAML option | Required | Default | Description |
|---|---|---|---|
| `address_column` | no | `address` | Log address column, hex string |
| `topics_column` | no | — | One column holding all topics: a list of strings, or a comma-separated string. Overrides the four topic columns |
| `topic0_column` to `topic3_column` | no | `topic0` to `topic3` | Log topic columns, hex strings, null when absent |
| `data_column` | no | `data` | Log data column, hex string |
| `tokens` | no | all | Comma-separated token contracts to decode |

### Zama Decrypt Transform (`zama_decrypt`)

Decrypts the amounts of decoded ERC-7984 `ConfidentialTransfer` events through the Zama SDK daemon, on behalf of wallets that delegated decryption rights on-chain to the plugin's own signing key. It reads the columns `erc7984_decode` appends (`erc7984_token`, `erc7984_from`, `erc7984_to`, `erc7984_amount_handle`, all configurable) and appends three nullable text columns (`zama_amount`, `zama_delegator`, `zama_error`); other rows pass through with them null. See the module docs in [`src/transforms/zama_decrypt/mod.rs`](src/transforms/zama_decrypt/mod.rs) for the row flow, failure semantics, output columns, metrics and deployment requirements.

All YAML options can also be set via `STREAMLING__PLUGIN__ZAMA_DECRYPT__<KEY>` environment variables (uppercase key). Env vars take precedence over YAML. The two credentials are accepted from env vars only, because Streamling logs YAML options at startup.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `chain_id` | yes | — | EVM chain id |
| `rpc_url` | yes | — | JSON-RPC endpoint the daemon uses for public reads |
| `daemon_socket` | yes | — | Absolute path of the daemon Unix socket |
| `delegate_private_key` | yes | — | Key of the address wallets delegate to (env var only) |
| `relayer_api_key` | no | — | Zama relayer credential; required on mainnet only (env var only) |
| `tokens` | no | all | Comma-separated token contracts to decrypt |
| `token_column`, `from_column`, `to_column`, `handle_column` | no | `erc7984_token`, `erc7984_from`, `erc7984_to`, `erc7984_amount_handle` | Input columns, hex strings |
| `max_concurrency` | no | SDK default | Relayer concurrency for batch decryption |

Requirements and caveats:

- Needs a running Zama SDK daemon (`packages/sdk-daemon` in [zama-ai/sdk](https://github.com/zama-ai/sdk), built from the `v<version>` tag matching the `zama_sdk` version pinned in `Cargo.toml`) reachable over a Unix socket. Streamling must run as the same UID as the daemon.
- Not built on Windows: `zama_sdk` connects over a Unix socket, so the Windows library omits this transform.
- The delegate key signs decryption permits only and needs no funds; use one key per tenant, since every wallet delegating to the same address is decryptable by the same pipeline.
- Rows the SDK positively refuses (`NOT_ENTITLED`, `NO_CIPHERTEXT`, `DELEGATION_NOT_FOUND`, `DELEGATION_EXPIRED`, invalid input) carry the reason in `zama_error` and are not retried. Any other failure (daemon unreachable, relayer timeout or outage, rate limit, delegation not yet propagated, unclassified SDK error) fails the batch; Streamling then restarts the pipeline and replays it.
- The SDK client is a crates.io pre-release pinned to an exact version; it is bumped together with the daemon image. After a bump, check it against a running daemon and Sepolia: `ZAMA_SDK_DAEMON_SOCKET=/tmp/zama-sdk/zama.sock cargo test --lib live_ -- --ignored` (optional `ZAMA_LIVE_RPC_URL`).

Example pipeline: [`examples/pipeline-zama-delegated-decrypt.yaml`](examples/pipeline-zama-delegated-decrypt.yaml)

### Zama Public Decrypt Transform (`zama_public_decrypt`)

Decrypts Zama FHE handles that were made publicly decryptable on-chain (for example ERC-7984 unwrap amounts) through the same Zama SDK daemon. No signer or delegation is needed. Reads a `0x` hex handle column and appends nullable text columns `zama_public_amount` (decimal) and `zama_public_error`. Options can also be set via `STREAMLING__PLUGIN__ZAMA_PUBLIC_DECRYPT__<KEY>`; env vars take precedence. Not built on Windows, for the same Unix-socket reason as `zama_decrypt`.

| YAML option | Required | Default | Description |
|---|---|---|---|
| `chain_id` | yes | | EVM chain id |
| `rpc_url` | yes | | JSON-RPC endpoint the daemon uses |
| `daemon_socket` | yes | | Absolute path of the daemon's Unix socket |
| `handle_column` | no | `handle` | String column holding the handle |
| `relayer_api_key` | no | | Zama relayer credential; required on mainnet only (env var only) |

A handle the KMS refuses (not public, no ciphertext, malformed) gets its reason in `zama_public_error`; any other error, including a relayer outage or an unreachable daemon, fails the batch so Streamling replays it.

Example pipeline (every row must print `matches: true`): [`examples/pipeline-zama-public-decrypt.yaml`](examples/pipeline-zama-public-decrypt.yaml)

### Running the Zama examples locally

The examples read committed Sepolia log fixtures (`examples/fixtures/`), so they need only Streamling, this repo's plugin library and the Zama SDK daemon. On Goldsky the logs come from the [`edge.evm.logs` dataset](https://docs.goldsky.com/turbo-pipelines/sources/edge-evm) instead.

```bash
# Zama SDK daemon, same version as `zama_sdk` in Cargo.toml
git clone --depth 1 --branch v3.9.2 https://github.com/zama-ai/sdk.git
(cd sdk && CI=1 pnpm install --frozen-lockfile && CI=1 pnpm daemon:build)
mkdir -p /tmp/zama-sdk && chmod 700 /tmp/zama-sdk
(cd sdk/packages/sdk-daemon && ZAMA_SDK_DAEMON_SOCKET_PATH=/tmp/zama-sdk/zama.sock npx -y node@24 dist/main.js) &

# Plugin library, then the examples (Streamling built from https://github.com/goldsky-io/streamling)
just build-release
export STREAMLING__PLUGIN__PATH="$PWD/target/release/libcommunity_plugins.dylib"  # .so on Linux
streamling examples/pipeline-zama-public-decrypt.yaml
STREAMLING__PLUGIN__ZAMA_DECRYPT__DELEGATE_PRIVATE_KEY=0x<64 hex> streamling examples/pipeline-zama-delegated-decrypt.yaml
```

### Quick start

```bash
just check    # verify compilation
just lint     # fmt + clippy
just test     # unit tests
just build    # debug build (.so / .dylib)
```

### Building

```bash
just build-release   # release build
```

The project compiles as a shared library that Streamling loads at runtime via the `STREAMLING__PLUGIN__PATH` environment variable.
