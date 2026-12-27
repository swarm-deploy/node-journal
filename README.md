# Node Journal

Node Journal is a durable central journal of important Docker events collected by
`node-agent`. It accepts normalized events over gRPC, assigns technical severity,
and stores an idempotent event history in SQLite. It also receives container resource
observations and serves per-replica profiles from a separate SQLite database. It never connects to Docker
Engine, Swarm, the Docker socket, or journald.

**The API has no authentication or TLS in this version. Deploy it only on an
internal trusted overlay network. Do not expose gRPC or metrics publicly.**
A producer UUID identifies a spool history; it is not a credential.

## Build and run

Requires Go 1.27.4 (as specified by `go.mod`). SQLite is embedded via a pure Go
driver; no CGO or external database server is required.

```sh
make build
cp config.example.yaml config.yaml
# Set database.dsn to an existing, writable directory before starting.
./bin/node-journal -config config.yaml
```

```sh
docker build -t node-journal:local .
docker run --rm --name node-journal \
  --mount type=volume,source=node-journal-data,target=/data \
  node-journal:local
```

The image runs as UID/GID 65532 and defaults to `/etc/node-journal/config.yaml`.
The `/data` volume must be writable by that user. Mount your own config file to
override settings. The Docker example intentionally publishes no host ports;
attach the container to your private application network.

SIGTERM/SIGINT stops health serving, cancels retention, drains active RPCs and
accepted writes, flushes resource buckets and headroom, stops HTTP metrics, and closes SQLite handles. RPC shutdown has
a 15-second grace period, after which active RPC contexts are canceled. An agent
must retry an unacknowledged batch, including when a connection closes during
commit.

## Architecture and runtime modes

One binary selects services at composition time:

| Mode | gRPC API | Background work |
| --- | --- | --- |
| `all` (default) | Journal and resource read/write services | Event writer, resource rollups, retention, storage metrics |
| `write` | AppendEvents, Heartbeat, PushMetricsBatch, StorageIngestService | Event writer, resource rollups, retention, storage metrics |
| `read` | Journal reads, ResourceProfileService, StorageProfileService | Storage metrics |

`grpc.health.v1.Health` is available in every mode. Check the empty service name
for overall readiness or the fully qualified name of a registered service. No
custom Ping or reflection API is provided.

Packages follow the Model Repository pattern:

- `internal/journal`: domain models, concrete severity classifier, validation,
  storage-independent read/write repository contracts.
- `internal/storage/sqlite`: transactions, prepared goqu queries, Goose execution,
  and independent database handles.
- `migrations/sqlite/events` and `migrations/sqlite/metrics` contain the embedded Goose migrations for each database.
- `internal/metrics` owns the hot resource buffer, aggregation and profile analytics.
- `internal/ingest`: bounded writer queue and retention scheduling.
- `internal/transport/grpc`: protobuf conversion, status mapping, query validation,
  cursor handling, and response size bounds.
- `internal/config`, `internal/observability`, `internal/runtime`: YAML settings,
  per-process collectors, and read/write composition.
- `api/nodejournal/v1`: public protobuf schema.
- `pkg/grpc-api`: standalone Go module containing generated clients and servers.

**SQLite's supported production topology is `mode: all` with one replica and a
local persistent volume.** The read/write modes establish separate runtime
boundaries and support local operational use; this version does not implement
horizontal scaling, distributed write coordination, or read replicas. Never run
multiple write/all processes against one database. Do not put SQLite WAL on a
network filesystem. A read process requires a database already initialized by
all/write on the same host, plus access to its WAL/SHM files; it performs no
migrations. A read-only database connection is used even if those files require
filesystem access. Use SQLite-aware online backup tools, or stop the service
before copying the database and associated files.

The event journal write handle has `MaxOpenConns(1)`; a separate read pool has eight connections.
WAL, foreign keys, `synchronous=FULL`, and a 5-second busy timeout are enabled.
All append, heartbeat, and retention mutations pass through one writer goroutine.
A batch is one short transaction; acknowledgements are returned only after commit.
Queue capacity counts waiting operations, excluding the operation being executed.
No partitions, automatic full VACUUM, or PostgreSQL support are implemented.

## gRPC contracts

The versioned contract is [`swarm_deploy.nodejournal.v1`](api/nodejournal/v1/journal.proto).
Generated clients are committed in the independent
`github.com/swarm-deploy/node-journal/pkg/grpc-api` module. Consumers import
`github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1` without taking
a dependency on the service implementation module.

### Write API

`JournalWriteService.AppendEvents` accepts producer metadata and a strictly
ordered batch. `producer.id` must be a nonzero canonical UUID generated by
node-agent when initializing its local spool. `node_id` is required. Other
producer metadata (`node_name`, `engine_id`, `agent_version`) is refreshed on each
successful append or heartbeat. Event node IDs are snapshots, so later metadata
changes never rewrite history.

Sequences start at 1. The supported range is 1..9223372036854775806. The server
skips the acknowledged prefix, commits the new contiguous suffix, and atomically
updates `last_sequence` with the producer and event inserts. A retry of an old
sequence uses the first committed event as authoritative; payloads are not compared
or overwritten. This remains true after those events expire. Agents should keep
at most one batch in flight per producer and use a new producer UUID when starting
a new spool history.

A producer may send `source_event_id` with any Docker event. Its value is the
64-character lowercase hex SHA-256 fingerprint of the original event. When two
managers deliver the same `(source, source_event_id)`, the journal keeps the
first committed record, including its producer and node. Each producer advances
its own sequence even when its event already exists. The response counts newly
stored rows in `ingested` and both sequence retries and source duplicates in
`deduplicated`. The two counts cover the entire acknowledged batch.

An omitted or empty ID uses only producer-local retry handling. Retention
removes the source identity with its event. A producer submitting a new
sequence can therefore record the event again after expiry. Each producer's
acknowledged sequence survives cleanup.

Overlapping deliveries and concurrent producers are serialized. Gaps and
out-of-order batches return `FailedPrecondition` with `expected_sequence` and
`acknowledged_sequence` in the message and a typed `swarm_deploy.nodejournal.v1.SequenceFailure`
status detail. There is no reorder buffer. Retry the missing sequence first.
A full queue returns `ResourceExhausted`; retry with bounded exponential backoff.
Validation errors return `InvalidArgument`, missing records return `NotFound`.
The transport rejects an oversized decoded request with `ResourceExhausted`.
A deadline/cancellation can race a successful commit: retry the same batch to
learn the durable acknowledgement.

`Heartbeat` creates an unknown producer and refreshes liveness and metadata. It
never creates an event or changes sequence/source timestamp state. The response
contains the committed sequence and server time. Producer liveness never moves
backward due to a server clock adjustment.

The journal accepts `source="docker_events"` and `source="procfs"`.
Allowed object types: container, network, volume, image, daemon, service, node, collector.
`sequence`, `occurred_at`, `source`, `scope`, `object_type`, and `action` are
required. Object identifiers and enrichment fields may be absent, since daemon
and collector events do not necessarily identify a container. Exit code is
nullable. Attributes are string key/value pairs.
Timestamps are preserved at nanosecond precision in the range [1678-01-01,
2262-01-01). Attributes are never logged.

Swarm service events have `scope=swarm`, `object_type=service`, Docker service
ID in `actor_id`, and the service name in `service_name`. The supported actions
are `create`, `update` and `remove`. Create and remove have no attributes.
An update may carry any subset of the following changes.

| Docker attributes | Journal attributes | Values |
| --- | --- | --- |
| `image.old`, `image.new` | `image_old`, `image_new` | Bounded UTF-8 image references |
| `replicas.old`, `replicas.new` | `replicas_old`, `replicas_new` | Nonnegative decimal integers (uint64) |
| `updatestate.old`, `updatestate.new` | `update_state_old`, `update_state_new` | `updating`, `paused`, `completed`, `rollback_started`, `rollback_paused`, `rollback_completed` |

Clients can filter these records by object type, action and service name in
`SearchEvents` and retrieve the authoritative record with `GetEvent`.

Swarm node records use `scope=swarm`, `object_type=node`, Docker node ID in
`actor_id`, optional Docker node name/hostname in `actor_name`, and a required
source event ID for cross-manager deduplication.

| Action | Required attributes | Meaning |
| --- | --- | --- |
| `disconnected` | `previous_status=ready`, `status=unknown/down/disconnected` | Docker reported a transition out of ready |
| `connected` | `previous_status=unknown/down/disconnected`, `status=ready` | Docker reported a transition into ready |
| `removed` | None | Docker reported node removal; does not imply a disconnect |

Connectivity events require exactly the two documented status attributes. Extra
attributes, invalid transitions and synthetic `missing` states are rejected.
`occurred_at` is the timestamp of the individual Docker event, not snapshot or
retry time. See node-agent's README for the canonical source identity algorithm.

For Swarm node events, `Event.node_id` is the affected node (`actor_id`), and the existing
`SearchEvents.node_ids` filter selects that node. The observing manager is retained
through `producer_id` and `GetProducer.metadata.node_id`. Other event types keep
their existing producing-node attribution. No database or protobuf field migration
is required.

Local `procfs` events use `scope=local` and the producer's node ID as
`Event.node_id`. The two accepted type/action pairs are `node/rebooted` with
the producer's node ID as `actor_id`, and `daemon/restarted` with its Engine ID
as `actor_id`. Both require a stable lowercase SHA-256 `source_event_id` and
empty attributes and enrichment fields. For `node/rebooted`, `occurred_at` is the
OS boot time from Linux. For `daemon/restarted`, it estimates when the new
dockerd process started. Both times are UTC and use detection time as a fallback
if the source time is unavailable or invalid. A higher sequence can therefore
precede a lower one in chronological searches. `received_at` remains the time
the journal received the event. Several transitions between observations can
produce one confirmed change. An empty result leaves the outage cause unknown.

Limits default to 500 events and 2 MiB per decoded protobuf request. The application
also validates count and payload size. Each text field is at most 4096 bytes;
attributes have at most 128 entries; normalized metadata per event is at most
64 KiB. UTF-8 validity is checked. These bounds protect
read response memory as well as ingestion memory.

### Read API

`SearchEvents` requires inclusive `from`; inclusive `to` defaults to server time
on the first page. It supports node, stack, service, task, container, source,
object type, action, and minimum severity filters. Different fields combine with
AND; values within a repeated field combine with OR. A query accepts at most
500 total repeated filter values. Severity is an inclusive numeric threshold.

Default order is `(occurred_at DESC, id DESC)`; ascending reverses both fields.
The default limit is 100 and maximum is 1000. Opaque page tokens encode an
exclusive `(occurred_at, id)` cursor, original upper time bound, and a fingerprint
of the filters. Reuse exactly the same filters and order; page size may change.
Tokens are versioned, untrusted input, not authorization or long-term bookmarks.
No offsets are used. Pages may be shorter than the requested limit to keep
responses near 3 MiB. `GetEvent` returns one complete normalized record. Records
removed by retention return `NotFound`.

Pagination is a live timeline, not a database snapshot. Concurrent ingestion or
retention can change subsequent pages; tie ordering is deterministic and already
returned rows are not repeated. The first page's `to` is held fixed.

`ListProducers` supports node ID and computed active/stale state, defaults to 100
rows (maximum 1000), and pages by ascending producer UUID. Its token fixes the
status evaluation time; subsequent heartbeats still remain visible. `GetProducer`
returns full state. A producer is stale when `last_seen_at < now - stale_after`;
it is active exactly at the boundary. Status is never stored in the database.
Producers are retained even after all their events expire to preserve deduplication.

### Container resource metrics

The resource contract is published in the same Go module under
`nodejournal/metrics/v1`, with protobuf package
`swarm_deploy.nodejournal.metrics.v1`.
[Protobuf definition](api/nodejournal/metrics/v1/metrics.proto)

`MetricsIngestService.PushMetricsBatch` accepts one node observation at
`collected_at` and zero or more container samples. Node Agent supplies CPU in
cores, throttling as a fraction in [0, 1], memory in bytes and incremental OOM
kills. The acknowledgement means the journal accepted the batch into RAM.
Retries with the same container ID and timestamp replace the open observation.
Each five-minute interval stays open for a 30-second grace period after its end
to accept delayed batches, retries and small clock offsets. Periodic flushes run
at five-minute boundaries plus this grace period. Once a flush finalizes an
interval, a subsequent sample for it returns `FailedPrecondition`. A process
crash can lose unflushed observations.
Graceful shutdown checkpoints unfinished buckets together with their rollups,
including the previous interval while it is within grace, so collection can
resume with exact percentiles. On restart, checkpoints whose grace period has
expired are finalized before hourly maintenance.

`ResourceProfileService` exposes three unary queries. Each requires a positive
protobuf duration. Queries include buckets overlapping the start of the window.
Memory aggregates use MiB and CPU aggregates use cores.

| RPC | Result |
| --- | --- |
| `GetServiceResourceProfile` | Swarm per-replica usage, peak concurrent tasks per five-minute interval, replica skew, memory trend, leaking containers and live node headroom |
| `GetContainerTimeline` | Time-ordered five-minute points and container metadata, selected by task ID or container ID. For a task with multiple containers, returns the most recently observed container. Returns `NotFound` if there are no matching observations |
| `GetNodeTopConsumers` | Swarm, Compose and standalone containers ordered by maximum memory, maximum CPU or total OOM kills. Default limit 10, maximum 1000, ties ordered by container ID |

For windows through `min(48h, resource_metrics.warm_retention)`, the profile uses
five-minute buckets. Longer windows use completed hourly workload aggregates,
so a 48-hour request with 24-hour warm retention still includes the older hours.
Distinct containers and regressions use available five-minute evidence in both cases.
`container_detail_from` and `container_detail_through` bound the first and last
observed intervals. Both are absent when no container detail is available.
The `all` process includes its current RAM buckets in timelines, top consumers
and five-minute profiles. A separate `read` process sees persisted data.

Five-minute p95 uses nearest rank on raw observations. At coarser levels, p95
is estimated by taking the percentile of constituent p95 values weighted by
sample count. Averages are weighted by the same counts. Memory maxima include
the reported peaks. Skew divides the largest per-container mean by the median
of those means, with zero representing an undefined ratio. A multi-hour cold
profile reports the largest observed hourly skew.

The leak detector regresses each container's average memory on elapsed time
after its last OOM bucket. At least 12 five-minute points, slope above 5 MiB/h
and R² above 0.75 produce `MONOTONIC_GROWTH`. Otherwise the profile reports
`SPIKY` when maximum memory exceeds 1.4 times the average, or `STABLE`.
Fewer than 12 observed intervals yield `INSUFFICIENT_DATA` in the absence of
a qualifying per-container series.

The writer uses one connection to `metrics.db` in WAL mode with
`synchronous=NORMAL`, incremental auto-vacuum and a 5-second busy timeout.
After migrations it opens a query-only pool with a limit of
`max(4, runtime.NumCPU())`. Completed five-minute buckets flush in one
transaction. Hourly maintenance compresses pending completed hours, skips
standalone containers seen in only one bucket with zero OOM kills, expires
old rows in batches and runs `incremental_vacuum(100)`. At the hour boundary,
maintenance runs after the last five-minute bucket's grace period and flush.
`resource_metrics.warm_retention` defaults to 72 hours and must be at least one
hour. Warm cleanup never removes rows from the current unfinished hour before
they can be compressed, and protects the preceding hour during its grace period.
Hourly retention defaults to 30 days.

Headroom expires two minutes after collection. Flush also persists the latest
live observation per node. A separate reader can therefore see a node for up
to two minutes after its last persisted observation. Between five-minute flushes
a continuously reporting node can temporarily disappear from that reader.

### Node storage observations

[Storage RPCs](api/nodejournal/metrics/v1/storage.proto) use the same
`resource_metrics` switch and database. `StorageIngestService` accepts
independent complete filesystem and volume inventories. An empty inventory
clears that node's current entries for the reported kind. A repeated collection
time is a no-op with zero accepted entries. Older reports fail with
`FailedPrecondition`. A missing snapshot state means the node has never
reported that kind. A snapshot becomes stale after 15 minutes. Details retain
the last values and cluster totals include only fresh inventories of each kind.

`StorageProfileService` returns the cluster overview, node details, the filtered
volume list and individual volume profiles. A volume belongs to a node and its
Docker creation time identifies its instance. A new instance or an observed
disappearance clears the previous size and history. Without creation time,
only the current report can supply a size. Scan failures preserve the last
successful measurement of the same instance. A missing size is unknown and
zero is a measured value. `UNUSED` means no local container mounts the volume.
A service specification can still reference it.

Filesystem and volume histories retain hourly buckets for 14 days and daily
buckets for 90 days. The volume timeline defaults to seven days and switches
to daily buckets above 14 days. The seven-day trend uses hourly last values
with at least three days between the first and last observations. Forecasts
use available bytes and the growth of the whole filesystem. Shared ZFS datasets
remain visible individually. When multiple datasets share a pool, the overview
excludes that pool from capacity totals and marks the node's capacity incomplete.

The writer upgrades `metrics.db` from schema 1 to 4. Start the writer before
separate readers. A binary that requires schema 1 refuses to start on schema 4.
Use a schema-compatible binary for rollback. Reversing migrations 2–4 removes
all storage observations while preserving the original resource tables.

## Severity

The classifier version `docker-events/v4` is stored with every event alongside
numeric severity and a stable reason. New classifications apply at ingestion;
already stored events retain their original classifier, severity and reason. This is technical significance; expected vs.
unexpected during deployment is the responsibility of swarm-deploy.

| Object/action | Condition | Severity | Reason |
| --- | --- | --- | --- |
| container create/start/stop/destroy | Always | 10 info | container_lifecycle |
| container health_status | `attributes.health_status=running` | 10 info | container_health_running |
| container health_status | `attributes.health_status=healthy` | 10 info | container_healthy |
| container health_status | `attributes.health_status=unhealthy` | 20 warning | container_unhealthy |
| container restart | Always | 20 warning | container_restarted |
| container die | exit code 0 | 10 info | container_exited |
| container die | nonzero exit code | 30 error | container_exit_non_zero |
| container die | absent exit code | 20 warning | container_exit_code_unknown |
| container oom | Always | 30 error | container_oom |
| container kill | `attributes.signal=SIGTERM` / TERM / 15 | 10 info | container_terminated |
| container kill | `attributes.signal=SIGKILL` / KILL / 9 | 20 warning | container_force_killed |
| container kill | Other nonempty signal | 10 info | container_signal_sent |
| service create | Always | 10 info | service_created |
| service remove | Always | 10 info | service_removed |
| service update | No new state | 10 info | service_updated |
| service update | `update_state_new=updating` | 10 info | service_update_started |
| service update | `update_state_new=completed` | 10 info | service_update_completed |
| service update | `update_state_new=paused` | 30 error | service_update_paused |
| service update | `update_state_new=rollback_started` | 20 warning | service_rollback_started |
| service update | `update_state_new=rollback_completed` | 20 warning | service_rollback_completed |
| service update | `update_state_new=rollback_paused` | 30 error | service_rollback_paused |
| node disconnected | Always | 30 error | node_disconnected |
| node connected | Always | 10 info | node_connected |
| node removed | Always | 10 info | node_removed |
| node rebooted | Local boot change detected via procfs | 10 info | node_rebooted |
| network create/destroy/connect/disconnect | Always | 10 info | network_event |
| volume create/destroy/mount/unmount | Always | 10 info | volume_event |
| image pull | Always | 10 info | image_pulled |
| image delete/remove | Always | 10 info | image_deleted |
| image untag | Always | 10 info | image_untagged |
| image tag | Always | 10 info | image_tagged |
| image prune | Always | 10 info | image_pruned |
| daemon reload | Always | 10 info | daemon_reloaded |
| daemon restarted | Local Docker process changed during the same boot | 10 info | daemon_restarted |
| collector gap_detected | Always | 30 error | event_history_gap |
| collector spool_overflow | Always | 40 critical | event_spool_overflow |
| Other valid combinations | Always | 10 info | unclassified_event |

Actions are normalized: use `health_status` with its attribute, not Docker's
combined `health_status: unhealthy` text. Signal matching is case-insensitive.

## Configuration and retention

See [`config.example.yaml`](config.example.yaml) for all defaults. Configuration
uses strict YAML: unknown fields and multiple documents are rejected. Defaults
and validation live together in `internal/config`. Sensitive values are not
logged. Empty `metrics.address` disables the metrics listener and storage sampler.

```yaml
mode: all
grpc:
  address: ":9090"
metrics:
  address: ":9091"
database:
  dsn: /data/node-journal.sqlite
  max_size: 2GiB
resource_metrics:
  enabled: true
  path: ""  # metrics.db beside database.dsn
  warm_retention: 72h # Minimum 1h
  cold_retention: 720h
ingest:
  max_batch_events: 500
  max_request_bytes: 2097152
  queue_size: 128
producers:
  stale_after: 2m
retention:
  period: 720h
  cleanup_interval: 1h
  batch_size: 1000
```

Durations use Go notation (`720h` = 30 days) through `specw.Duration`.
`database.max_size` accepts a byte count or a human-readable size and defaults to
`2GiB`. In `all` and `write` modes it sets SQLite's maximum page count before
migrations and serving begin. The effective limit is rounded down to a whole
database page, and startup fails if an existing database already needs more
pages than the configured limit. Reaching the limit makes SQLite reject growth
with `SQLITE_FULL`; it does not evict events or replace time-based retention.
The limit applies to the main `.sqlite` file, not its WAL and SHM files, so the
volume must have additional headroom for those files.
`period: 0` disables retention. Every cleanup interval, retention deletes events
with `occurred_at` strictly before the cutoff, equally for all severities. Events
exactly at the cutoff survive. Backfilled old events may expire on the next run.
Each deletion commits at most `batch_size` rows and re-enters the shared queue,
giving already queued ingestion work a turn. A full queue defers cleanup until
the next interval. Cancellation stops scheduling and in-progress database work.
Database file size may not shrink after deletion; freed pages are reused.
The binary embeds separate Goose histories under `migrations/sqlite/events`
and `migrations/sqlite/metrics`. Event migration versions and producer records
remain in the primary database. The writer applies each history to its own
database before serving. Setting `resource_metrics.enabled: false` disables the
resource RPCs and workers and skips opening `metrics.db`. Read mode never applies
migrations and rejects a database whose Goose schema version is unsupported.

## Observability

Logs use `log/slog` JSON with context-aware calls. They include lifecycle and safe
operation identifiers, never request bodies, attributes, or database
connection strings. Metrics are served at `/metrics` on the configured listener.
Read mode registers storage collectors only. Each runtime has its own registry.

- `node_journal_events_ingested_total`
- `node_journal_events_deduplicated_total`
- `node_journal_events_rejected_total`
- `node_journal_append_duration_seconds`
- `node_journal_write_queue_depth`
- `node_journal_retention_runs_total`
- `node_journal_retention_errors_total`
- `node_journal_events_deleted_total`
- `node_journal_oldest_event_timestamp_seconds`
- `node_journal_database_size_bytes`

Storage gauges refresh at startup and every 30 seconds; size includes WAL. Oldest
is zero for an empty journal. Rejected counts events in decoded append requests;
requests rejected before protobuf decoding cannot contribute an event count.
Metrics have no producer/node/payload labels.

## Development and verification

```sh
make tools          # pinned Go generators; protoc 36.2 must be installed
make generate       # protobuf and gomock output, committed to Git
git diff --exit-code
make check          # generated drift, tests, lint, vet
go test -race -count=1 ./...
(cd pkg/grpc-api && go test -race -count=1 ./...)
go vet ./...
(cd pkg/grpc-api && go vet ./...)
make build
docker build -t node-journal:local .
```

CI installs protoc 36.2, regenerates committed Go code, and rejects drift.
Go generator versions are pinned in the Makefile. Tests use real temporary SQLite
files and gRPC transports;
dependency-controlled queue/commit tests use generated gomock repositories.

This version intentionally excludes PostgreSQL, partitions, read replicas,
external REST/UI, journald collection, authentication/mTLS, deployment manifests,
alerts, postmortems, and manual mutation/deletion APIs.
