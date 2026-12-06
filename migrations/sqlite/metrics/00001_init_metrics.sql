-- +goose Up
CREATE TABLE container_rollups_5m (
    workload_name TEXT NOT NULL,
    container_id TEXT NOT NULL,
    bucket_ts INTEGER NOT NULL,
    kind TEXT NOT NULL,
    node_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    slot INTEGER NOT NULL,
    samples_count INTEGER NOT NULL,
    cpu_avg REAL NOT NULL,
    cpu_p95 REAL NOT NULL,
    cpu_max REAL NOT NULL,
    cpu_throttled_ratio REAL NOT NULL,
    mem_avg_mb REAL NOT NULL,
    mem_p95_mb REAL NOT NULL,
    mem_max_mb REAL NOT NULL,
    oom_kills INTEGER NOT NULL,
    PRIMARY KEY (workload_name, container_id, bucket_ts)
) WITHOUT ROWID;

CREATE INDEX idx_container_rollups_task ON container_rollups_5m (task_id, bucket_ts) WHERE task_id != '';
CREATE INDEX idx_container_rollups_node ON container_rollups_5m (node_id, bucket_ts);
CREATE INDEX idx_container_rollups_container ON container_rollups_5m (container_id, bucket_ts);
CREATE INDEX idx_container_rollups_time ON container_rollups_5m (bucket_ts);

CREATE TABLE workload_rollups_1h (
    kind TEXT NOT NULL,
    workload_name TEXT NOT NULL,
    bucket_ts INTEGER NOT NULL,
    samples_count INTEGER NOT NULL,
    observed_buckets INTEGER NOT NULL,
    active_tasks_max INTEGER NOT NULL,
    cpu_avg REAL NOT NULL,
    cpu_p95 REAL NOT NULL,
    cpu_max REAL NOT NULL,
    cpu_throttled_ratio REAL NOT NULL,
    mem_avg_mb REAL NOT NULL,
    mem_p95_mb REAL NOT NULL,
    mem_max_mb REAL NOT NULL,
    mem_skew_ratio REAL NOT NULL,
    cpu_skew_ratio REAL NOT NULL,
    oom_kills INTEGER NOT NULL,
    PRIMARY KEY (kind, workload_name, bucket_ts)
) WITHOUT ROWID;
CREATE INDEX idx_workload_rollups_time ON workload_rollups_1h (bucket_ts);

-- The writer checkpoints only unfinished buckets on graceful shutdown, so it
-- can resume their exact percentile and deduplication state after restart.
CREATE TABLE open_metric_buckets (
    container_id TEXT NOT NULL,
    bucket_ts INTEGER NOT NULL,
    samples BLOB NOT NULL,
    PRIMARY KEY (container_id, bucket_ts)
) WITHOUT ROWID;

CREATE TABLE node_headroom (
    node_id TEXT PRIMARY KEY,
    total_cpu REAL NOT NULL,
    free_cpu REAL NOT NULL,
    total_mem INTEGER NOT NULL,
    available_mem INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) WITHOUT ROWID;

-- Completed hours awaiting compression, including hours interrupted by a restart.
CREATE TABLE pending_metric_hours (bucket_ts INTEGER PRIMARY KEY);

-- +goose Down
DROP TABLE pending_metric_hours;
DROP TABLE node_headroom;
DROP TABLE open_metric_buckets;
DROP TABLE workload_rollups_1h;
DROP TABLE container_rollups_5m;
