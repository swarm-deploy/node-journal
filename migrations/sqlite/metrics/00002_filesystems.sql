-- +goose Up
CREATE TABLE storage_snapshots (
    node_id       TEXT    NOT NULL,
    kind          TEXT    NOT NULL CHECK (kind IN ('filesystems', 'volumes')),
    collected_at  INTEGER NOT NULL,
    PRIMARY KEY (node_id, kind)
);

CREATE TABLE node_filesystems (
    node_id          TEXT    NOT NULL,
    device           TEXT    NOT NULL,
    mount_point      TEXT    NOT NULL,
    fs_type          TEXT    NOT NULL,
    total_bytes      INTEGER NOT NULL,
    used_bytes       INTEGER NOT NULL,
    available_bytes  INTEGER NOT NULL,
    inodes_total     INTEGER NOT NULL,
    inodes_used      INTEGER NOT NULL,
    inodes_free      INTEGER NOT NULL,
    read_only        INTEGER NOT NULL DEFAULT 0,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (node_id, device)
);

CREATE TABLE filesystem_rollups_1h (
    node_id             TEXT    NOT NULL,
    device              TEXT    NOT NULL,
    bucket_ts           INTEGER NOT NULL,
    total_bytes         INTEGER NOT NULL,
    used_bytes_max      INTEGER NOT NULL,
    used_bytes_last     INTEGER NOT NULL,
    available_bytes_min INTEGER NOT NULL,
    inodes_used_max     INTEGER NOT NULL,
    sample_count        INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (node_id, device, bucket_ts)
);

CREATE INDEX idx_fs_rollups_1h_ts ON filesystem_rollups_1h (bucket_ts);

CREATE TABLE filesystem_rollups_1d (
    node_id             TEXT    NOT NULL,
    device              TEXT    NOT NULL,
    fs_type             TEXT    NOT NULL,
    bucket_ts           INTEGER NOT NULL,
    total_bytes         INTEGER NOT NULL,
    used_bytes_max      INTEGER NOT NULL,
    used_bytes_last     INTEGER NOT NULL,
    available_bytes_min INTEGER NOT NULL,
    inodes_used_max     INTEGER NOT NULL,
    sample_count        INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (node_id, device, bucket_ts)
);

CREATE INDEX idx_fs_rollups_1d_ts ON filesystem_rollups_1d (bucket_ts);

-- +goose Down
DROP TABLE IF EXISTS filesystem_rollups_1d;
DROP TABLE IF EXISTS filesystem_rollups_1h;
DROP TABLE IF EXISTS node_filesystems;
DROP TABLE IF EXISTS storage_snapshots;
