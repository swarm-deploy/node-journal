-- +goose Up
CREATE TABLE volume_rollups_1h (
    node_id          TEXT    NOT NULL,
    volume_name      TEXT    NOT NULL,
    bucket_ts        INTEGER NOT NULL,
    size_bytes_max   INTEGER NOT NULL,
    size_bytes_last  INTEGER NOT NULL,
    inode_count_last INTEGER NOT NULL,
    sample_count     INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (node_id, volume_name, bucket_ts),
    FOREIGN KEY (node_id, volume_name)
        REFERENCES node_volumes (node_id, volume_name) ON DELETE CASCADE
);

CREATE INDEX idx_vol_rollups_1h_ts ON volume_rollups_1h (bucket_ts);

CREATE TABLE volume_rollups_1d (
    node_id          TEXT    NOT NULL,
    volume_name      TEXT    NOT NULL,
    bucket_ts        INTEGER NOT NULL,
    size_bytes_max   INTEGER NOT NULL,
    size_bytes_last  INTEGER NOT NULL,
    inode_count_last INTEGER NOT NULL,
    sample_count     INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (node_id, volume_name, bucket_ts),
    FOREIGN KEY (node_id, volume_name)
        REFERENCES node_volumes (node_id, volume_name) ON DELETE CASCADE
);

CREATE INDEX idx_vol_rollups_1d_ts ON volume_rollups_1d (bucket_ts);

-- +goose Down
DROP TABLE IF EXISTS volume_rollups_1d;
DROP TABLE IF EXISTS volume_rollups_1h;
