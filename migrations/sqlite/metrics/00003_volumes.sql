-- +goose Up
CREATE TABLE node_volumes (
    node_id          TEXT    NOT NULL,
    volume_name      TEXT    NOT NULL,
    driver           TEXT    NOT NULL,
    mountpoint       TEXT    NOT NULL,
    filesystem_device TEXT,
    status           TEXT    NOT NULL,
    size_bytes       INTEGER,
    inode_count      INTEGER,
    sizing_status    TEXT    NOT NULL,
    sized_at         INTEGER,
    scan_duration_ms INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER,
    labels_json      TEXT    NOT NULL DEFAULT '{}',
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (node_id, volume_name)
);

CREATE INDEX idx_node_volumes_status ON node_volumes (status, node_id);
CREATE INDEX idx_node_volumes_filesystem ON node_volumes (node_id, filesystem_device);

CREATE TABLE node_volume_attachments (
    node_id           TEXT    NOT NULL,
    volume_name       TEXT    NOT NULL,
    container_id      TEXT    NOT NULL,
    container_name    TEXT    NOT NULL,
    container_kind    TEXT    NOT NULL,
    stack_name        TEXT    NOT NULL DEFAULT '',
    service_name      TEXT    NOT NULL DEFAULT '',
    destination       TEXT    NOT NULL,
    rw                INTEGER NOT NULL DEFAULT 1,
    container_running INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (node_id, volume_name, container_id, destination),
    FOREIGN KEY (node_id, volume_name)
        REFERENCES node_volumes (node_id, volume_name)
        ON DELETE CASCADE
);

CREATE INDEX idx_vol_attachments_service ON node_volume_attachments (service_name, stack_name);

-- +goose Down
DROP TABLE IF EXISTS node_volume_attachments;
DROP TABLE IF EXISTS node_volumes;
