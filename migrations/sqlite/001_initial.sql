-- +goose Up
CREATE TABLE producers (
 id TEXT PRIMARY KEY NOT NULL CHECK (length(id) = 36),
 node_id TEXT NOT NULL CHECK (length(node_id) > 0),
 node_name TEXT NOT NULL,
 engine_id TEXT NOT NULL,
 agent_version TEXT NOT NULL,
 created_at INTEGER NOT NULL,
 last_seen_at INTEGER NOT NULL,
 last_sequence INTEGER NOT NULL DEFAULT 0 CHECK (last_sequence >= 0),
 last_occurred_at INTEGER
);
CREATE TABLE events (
 id TEXT PRIMARY KEY NOT NULL CHECK (length(id) = 36),
 producer_id TEXT NOT NULL REFERENCES producers(id),
 sequence INTEGER NOT NULL CHECK (sequence > 0),
 node_id TEXT NOT NULL CHECK (length(node_id) > 0),
 occurred_at INTEGER NOT NULL,
 received_at INTEGER NOT NULL,
 source TEXT NOT NULL CHECK (length(source) > 0),
 scope TEXT NOT NULL CHECK (length(scope) > 0),
 object_type TEXT NOT NULL CHECK (length(object_type) > 0),
 action TEXT NOT NULL CHECK (length(action) > 0),
 severity INTEGER NOT NULL CHECK (severity IN (10,20,30,40)),
 severity_reason TEXT NOT NULL CHECK (length(severity_reason) > 0),
 classifier TEXT NOT NULL CHECK (length(classifier) > 0),
 actor_id TEXT NOT NULL,
 actor_name TEXT NOT NULL,
 stack_name TEXT,
 service_name TEXT,
 task_id TEXT,
 task_name TEXT,
 container_id TEXT,
 image TEXT,
 exit_code INTEGER,
 attributes TEXT NOT NULL CHECK (json_valid(attributes)),
 raw BLOB CHECK (raw IS NULL OR json_valid(raw)),
 UNIQUE (producer_id, sequence)
);
CREATE INDEX events_occurred_at ON events (occurred_at DESC);
CREATE INDEX events_severity ON events (severity, occurred_at DESC);
CREATE INDEX events_node ON events (node_id, occurred_at DESC);
CREATE INDEX events_stack ON events (stack_name, occurred_at DESC) WHERE stack_name IS NOT NULL;
CREATE INDEX events_service ON events (service_name, occurred_at DESC) WHERE service_name IS NOT NULL;
CREATE INDEX events_task ON events (task_id, occurred_at DESC) WHERE task_id IS NOT NULL;
CREATE INDEX events_container ON events (container_id, occurred_at DESC) WHERE container_id IS NOT NULL;
CREATE INDEX events_object_action ON events (object_type, action, occurred_at DESC);
CREATE INDEX producers_node ON producers (node_id, id);
CREATE INDEX producers_seen ON producers (last_seen_at, id);

-- +goose Down
DROP TABLE events;
DROP TABLE producers;
