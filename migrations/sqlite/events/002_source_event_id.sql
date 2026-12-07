-- +goose Up
ALTER TABLE events ADD COLUMN source_event_id TEXT;
CREATE UNIQUE INDEX events_source_identity ON events (source, source_event_id)
 WHERE source_event_id IS NOT NULL;

-- +goose Down
DROP INDEX events_source_identity;
ALTER TABLE events DROP COLUMN source_event_id;
