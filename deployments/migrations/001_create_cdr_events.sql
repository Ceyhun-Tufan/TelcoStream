CREATE TABLE IF NOT EXISTS cdr_events (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL,
    subscriber_id TEXT NOT NULL,
    data_used_mb BIGINT NOT NULL CHECK (data_used_mb > 0),
    cell_tower_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_cdr_events_subscriber_ts
    ON cdr_events (subscriber_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_cdr_events_event_id
    ON cdr_events (event_id);
