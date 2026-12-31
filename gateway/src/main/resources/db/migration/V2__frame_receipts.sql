-- Both terminal outcomes compete for one key, including on rebalance.
CREATE TABLE frame_receipts (
    source_id     TEXT PRIMARY KEY,
    topic         TEXT NOT NULL,
    partition_id  INTEGER NOT NULL,
    record_offset BIGINT NOT NULL,
    outcome       TEXT NOT NULL CHECK (outcome IN ('PROCESSED', 'FAILED')),
    failure_type  TEXT,
    recorded_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK ((outcome = 'FAILED') = (failure_type IS NOT NULL))
);

CREATE INDEX incidents_window ON incidents (camera_id, label, status, updated_at DESC, id DESC);
