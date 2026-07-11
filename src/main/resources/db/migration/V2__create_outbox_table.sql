CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    result_id    BIGINT       NOT NULL REFERENCES result (id),
    payload      JSONB        NOT NULL,
    routing_key  VARCHAR(128) NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

-- Index for the poller: fetch unpublished rows quickly, in insertion order.
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox (id)
    WHERE published_at IS NULL;
