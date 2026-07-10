CREATE TABLE IF NOT EXISTS result (
    id          BIGSERIAL PRIMARY KEY,
    message_id  UUID        NOT NULL,
    user_id     BIGINT      NOT NULL,
    action      VARCHAR(64) NOT NULL,
    result      BOOLEAN     NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uk_result_message_id UNIQUE (message_id)
);

CREATE INDEX IF NOT EXISTS idx_result_user_id ON result (user_id);
