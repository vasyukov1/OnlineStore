DROP TABLE IF EXISTS orders;

CREATE TABLE orders (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    amount FLOAT NOT NULL DEFAULT 0,
    description TEXT,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE outbox (
    id            UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    occurred_at   TIMESTAMPTZ     NOT NULL DEFAULT now(),
    event_type    TEXT            NOT NULL,
    payload       JSONB           NOT NULL,
    dispatched_at TIMESTAMPTZ
);

CREATE TABLE inbox (
   id VARCHAR(255) PRIMARY KEY,
   received_at TIMESTAMP NOT NULL,
   event_type VARCHAR(100) NOT NULL,
   payload BYTEA NOT NULL,
   processed_at TIMESTAMP NULL,
   source VARCHAR(100) NOT NULL,
   partition_num INTEGER NOT NULL,
   offset_num BIGINT NOT NULL
);