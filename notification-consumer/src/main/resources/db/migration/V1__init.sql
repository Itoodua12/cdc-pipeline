-- Idempotency table: every processed event UUID is recorded here.
-- The consumer checks this before applying any side effect.
CREATE TABLE processed_events (
    event_id     UUID         PRIMARY KEY,
    event_type   VARCHAR(255) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_processed_events_processed_at ON processed_events(processed_at);

-- Read model: a denormalized projection of orders, built from events.
-- This is what queries hit, not the producer's database.
CREATE TABLE order_read_model (
    order_id            UUID            PRIMARY KEY,
    customer_id         VARCHAR(255)    NOT NULL,
    amount              NUMERIC(19, 2)  NOT NULL,
    currency            VARCHAR(3)      NOT NULL,
    status              VARCHAR(32)     NOT NULL,
    created_at          TIMESTAMPTZ     NOT NULL,
    last_updated_at     TIMESTAMPTZ     NOT NULL,
    cancellation_reason TEXT
);

CREATE INDEX idx_order_read_model_customer_id ON order_read_model(customer_id);
CREATE INDEX idx_order_read_model_status      ON order_read_model(status);
