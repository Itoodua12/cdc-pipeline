-- Orders: business table.
CREATE TABLE orders (
                        id           UUID            PRIMARY KEY,
                        customer_id  VARCHAR(255)    NOT NULL,
                        amount       NUMERIC(19, 2)  NOT NULL,
                        currency     VARCHAR(3)      NOT NULL,
                        status       VARCHAR(32)     NOT NULL,
                        created_at   TIMESTAMPTZ     NOT NULL,
                        updated_at   TIMESTAMPTZ     NOT NULL,
                        version      BIGINT          NOT NULL DEFAULT 0
);

CREATE INDEX idx_orders_customer_id ON orders(customer_id);
CREATE INDEX idx_orders_created_at  ON orders(created_at);

-- Outbox: written in the same transaction as the business row.
-- Debezium reads INSERTs from the WAL and the EventRouter SMT publishes
-- them to Kafka.
CREATE TABLE outbox_events (
                               id              UUID         PRIMARY KEY,
                               aggregate_type  VARCHAR(255) NOT NULL,
                               aggregate_id    VARCHAR(255) NOT NULL,
                               type            VARCHAR(255) NOT NULL,
                               payload         JSONB        NOT NULL,
                               created_at      TIMESTAMPTZ  NOT NULL
);

-- Used by the periodic cleanup job.
CREATE INDEX idx_outbox_created_at ON outbox_events(created_at);

-- REPLICA IDENTITY FULL makes Debezium include the full row in WAL records.
-- The outbox is insert-only in practice, but this is the safe default and
-- avoids a class of subtle bugs if a future change introduces UPDATEs/DELETEs.
ALTER TABLE outbox_events REPLICA IDENTITY FULL;

-- Transfer ownership of the outbox table to the debezium user so it can
-- CREATE PUBLICATION (Postgres requires table ownership for this). The
-- outbox is CDC infrastructure, not business data, so this ownership shift
-- is conceptually correct. orders_user keeps DML access to write events.
ALTER TABLE outbox_events OWNER TO debezium;
GRANT INSERT, SELECT, UPDATE, DELETE ON outbox_events TO orders_user;