CREATE TABLE orders (
    id          UUID           PRIMARY KEY,
    customer_id VARCHAR(255)   NOT NULL,
    amount      NUMERIC(19, 2) NOT NULL,
    created_at  TIMESTAMPTZ    NOT NULL
);

-- Used by the consumer side to drop duplicate deliveries.
CREATE TABLE processed_event (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL
);
