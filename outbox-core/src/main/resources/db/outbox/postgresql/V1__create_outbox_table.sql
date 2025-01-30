-- Outbox table. ${table} is replaced with the configured table name.
--
-- sequence_number gives us a stable insertion order to publish in. created_at is
-- not good enough for that: two rows can share a timestamp, and clocks drift
-- between application instances.

CREATE TABLE ${table} (
    id              UUID         NOT NULL PRIMARY KEY,
    sequence_number BIGINT       GENERATED ALWAYS AS IDENTITY,
    aggregate_type  VARCHAR(255) NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    event_type      VARCHAR(255) NOT NULL,
    destination     VARCHAR(255) NOT NULL,
    payload         TEXT         NOT NULL,
    headers         TEXT,
    status          VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
    attempts        INTEGER      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ  NOT NULL,
    next_attempt_at TIMESTAMPTZ  NOT NULL,
    published_at    TIMESTAMPTZ,
    last_error      TEXT
);

-- The relay only ever looks at pending rows, so keep the index small.
CREATE INDEX ${table}_pending_idx
    ON ${table} (sequence_number)
    WHERE status = 'PENDING';

-- Supports the "is there an older pending event for this aggregate?" check that keeps
-- events for one aggregate in order.
CREATE INDEX ${table}_aggregate_idx
    ON ${table} (aggregate_type, aggregate_id, sequence_number)
    WHERE status = 'PENDING';
