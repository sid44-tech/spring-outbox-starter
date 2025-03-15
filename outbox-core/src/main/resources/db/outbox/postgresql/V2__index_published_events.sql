-- Lets the retention job find old published rows without scanning the table.
CREATE INDEX ${table}_published_idx
    ON ${table} (published_at)
    WHERE status = 'PUBLISHED';
