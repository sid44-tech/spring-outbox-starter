package io.github.sid44tech.outbox.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.OutboxStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * {@link OutboxRepository} backed by a PostgreSQL table.
 * <p>
 * Uses a {@link JdbcTemplate}, which picks up the connection bound to the current
 * Spring-managed transaction through {@code DataSourceUtils}. So an insert made from
 * inside a {@code @Transactional} method commits or rolls back together with
 * everything else the method did.
 */
public class JdbcOutboxRepository implements OutboxRepository {

    private static final TypeReference<Map<String, String>> HEADERS_TYPE = new TypeReference<>() {
    };

    // Leaves room for the "_aggregate_idx" style suffixes within PostgreSQL's 63 chars.
    private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,47}");

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<OutboxRecord> rowMapper = this::mapRow;

    private final String insertSql;
    private final String claimSql;
    private final String markPublishedSql;
    private final String markForRetrySql;
    private final String markDeadSql;
    private final String deletePublishedSql;

    public JdbcOutboxRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, String tableName) {
        requireValidTableName(tableName);
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.insertSql = """
                INSERT INTO %s (id, aggregate_type, aggregate_id, event_type, destination, payload, headers,
                                status, attempts, created_at, next_attempt_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """.formatted(tableName);
        // SKIP LOCKED is what makes it safe to run the relay on every instance of the
        // application: rows locked by another poller are simply not returned, instead of
        // blocking until that poller commits.
        //
        // The NOT EXISTS keeps events for one aggregate in order. Only the oldest pending
        // event of each aggregate is eligible, so a later event can't overtake an earlier
        // one that is waiting for a retry or is locked by another instance (that row is
        // still PENDING as far as we can see, so its successors stay ineligible).
        this.claimSql = """
                SELECT e.id, e.aggregate_type, e.aggregate_id, e.event_type, e.destination, e.payload,
                       e.headers, e.attempts, e.created_at
                FROM %1$s e
                WHERE e.status = 'PENDING'
                  AND e.next_attempt_at <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM %1$s earlier
                      WHERE earlier.aggregate_type = e.aggregate_type
                        AND earlier.aggregate_id = e.aggregate_id
                        AND earlier.status = 'PENDING'
                        AND earlier.sequence_number < e.sequence_number)
                ORDER BY e.sequence_number
                LIMIT ?
                FOR UPDATE OF e SKIP LOCKED
                """.formatted(tableName);
        this.markPublishedSql = """
                UPDATE %s SET status = 'PUBLISHED', published_at = ?, last_error = NULL WHERE id = ?
                """.formatted(tableName);
        this.markForRetrySql = """
                UPDATE %s SET attempts = ?, next_attempt_at = ?, last_error = ? WHERE id = ?
                """.formatted(tableName);
        this.markDeadSql = """
                UPDATE %s SET status = 'DEAD', attempts = ?, last_error = ? WHERE id = ?
                """.formatted(tableName);
        // Delete in chunks so a large backlog doesn't turn into one huge, long-running delete.
        this.deletePublishedSql = """
                DELETE FROM %1$s WHERE id IN (
                    SELECT id FROM %1$s
                    WHERE status = 'PUBLISHED' AND published_at < ?
                    LIMIT ?)
                """.formatted(tableName);
    }

    /**
     * The table name is concatenated into SQL, so it must be a plain identifier. This
     * keeps a typo (or worse) in configuration from turning into broken or injected SQL.
     */
    public static String requireValidTableName(String tableName) {
        if (tableName == null || !TABLE_NAME.matcher(tableName).matches()) {
            throw new IllegalArgumentException("Invalid outbox table name '" + tableName
                    + "': use letters, digits and underscores only (max 48 characters)");
        }
        return tableName;
    }

    @Override
    public void insert(OutboxRecord record) {
        OffsetDateTime createdAt = toTimestamp(record.createdAt());
        jdbcTemplate.update(insertSql,
                record.id(),
                record.aggregateType(),
                record.aggregateId(),
                record.eventType(),
                record.destination(),
                record.payload(),
                writeHeaders(record.headers()),
                OutboxStatus.PENDING.name(),
                record.attempts(),
                createdAt,
                createdAt);
    }

    @Override
    public List<OutboxRecord> claimBatch(int limit, Instant now) {
        return jdbcTemplate.query(claimSql, rowMapper, toTimestamp(now), limit);
    }

    @Override
    public void markPublished(UUID id, Instant publishedAt) {
        jdbcTemplate.update(markPublishedSql, toTimestamp(publishedAt), id);
    }

    @Override
    public void markForRetry(UUID id, int attempts, Instant nextAttemptAt, String error) {
        jdbcTemplate.update(markForRetrySql, attempts, toTimestamp(nextAttemptAt), error, id);
    }

    @Override
    public void markDead(UUID id, int attempts, String error) {
        jdbcTemplate.update(markDeadSql, attempts, error, id);
    }

    @Override
    public int deletePublishedBefore(Instant cutoff, int limit) {
        return jdbcTemplate.update(deletePublishedSql, toTimestamp(cutoff), limit);
    }

    private OutboxRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new OutboxRecord(
                rs.getObject("id", UUID.class),
                rs.getString("aggregate_type"),
                rs.getString("aggregate_id"),
                rs.getString("event_type"),
                rs.getString("destination"),
                rs.getString("payload"),
                readHeaders(rs.getString("headers")),
                rs.getInt("attempts"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant());
    }

    private String writeHeaders(Map<String, String> headers) {
        if (headers.isEmpty()) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(headers);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize outbox headers", e);
        }
    }

    private Map<String, String> readHeaders(String json) {
        if (json == null || json.isEmpty()) {
            return Map.of();
        }
        try {
            return objectMapper.readValue(json, HEADERS_TYPE);
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not read outbox headers", e);
        }
    }

    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
