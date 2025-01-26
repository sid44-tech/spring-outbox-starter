package io.github.sidbhat.outbox.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.OutboxStatus;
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

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final RowMapper<OutboxRecord> rowMapper = this::mapRow;

    private final String insertSql;
    private final String claimSql;
    private final String markPublishedSql;
    private final String markForRetrySql;
    private final String markDeadSql;

    public JdbcOutboxRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, String tableName) {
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
        this.claimSql = """
                SELECT id, aggregate_type, aggregate_id, event_type, destination, payload, headers,
                       attempts, created_at
                FROM %s
                WHERE status = 'PENDING'
                  AND next_attempt_at <= ?
                ORDER BY sequence_number
                LIMIT ?
                FOR UPDATE SKIP LOCKED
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
