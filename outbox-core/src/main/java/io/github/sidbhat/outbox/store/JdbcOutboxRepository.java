package io.github.sidbhat.outbox.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.OutboxStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;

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
    private final String insertSql;

    public JdbcOutboxRepository(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, String tableName) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.insertSql = """
                INSERT INTO %s (id, aggregate_type, aggregate_id, event_type, destination, payload, headers,
                                status, attempts, created_at, next_attempt_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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

    Map<String, String> readHeaders(String json) {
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
