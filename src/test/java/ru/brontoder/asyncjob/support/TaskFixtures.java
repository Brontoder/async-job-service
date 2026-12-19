package ru.brontoder.asyncjob.support;

import org.springframework.jdbc.core.simple.JdbcClient;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;

public final class TaskFixtures {

    private TaskFixtures() {}

    /** Вставляет задачу в статусе NEW и возвращает её id. */
    public static long insertNew(JdbcClient jdbc, String name, long durationMs) {
        return jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, created_at, version)
                VALUES (:eventId, :name, :duration, :hash, 'NEW', 0, now(), 0)
                RETURNING id
                """)
                .param("eventId", UUID.randomUUID())
                .param("name", name)
                .param("duration", durationMs)
                .param("hash", randomHash())
                .query(Long.class)
                .single();
    }

    /** Вставляет задачу в статусе IN_PROGRESS с заданной арендой. */
    /** Вставляет задачу в статусе IN_PROGRESS с заданной арендой. */
    public static long insertInProgress(JdbcClient jdbc, String name, long durationMs,
                                        UUID executionId, Duration leaseFromNow) {
        OffsetDateTime leaseUntil = Instant.now().plus(leaseFromNow).atOffset(ZoneOffset.UTC);
        return jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress,
                                   created_at, started_at, execution_id, lease_until, version, attempts)
                VALUES (:eventId, :name, :duration, :hash, 'IN_PROGRESS', 0,
                        now(), now(), :executionId, :leaseUntil, 0, 1)
                RETURNING id
                """)
                .param("eventId", UUID.randomUUID())
                .param("name", name)
                .param("duration", durationMs)
                .param("hash", randomHash())
                .param("executionId", executionId)
                .param("leaseUntil", leaseUntil)
                .query(Long.class)
                .single();
    }

    /** Вставляет задачу в статусе FAILED. */
    public static long insertFailed(JdbcClient jdbc, String name, long durationMs, String error) {
        return jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress,
                                   created_at, finished_at, attempts, last_error, version)
                VALUES (:eventId, :name, :duration, :hash, 'FAILED', 0,
                        now(), now(), 1, :error, 0)
                RETURNING id
                """)
                .param("eventId", UUID.randomUUID())
                .param("name", name)
                .param("duration", durationMs)
                .param("hash", randomHash())
                .param("error", error)
                .query(Long.class)
                .single();
    }

    /** Возвращает строку из таблицы tasks в виде Map. */
    public static Map<String, Object> row(JdbcClient jdbc, long id) {
        return jdbc.sql("SELECT * FROM tasks WHERE id = :id")
                .param("id", id)
                .query()
                .singleRow();
    }

    private static String randomHash() {
        return UUID.randomUUID().toString().replace("-", "")
                + UUID.randomUUID().toString().replace("-", "");
    }
}