package ru.brontoder.asyncjob.repository;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;

import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class TaskWorkRepository {

    private final JdbcClient jdbc;

    // Захват: берём готовую NEW-задачу (время повтора уже наступило), ставим аренду и увеличиваем attempts
    public Optional<TaskRun> captureNext(UUID executionId, long leaseMs) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET status       = 'IN_PROGRESS',
                               execution_id = :executionId,
                               started_at   = CURRENT_TIMESTAMP,
                               lease_until  = CURRENT_TIMESTAMP + make_interval(secs => :leaseSec),
                               attempts     = attempts + 1,
                               version      = version + 1
                         WHERE id = (
                               SELECT id
                                 FROM tasks
                                WHERE status = 'NEW'
                                  AND (next_retry_at IS NULL OR next_retry_at <= CURRENT_TIMESTAMP)
                                ORDER BY next_retry_at NULLS FIRST, id
                                LIMIT 1
                                  FOR UPDATE SKIP LOCKED
                         )
                        RETURNING id, name, duration, attempts
                        """)
                .param("executionId", executionId)
                .param("leaseSec", leaseMs / 1000.0)
                .query((rs, rowNum) -> new TaskRun(
                        rs.getLong("id"),
                        executionId,
                        rs.getString("name"),
                        rs.getLong("duration"),
                        rs.getInt("attempts")))
                .optional();
    }

    // Продление аренды: вызывается из «сердцебиения» каждые lease / 3.
    // 0 строк означает, что аренду уже отозвали, и выполнение нужно остановить.
    public boolean extendLease(long id, UUID executionId, long leaseMs) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET lease_until = CURRENT_TIMESTAMP + make_interval(secs => :leaseSec)
                         WHERE id = :id
                           AND execution_id = :executionId
                           AND status = 'IN_PROGRESS'
                        """)
                .param("leaseSec", leaseMs / 1000.0)
                .param("id", id)
                .param("executionId", executionId)
                .update() == 1;
    }

    // Прогресс пишется только текущей попыткой. Чужая или уже завершённая задача не меняется.
    public boolean updateProgress(long id, UUID executionId, int progress) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET progress = :progress,
                               version  = version + 1
                         WHERE id = :id
                           AND execution_id = :executionId
                           AND status = 'IN_PROGRESS'
                        """)
                .param("progress", progress)
                .param("id", id)
                .param("executionId", executionId)
                .update() == 1;
    }

    // Финиш: COMPLETED или FAILED. Условие защищает от старой попытки так же, как прогресс.
    public boolean finish(long id, UUID executionId, TaskStatus status, String result) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET status      = :status,
                               progress    = CASE WHEN :status = 'COMPLETED' THEN 100 ELSE progress END,
                               result      = :result,
                               finished_at = CURRENT_TIMESTAMP,
                               lease_until = NULL,
                               version     = version + 1
                         WHERE id = :id
                           AND execution_id = :executionId
                           AND status = 'IN_PROGRESS'
                        """)
                .param("status", status.name())
                .param("result", result)
                .param("id", id)
                .param("executionId", executionId)
                .update() == 1;
    }

    // Временная ошибка: вернуть в NEW с задержкой, либо FAILED при исчерпании попыток.
    // Постоянная ошибка передаётся с final = true.
    public boolean releaseWithError(long id, UUID executionId, boolean fail,
                                    long delaySeconds, String lastError) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET status        = CASE WHEN :fail THEN 'FAILED' ELSE 'NEW' END,
                               execution_id  = NULL,
                               lease_until   = NULL,
                               next_retry_at = CASE WHEN :fail THEN NULL
                                                    ELSE CURRENT_TIMESTAMP + make_interval(secs => :delaySec) END,
                               last_error    = :lastError,
                               finished_at   = CASE WHEN :fail THEN CURRENT_TIMESTAMP ELSE NULL END,
                               version       = version + 1
                         WHERE id = :id
                           AND execution_id = :executionId
                           AND status = 'IN_PROGRESS'
                        """)
                .param("fail", fail)
                .param("delaySec", delaySeconds)
                .param("lastError", lastError)
                .param("id", id)
                .param("executionId", executionId)
                .update() == 1;
    }

    // Атомарный отзыв просроченных аренд. Возвращает число отозванных задач.
    public int recoverExpiredLeases(long delaySeconds, int maxAttempts) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET status        = CASE WHEN attempts >= :maxAttempts THEN 'FAILED' ELSE 'NEW' END,
                               execution_id  = NULL,
                               lease_until   = NULL,
                               next_retry_at = CASE WHEN attempts >= :maxAttempts THEN NULL
                                                    ELSE CURRENT_TIMESTAMP + make_interval(secs => :delaySec) END,
                               last_error    = 'lease expired',
                               finished_at   = CASE WHEN attempts >= :maxAttempts THEN CURRENT_TIMESTAMP ELSE NULL END,
                               version       = version + 1
                         WHERE status = 'IN_PROGRESS'
                           AND lease_until < CURRENT_TIMESTAMP
                        """)
                .param("maxAttempts", maxAttempts)
                .param("delaySec", delaySeconds)
                .update();
    }
}