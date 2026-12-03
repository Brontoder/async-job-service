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

    // Атомарно берёт самую раннюю NEW-задачу. Занятые другими строки пропускаются.
    public Optional<TaskRun> captureNext(UUID executionId) {
        return jdbc.sql("""
                        UPDATE tasks
                           SET status       = 'IN_PROGRESS',
                               execution_id = :executionId,
                               started_at   = CURRENT_TIMESTAMP,
                               version      = version + 1
                         WHERE id = (
                               SELECT id
                                 FROM tasks
                                WHERE status = 'NEW'
                                ORDER BY id
                                LIMIT 1
                                  FOR UPDATE SKIP LOCKED
                         )
                        RETURNING id, name, duration
                        """)
                .param("executionId", executionId)
                .query((rs, rowNum) -> new TaskRun(
                        rs.getLong("id"),
                        executionId,
                        rs.getString("name"),
                        rs.getLong("duration")))
                .optional();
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
}