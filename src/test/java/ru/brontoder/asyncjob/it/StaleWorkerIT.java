package ru.brontoder.asyncjob.it;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class StaleWorkerIT extends AbstractIntegrationTest {

    @Autowired
    private TaskWorkRepository repository;

    @Test
    void oldWorkerCannotOverwriteNewAttempt() {
        // 1. Создаём задачу в NEW
        UUID eventId = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, created_at, version)
                VALUES (:eventId, 'stale-test', 1000, :hash, 'NEW', 0, now(), 0)
                """)
                .param("eventId", eventId)
                .param("hash", "c".repeat(64))
                .update();

        long taskId = jdbc.sql("SELECT id FROM tasks WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(Long.class)
                .single();

        // 2. Попытка A захватывает задачу
        UUID executionA = UUID.randomUUID();
        var runA = repository.captureNext(executionA, 1000); // аренда 1 секунда
        assertThat(runA).isPresent();

        // 3. Имитируем истечение аренды (ставим lease_until в прошлое)
        jdbc.sql("UPDATE tasks SET lease_until = now() - interval '1 minute' WHERE id = :id")
                .param("id", taskId)
                .update();

        // 4. Вызываем восстановление (шедулер)
        int recovered = repository.recoverExpiredLeases(0, 3);
        assertThat(recovered).isEqualTo(1);

        // 5. Проверяем, что задача вернулась в NEW
        Map<String, Object> row = jdbc.sql("SELECT status, attempts FROM tasks WHERE id = :id")
                .param("id", taskId)
                .query()
                .singleRow();
        assertThat(row.get("status")).isEqualTo("NEW");
        assertThat(((Number) row.get("attempts")).intValue()).isEqualTo(1);

        // 6. Попытка B захватывает задачу
        UUID executionB = UUID.randomUUID();
        var runB = repository.captureNext(executionB, 30_000);
        assertThat(runB).isPresent();

        // 7. Попытка A пытается обновить прогресс, завершить, продлить аренду — всё должно вернуть false
        boolean progressUpdated = repository.updateProgress(taskId, executionA, 50);
        assertThat(progressUpdated).isFalse();

        boolean finished = repository.finish(taskId, executionA, TaskStatus.COMPLETED, "done");
        assertThat(finished).isFalse();

        boolean leaseExtended = repository.extendLease(taskId, executionA, 30_000);
        assertThat(leaseExtended).isFalse();

        // 8. Проверяем, что в базе осталось состояние попытки B (execution_id = B)
        UUID currentExecutionId = jdbc.sql("SELECT execution_id FROM tasks WHERE id = :id")
                .param("id", taskId)
                .query(UUID.class)
                .single();
        assertThat(currentExecutionId).isEqualTo(executionB);
    }
}