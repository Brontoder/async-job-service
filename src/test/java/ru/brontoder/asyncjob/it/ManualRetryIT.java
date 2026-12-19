package ru.brontoder.asyncjob.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import ru.brontoder.asyncjob.exception.TaskNotFailedException;
import ru.brontoder.asyncjob.exception.TaskNotFoundException;
import ru.brontoder.asyncjob.service.ManualRetryService;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;
import ru.brontoder.asyncjob.support.TaskFixtures;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Ручной повтор задачи (вопрос 4 статьи).
class ManualRetryIT extends AbstractIntegrationTest {

    private static final String SUCCESS = "success";
    private static final String NOT_FAILED = "not-failed";

    @Autowired
    private ManualRetryService retryService;

    // ---------- 1. FAILED переходит в NEW со сбросом полей ----------

    @Test
    void failedTaskIsResetToNew() {
        long id = TaskFixtures.insertFailed(jdbc, "failed", 1000, "boom");

        retryService.retry(id);

        // Если в тестовом профиле работают фоновые воркеры, они могут захватить задачу
        // сразу после сброса, и статус окажется IN_PROGRESS.
        // СВЕРИТЬ: какие поля сбрасывает Task.resetForManualRetry()
        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("status")).isEqualTo("NEW");
        assertThat(row.get("attempts")).isEqualTo(0);
        assertThat(row.get("last_error")).isNull();
        assertThat(row.get("next_retry_at")).isNull();
        assertThat(row.get("finished_at")).isNull();
        assertThat(row.get("execution_id")).isNull();
    }

    // ---------- 2. NEW, IN_PROGRESS и COMPLETED повторить нельзя ----------

    @ParameterizedTest
    @ValueSource(strings = {"NEW", "IN_PROGRESS", "COMPLETED"})
    void nonFailedTaskIsRejected(String status) {
        long id = insertWithStatus(status);

        assertThatThrownBy(() -> retryService.retry(id))
                .isInstanceOf(TaskNotFailedException.class);
    }

    // ---------- 3. Несуществующий id ----------

    @Test
    void unknownIdIsRejected() {
        assertThatThrownBy(() -> retryService.retry(999_999L))
                .isInstanceOf(TaskNotFoundException.class);
    }

    // ---------- 4. Два параллельных вызова для одной FAILED-задачи ----------
    // Блокировка строки пропускает вызовы по очереди: первый сбрасывает задачу,
    // второй видит уже не FAILED и получает TaskNotFailedException.
    // Код 409 для этого исключения проверяется в TaskApiIT.

    @Test
    void concurrentRetriesOnlyOneSucceeds() throws Exception {
        long id = TaskFixtures.insertFailed(jdbc, "failed", 1000, "boom");
        CountDownLatch start = new CountDownLatch(1);

        Callable<String> call = () -> {
            start.await();
            try {
                retryService.retry(id);
                return SUCCESS;
            } catch (TaskNotFailedException e) {
                return NOT_FAILED;
            }
        };

        ExecutorService pool = Executors.newFixedThreadPool(2);
        List<String> outcomes = new ArrayList<>();
        try {
            Future<String> first = pool.submit(call);
            Future<String> second = pool.submit(call);
            start.countDown();
            outcomes.add(first.get(10, SECONDS));
            outcomes.add(second.get(10, SECONDS));
        } finally {
            pool.shutdownNow();
        }

        assertThat(outcomes).containsExactlyInAnyOrder(SUCCESS, NOT_FAILED);
        assertThat(TaskFixtures.row(jdbc, id).get("status")).isNotEqualTo("FAILED");
    }

    // ---------- вспомогательные методы ----------

    private long insertWithStatus(String status) {
        switch (status) {
            case "NEW":
                return TaskFixtures.insertNew(jdbc, "new", 1000);
            case "IN_PROGRESS":
                return TaskFixtures.insertInProgress(
                        jdbc, "in-progress", 1000, UUID.randomUUID(), Duration.ofMinutes(5));
            case "COMPLETED":
                // Вставляем как FAILED и переводим в COMPLETED: такую задачу воркеры не захватят.
                long id = TaskFixtures.insertFailed(jdbc, "completed", 1000, "boom");
                jdbc.sql("""
                        UPDATE tasks
                           SET status = 'COMPLETED', progress = 100, last_error = NULL, result = 'done'
                         WHERE id = :id
                        """)
                        .param("id", id)
                        .update();
                return id;
            default:
                throw new IllegalArgumentException("Неизвестный статус: " + status);
        }
    }
}
