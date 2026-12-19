package ru.brontoder.asyncjob.it;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import ru.brontoder.asyncjob.metrics.TaskMetrics;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;
import ru.brontoder.asyncjob.service.LeaseRecoveryScheduler;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;
import ru.brontoder.asyncjob.support.TaskFixtures;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Восстановление просроченных аренд (вопрос 4 статьи).
class LeaseRecoveryIT extends AbstractIntegrationTest {

    private static final int MAX_ATTEMPTS = 3;
    // Большая задержка повтора: возвращённую в NEW задачу никто не захватит до конца теста.
    private static final long BACKOFF_SECONDS = 60;

    @Autowired
    private TaskWorkRepository repository;

    @Autowired
    private TaskMetrics metrics;

    private LeaseRecoveryScheduler scheduler;

    @BeforeEach
    void setUpScheduler() {
        // Шедулер создаётся вручную: тест не зависит от app.worker.recovery-enabled
        // и от значений max-attempts / backoff в тестовом профиле.
        scheduler = newScheduler();
    }

    private LeaseRecoveryScheduler newScheduler() {
        return new LeaseRecoveryScheduler(repository, metrics, MAX_ATTEMPTS, BACKOFF_SECONDS);
    }

    // ---------- 1. Просроченная аренда, попытки ещё есть ----------

    @Test
    void expiredLeaseWithAttemptsLeftReturnsToNew() {
        long id = TaskFixtures.insertInProgress(
                jdbc, "expired", 1000, UUID.randomUUID(), Duration.ofSeconds(-5));

        scheduler.recover();

        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("status")).isEqualTo("NEW");
        assertThat(row.get("execution_id")).isNull();
        assertThat(row.get("lease_until")).isNull();
        assertThat(row.get("last_error")).isEqualTo("lease expired");
        assertThat(row.get("finished_at")).isNull();
        assertThat(nextRetryIsInFuture(id)).isTrue();
    }

    // ---------- 2. Просроченная аренда, попытки исчерпаны ----------

    @Test
    void expiredLeaseWithExhaustedAttemptsBecomesFailed() {
        long id = TaskFixtures.insertInProgress(
                jdbc, "exhausted", 1000, UUID.randomUUID(), Duration.ofSeconds(-5));
        setAttempts(id, MAX_ATTEMPTS);

        scheduler.recover();

        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("status")).isEqualTo("FAILED");
        assertThat(row.get("last_error")).isEqualTo("lease expired");
        assertThat(row.get("execution_id")).isNull();
        assertThat(row.get("lease_until")).isNull();
        assertThat(row.get("next_retry_at")).isNull();
        assertThat(row.get("finished_at")).isNotNull();
    }

    // ---------- 3. Действующая аренда не затронута ----------

    @Test
    void activeLeaseIsNotTouched() {
        UUID executionId = UUID.randomUUID();
        long id = TaskFixtures.insertInProgress(
                jdbc, "active", 1000, executionId, Duration.ofMinutes(5));

        scheduler.recover();

        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("status")).isEqualTo("IN_PROGRESS");
        assertThat(row.get("execution_id")).isEqualTo(executionId);
        assertThat(row.get("lease_until")).isNotNull();
        assertThat(row.get("last_error")).isNull();
    }

    // ---------- 4. Восстановление «другим инстансом» ----------
    // Тест проверяет независимость от процесса, а не настоящий второй JVM:
    // новый экземпляр шедулера в другом потоке ничего не знает о захвате
    // и принимает решение только по данным в БД.

    @Test
    void recoveryDoesNotDependOnLocalState() throws Exception {
        long id = TaskFixtures.insertInProgress(
                jdbc, "other-instance", 1000, UUID.randomUUID(), Duration.ofSeconds(-5));

        LeaseRecoveryScheduler otherInstance = newScheduler();
        Thread thread = new Thread(otherInstance::recover, "other-instance");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("status")).isEqualTo("NEW");
        assertThat(row.get("execution_id")).isNull();
    }

    // ---------- 5. Падение воркера во время работы ----------
    // Воркер захватил задачу и «умер»: аренду никто не продлевает.
    // После её истечения задача возвращается в NEW.

    @Test
    void crashedWorkerTaskReturnsToNewAfterLeaseExpires() {
        long id = TaskFixtures.insertInProgress(
                jdbc, "crashed", 1000, UUID.randomUUID(), Duration.ofMillis(1500));

        await().atMost(10, SECONDS).pollInterval(200, MILLISECONDS).untilAsserted(() -> {
            scheduler.recover();
            assertThat(TaskFixtures.row(jdbc, id).get("status")).isEqualTo("NEW");
        });

        Map<String, Object> row = TaskFixtures.row(jdbc, id);
        assertThat(row.get("execution_id")).isNull();
        assertThat(attemptsOf(id)).isEqualTo(1);
    }

    // ---------- 6. Падение после внешнего эффекта, до записи результата ----------
    // Граница гарантии: внешний эффект выполняется повторно (at-least-once).
    // Это ожидаемое поведение, а не ошибка.

    @Test
    void crashAfterExternalEffectLeadsToSecondExecution() {
        AtomicInteger externalEffects = new AtomicInteger();

        // Первая попытка: эффект выполнен, результат записать не успели.
        UUID firstExecution = UUID.randomUUID();
        long id = TaskFixtures.insertInProgress(
                jdbc, "effect", 1000, firstExecution, Duration.ofSeconds(-5));
        externalEffects.incrementAndGet();

        scheduler.recover();

        // Старая попытка «ожила» и пытается записать результат: запись отклонена.
        boolean staleSaved = repository.finish(id, firstExecution, TaskStatus.COMPLETED, "stale result");
        assertThat(staleSaved).isFalse();
        Map<String, Object> afterRecovery = TaskFixtures.row(jdbc, id);
        assertThat(afterRecovery.get("status")).isEqualTo("NEW");
        assertThat(afterRecovery.get("result")).isNull();

        // Время повтора наступило: задача захватывается заново.
        // Если в тестовом профиле работают фоновые воркеры, они могут перехватить задачу раньше теста.
        jdbc.sql("UPDATE tasks SET next_retry_at = now() - interval '1 second' WHERE id = :id")
                .param("id", id)
                .update();
        UUID secondExecution = UUID.randomUUID();
        Optional<TaskRun> second = repository.captureNext(secondExecution, 60_000);

        assertThat(second).isPresent();
        assertThat(second.get().id()).isEqualTo(id);
        assertThat(second.get().attempts()).isEqualTo(2);

        // Вторая попытка: эффект выполняется ещё раз, результат записывается.
        externalEffects.incrementAndGet();
        boolean saved = repository.finish(id, secondExecution, TaskStatus.COMPLETED, "result");

        assertThat(saved).isTrue();
        assertThat(externalEffects.get()).isEqualTo(2);
        Map<String, Object> finished = TaskFixtures.row(jdbc, id);
        assertThat(finished.get("status")).isEqualTo("COMPLETED");
        assertThat(finished.get("result")).isEqualTo("result");
    }

    // ---------- вспомогательные методы ----------

    private void setAttempts(long id, int attempts) {
        jdbc.sql("UPDATE tasks SET attempts = :attempts WHERE id = :id")
                .param("attempts", attempts)
                .param("id", id)
                .update();
    }

    private int attemptsOf(long id) {
        return jdbc.sql("SELECT attempts FROM tasks WHERE id = :id")
                .param("id", id)
                .query(Integer.class)
                .single();
    }

    // Сравнение делает сама БД, чтобы не зависеть от типа времени в драйвере.
    private boolean nextRetryIsInFuture(long id) {
        return jdbc.sql("SELECT next_retry_at > now() FROM tasks WHERE id = :id")
                .param("id", id)
                .query(Boolean.class)
                .single();
    }
}
