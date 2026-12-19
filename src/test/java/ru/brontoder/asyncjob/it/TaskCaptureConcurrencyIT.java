package ru.brontoder.asyncjob.it;

import org.junit.jupiter.api.Test;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;
import ru.brontoder.asyncjob.support.AbstractIntegrationTest;
import ru.brontoder.asyncjob.support.TaskFixtures;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TaskCaptureConcurrencyIT extends AbstractIntegrationTest {

    @Autowired
    private TaskWorkRepository repository;

    // Сценарий 1: N задач, M потоков. Каждая задача захвачена ровно один раз.
    @Test
    void everyTaskCapturedExactlyOnce() throws Exception {
        int tasks = 50, threads = 8;
        for (int i = 0; i < tasks; i++) {
            TaskFixtures.insertNew(jdbc, "t" + i, 1000);
        }

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier start = new CyclicBarrier(threads);
        ConcurrentLinkedQueue<Long> captured = new ConcurrentLinkedQueue<>();

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            futures.add(pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                while (true) {
                    Optional<TaskRun> run = repository.captureNext(UUID.randomUUID(), 30_000);
                    if (run.isEmpty()) break;
                    captured.add(run.get().id());
                }
                return null;
            }));
        }

        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertThat(captured).hasSize(tasks).doesNotHaveDuplicates();
        Long inProgress = jdbc.sql("SELECT count(*) FROM tasks WHERE status='IN_PROGRESS'")
                .query(Long.class).single();
        assertThat(inProgress).isEqualTo(tasks);
    }

    // Сценарий 2: Одна задача, два потока. Только один получает задачу.
    @Test
    void oneTaskTwoThreadsOnlyOneCaptures() throws Exception {
        TaskFixtures.insertNew(jdbc, "single", 1000);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier start = new CyclicBarrier(2);
        AtomicInteger successes = new AtomicInteger(0);

        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            futures.add(pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                Optional<TaskRun> run = repository.captureNext(UUID.randomUUID(), 30_000);
                if (run.isPresent()) {
                    successes.incrementAndGet();
                }
                return null;
            }));
        }
        for (Future<?> f : futures) f.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        assertThat(successes.get()).isEqualTo(1);
    }

    // Сценарий 3: Задачи с next_retry_at в будущем не захватываются.
    @Test
    void futureRetryNotCaptured() {
        // Вставляем задачу с next_retry_at = завтра
        jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, created_at, version, next_retry_at)
                VALUES (:eventId, 'future', 1000, :hash, 'NEW', 0, now(), 0, now() + interval '1 day')
                """)
                .param("eventId", UUID.randomUUID())
                .param("hash", "a".repeat(64))
                .update();

        Optional<TaskRun> run = repository.captureNext(UUID.randomUUID(), 30_000);
        assertThat(run).isEmpty();
    }

    // Сценарий 3 (продолжение): Задачи с next_retry_at в прошлом захватываются.
    @Test
    void pastRetryIsCaptured() {
        jdbc.sql("""
                INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, created_at, version, next_retry_at)
                VALUES (:eventId, 'past', 1000, :hash, 'NEW', 0, now(), 0, now() - interval '1 hour')
                """)
                .param("eventId", UUID.randomUUID())
                .param("hash", "b".repeat(64))
                .update();

        Optional<TaskRun> run = repository.captureNext(UUID.randomUUID(), 30_000);
        assertThat(run).isPresent();
    }
}