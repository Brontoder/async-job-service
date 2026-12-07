package ru.brontoder.asyncjob.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.brontoder.asyncjob.exception.PermanentTaskException;
import ru.brontoder.asyncjob.exception.TaskErrorClassifier;
import ru.brontoder.asyncjob.exception.TransientTaskException;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class TaskService {

    private static final Logger log = LoggerFactory.getLogger(TaskService.class);
    private static final int PROGRESS_STEPS = 10;

    private final TaskWorkRepository repository;
    private final ThreadPoolExecutor executor;
    private final RetryPolicy retryPolicy;
    private final Semaphore freeWorkers;
    private final long leaseMs;
    private final long idlePollMs;
    private final ScheduledExecutorService heartbeat;
    private volatile boolean running = true;
    private Thread dispatcher;

    public TaskService(TaskWorkRepository repository,
                       ThreadPoolExecutor taskExecutor,
                       RetryPolicy retryPolicy,
                       @Value("${app.worker.pool-size:2}") int poolSize,
                       @Value("${app.worker.lease-ms:30000}") long leaseMs,
                       @Value("${app.worker.idle-poll-ms:500}") long idlePollMs) {
        this.repository = repository;
        this.executor = taskExecutor;
        this.retryPolicy = retryPolicy;
        this.freeWorkers = new Semaphore(poolSize);
        this.leaseMs = leaseMs;
        this.idlePollMs = idlePollMs;
        this.heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    @PostConstruct
    void start() {
        dispatcher = Thread.ofPlatform().name("task-dispatcher").start(this::dispatchLoop);
        log.info("Диспетчер запущен, воркеров: {}, аренда: {} мс", executor.getMaximumPoolSize(), leaseMs);
    }

    private void dispatchLoop() {
        while (running) {
            try {
                freeWorkers.acquire(); // сначала свободный воркер, потом захват
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            boolean handedOff = false;
            try {
                Optional<TaskRun> next = repository.captureNext(UUID.randomUUID(), leaseMs);
                if (next.isEmpty()) {
                    Thread.sleep(idlePollMs);
                    continue;
                }
                TaskRun task = next.get();
                try {
                    executor.execute(() -> runTask(task));
                    handedOff = true;
                } catch (RejectedExecutionException e) {
                    // При семафоре не должно случаться, но задача не должна остаться IN_PROGRESS
                    log.error("Пул отклонил задачу {}", task.id(), e);
                    repository.releaseWithError(task.id(), task.executionId(), true, 0, "rejected by pool");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                // Например, БД недоступна при захвате. Диспетчер не должен умирать
                log.error("Ошибка захвата задачи, повтор через {} мс", idlePollMs, e);
                sleepQuietly(idlePollMs);
            } finally {
                if (!handedOff) {
                    freeWorkers.release();
                }
            }
        }
    }

    private void runTask(TaskRun task) {
        AtomicBoolean lost = new AtomicBoolean(false);
        ScheduledFuture<?> beat = startHeartbeat(task, lost);
        try {
            execute(task, lost);
        } finally {
            beat.cancel(false);
            freeWorkers.release();
        }
    }

    // Сердцебиение: продлевает аренду каждые lease / 3.
    // 0 затронутых строк означает, что аренду отозвали, и выполнение нужно прервать.
    private ScheduledFuture<?> startHeartbeat(TaskRun task, AtomicBoolean lost) {
        long periodMs = Math.max(1, leaseMs / 3);
        return heartbeat.scheduleAtFixedRate(() -> {
            try {
                if (!repository.extendLease(task.id(), task.executionId(), leaseMs)) {
                    lost.set(true);
                    log.warn("Аренда задачи {} отозвана, попытка {} останавливается", task.id(), task.executionId());
                }
            } catch (RuntimeException e) {
                // Временный сбой БД: аренда может истечь, тогда шедулер вернёт задачу
                log.warn("Не удалось продлить аренду задачи {}", task.id(), e);
            }
        }, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    private void execute(TaskRun task, AtomicBoolean lost) {
        try {
            simulateFailureIfRequested(task.name()); // ВРЕМЕННО, удалить после проверки этапа 9

            long stepMs = Math.max(1, task.duration() / PROGRESS_STEPS);
            for (int step = 1; step <= PROGRESS_STEPS; step++) {
                Thread.sleep(stepMs); // имитация работы, позже здесь будет реальная логика
                if (lost.get()) {
                    return; // результат старой попытки не записываем
                }
                int progress = step * 100 / PROGRESS_STEPS;
                if (!repository.updateProgress(task.id(), task.executionId(), progress)) {
                    log.warn("Задача {} больше не принадлежит попытке {}, прерываю", task.id(), task.executionId());
                    return;
                }
            }
            if (lost.get()) {
                return;
            }
            boolean done = repository.finish(task.id(), task.executionId(), TaskStatus.COMPLETED,
                    "completed in " + task.duration() + " ms");
            if (done) {
                log.info("Задача {} завершена, попытка {}", task.id(), task.attempts());
            } else {
                log.warn("Результат задачи {} не записан: аренда уже отозвана", task.id());
            }
        } catch (InterruptedException e) {
            // При остановке задача остаётся IN_PROGRESS. Её вернёт шедулер после истечения аренды.
            Thread.currentThread().interrupt();
            log.warn("Задача {} прервана при остановке сервиса", task.id());
        } catch (RuntimeException e) {
            handleFailure(task, e);
        }
    }

    private void handleFailure(TaskRun task, RuntimeException error) {
        RuntimeException classified = TaskErrorClassifier.classify(error);
        String message = classified.getClass().getSimpleName() + ": " + classified.getMessage();
        boolean fail = classified instanceof PermanentTaskException
                || retryPolicy.isExhausted(task.attempts());
        long delay = fail ? 0 : retryPolicy.delaySeconds(task.attempts());

        try {
            boolean applied = repository.releaseWithError(
                    task.id(), task.executionId(), fail, delay, message);
            if (!applied) {
                log.warn("Ошибка задачи {} не записана: аренда уже отозвана", task.id());
            } else if (fail) {
                log.warn("Задача {} переведена в FAILED после попытки {}: {}",
                        task.id(), task.attempts(), message, classified);
            } else {
                log.warn("Задача {} вернётся в NEW через {} с, попытка {}: {}",
                        task.id(), delay, task.attempts(), message);
            }
        } catch (RuntimeException e) {
            // Запись ошибки не прошла. Аренда истечёт, и шедулер вернёт задачу.
            log.error("Не удалось записать ошибку задачи {}", task.id(), e);
        }
    }

    // ВРЕМЕННО для сценариев проверки. Удалить после этапа 9.
    private void simulateFailureIfRequested(String name) {
        if (name.startsWith("fail-transient-")) {
            throw new TransientTaskException("симуляция временного сбоя", null);
        }
        if (name.startsWith("fail-permanent-")) {
            throw new PermanentTaskException("симуляция постоянного сбоя", null);
        }
    }

    private void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        running = false;
        dispatcher.interrupt();
        executor.shutdown();
        if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
            executor.shutdownNow();
        }
        heartbeat.shutdownNow();
        log.info("Пул воркеров остановлен");
    }
}