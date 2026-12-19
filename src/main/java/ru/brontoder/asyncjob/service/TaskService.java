package ru.brontoder.asyncjob.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import ru.brontoder.asyncjob.exception.PermanentTaskException;
import ru.brontoder.asyncjob.exception.TaskErrorClassifier;
import ru.brontoder.asyncjob.exception.TransientTaskException;
import ru.brontoder.asyncjob.metrics.TaskMetrics;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

// НЕ ЗАПУСКАЛСЯ: написан по присланному коду, компиляция и тесты не проверялись.
@Service
@ConditionalOnProperty(name = "app.worker.enabled", havingValue = "true", matchIfMissing = true)
public class TaskService {

    private static final Logger log = LoggerFactory.getLogger(TaskService.class);
    private static final int PROGRESS_STEPS = 10;

    // Значения тега result в метрике task.execution.duration. Других не использовать.
    private static final String RESULT_DONE = "done";
    private static final String RESULT_TRANSIENT = "transient";
    private static final String RESULT_PERMANENT = "permanent";

    private final TaskWorkRepository repository;
    private final ThreadPoolExecutor executor;
    private final RetryPolicy retryPolicy;
    private final TaskMetrics metrics;
    private final TaskFaultInjector faultInjector;
    private final Semaphore freeWorkers;
    private final long leaseMs;
    private final long idlePollMs;
    private final ScheduledExecutorService heartbeat;
    private volatile boolean running = true;
    private Thread dispatcher;

    public TaskService(TaskWorkRepository repository,
                       ThreadPoolExecutor taskExecutor,
                       RetryPolicy retryPolicy,
                       TaskMetrics metrics,
                       TaskFaultInjector faultInjector,
                       @Value("${app.worker.pool-size:2}") int poolSize,
                       @Value("${app.worker.lease-ms:30000}") long leaseMs,
                       @Value("${app.worker.idle-poll-ms:500}") long idlePollMs) {
        this.repository = repository;
        this.executor = taskExecutor;
        this.retryPolicy = retryPolicy;
        this.metrics = metrics;
        this.faultInjector = faultInjector;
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
                    // Задача не начала выполняться: возвращаем в NEW без расхода попытки
                    log.error("Пул отклонил задачу {}", task.id(), e);
                    repository.releaseUnstarted(task.id(), task.executionId(), "rejected by pool");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.error("Ошибка захвата задачи, повтор через {} мс", idlePollMs, e);
                sleepQuietly(idlePollMs);
            } finally {
                if (!handedOff) {
                    freeWorkers.release();
                }
            }
        }
    }

    void runTask(TaskRun task) {
        Attempt attempt = new Attempt(task, Thread.currentThread());
        try {
            startHeartbeat(attempt);
            execute(attempt);
        } finally {
            stopHeartbeat(attempt);
            // Сбрасываем прерывание, которое могла поставить потеря аренды, чтобы оно не утекло в следующую задачу
            Thread.interrupted();
            freeWorkers.release();
        }
    }

    private void startHeartbeat(Attempt attempt) {
        long periodMs = Math.max(1, leaseMs / 3);
        // Под монитором, чтобы первый тик не выполнился раньше, чем beat будет записан
        synchronized (attempt) {
            attempt.beat = heartbeat.scheduleAtFixedRate(
                    () -> renewLease(attempt), periodMs, periodMs, TimeUnit.MILLISECONDS);
        }
    }

    private void stopHeartbeat(Attempt attempt) {
        // Ждёт, если сейчас идёт renewLease: после возврата продления больше не будет
        synchronized (attempt) {
            attempt.finished = true;
            if (attempt.beat != null) {
                attempt.beat.cancel(false);
            }
        }
    }

    private void renewLease(Attempt attempt) {
        TaskRun task = attempt.task;
        // Монитор держится на время запроса к БД. Рабочий поток его не ждёт: читает volatile-поля.
        synchronized (attempt) {
            if (attempt.finished || attempt.lost) {
                return;
            }
            try {
                if (repository.extendLease(task.id(), task.executionId(), leaseMs)) {
                    return;
                }
            } catch (RuntimeException e) {
                log.warn("Не удалось продлить аренду задачи {}", task.id(), e);
                return;
            }
            // Аренду забрали: больше не продлеваем, останавливаем рабочий поток и считаем потерю один раз
            attempt.lost = true;
            attempt.beat.cancel(false);
            metrics.recordLeaseLost();
            log.warn("Аренда задачи {} отозвана, попытка {} останавливается", task.id(), task.executionId());
            attempt.worker.interrupt();
        }
    }

    private void execute(Attempt attempt) {
        TaskRun task = attempt.task;
        long startNanos = System.nanoTime();
        String result = RESULT_DONE;
        try {
            faultInjector.beforeWork(task);
            if (runSteps(attempt)) {
                complete(attempt);
            } else {
                // Аренда потеряна или владение утрачено: результат старой попытки не пишем
                result = RESULT_TRANSIENT;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            result = RESULT_TRANSIENT;
            if (!attempt.isLost()) {
                // Остановка сервиса: задача остаётся IN_PROGRESS до истечения аренды, затем вернётся через recoverExpiredLeases
                log.warn("Задача {} прервана при остановке сервиса, вернётся после истечения аренды", task.id());
            }
        } catch (RuntimeException e) {
            RuntimeException classified = TaskErrorClassifier.classify(e);
            result = classified instanceof TransientTaskException ? RESULT_TRANSIENT : RESULT_PERMANENT;
            if (attempt.isLost()) {
                // Прерывание из-за потери аренды могло вызвать ошибку БД: задачей уже владеет другой поток
                log.debug("Ошибка задачи {} после потери аренды игнорируется", task.id(), classified);
            } else {
                handleFailure(attempt, classified);
            }
        } finally {
            metrics.recordExecution(Duration.ofNanos(System.nanoTime() - startNanos), result);
        }
    }

    /** Возвращает true, если все шаги прошли и владение задачей сохранилось. */
    private boolean runSteps(Attempt attempt) throws InterruptedException {
        TaskRun task = attempt.task;

        long stepMs = Math.max(1, task.duration() / PROGRESS_STEPS);
        for (int step = 1; step <= PROGRESS_STEPS; step++) {
            Thread.sleep(stepMs);
            if (attempt.isLost()) {
                return false;
            }
            int progress = step * 100 / PROGRESS_STEPS;
            if (!repository.updateProgress(task.id(), task.executionId(), progress)) {
                metrics.recordSaveError();
                log.warn("Задача {} больше не принадлежит попытке {}, прерываю", task.id(), task.executionId());
                return false;
            }
        }
        return !attempt.isLost();
    }

    /**
     * Запись результата отделена от выполнения: ошибка здесь не переводит задачу в FAILED,
     * потому что работа уже сделана. Если запись не прошла, задача вернётся по истечении аренды.
     */
    private void complete(Attempt attempt) {
        TaskRun task = attempt.task;
        try {
            boolean done = repository.finish(task.id(), task.executionId(), TaskStatus.COMPLETED,
                    "completed in " + task.duration() + " ms");
            if (done) {
                log.info("Задача {} завершена, попытка {}", task.id(), task.attempts());
            } else {
                metrics.recordSaveError();
                log.warn("Результат задачи {} не записан: аренда уже отозвана", task.id());
            }
        } catch (RuntimeException e) {
            metrics.recordSaveError();
            log.error("Не удалось записать результат задачи {}, попытка {}; "
                    + "задача вернётся после истечения аренды", task.id(), task.attempts(), e);
        }
    }

    private void handleFailure(Attempt attempt, RuntimeException classified) {
        TaskRun task = attempt.task;
        String message = classified.getClass().getSimpleName() + ": " + classified.getMessage();
        boolean fail = classified instanceof PermanentTaskException
                || retryPolicy.isExhausted(task.attempts());
        long delay = fail ? 0 : retryPolicy.delaySeconds(task.attempts());

        try {
            boolean applied = repository.releaseWithError(
                    task.id(), task.executionId(), fail, delay, message);
            if (!applied) {
                metrics.recordSaveError();
                log.warn("Ошибка задачи {} не записана: аренда уже отозвана", task.id());
            } else if (fail) {
                log.warn("Задача {} переведена в FAILED после попытки {}: {}",
                        task.id(), task.attempts(), message, classified);
            } else {
                log.warn("Задача {} вернётся в NEW через {} с, попытка {}: {}",
                        task.id(), delay, task.attempts(), message);
            }
        } catch (RuntimeException e) {
            metrics.recordSaveError();
            log.error("Не удалось записать ошибку задачи {}", task.id(), e);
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
        if (dispatcher != null) {
            dispatcher.interrupt();
        }
        executor.shutdown();
        if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
            executor.shutdownNow();
        }
        heartbeat.shutdownNow();
        log.info("Пул воркеров остановлен");
    }

    /** Состояние одной попытки выполнения. Запись полей продления идёт под монитором, чтение флагов из рабочего потока без блокировки. */
    private static final class Attempt {
        private final TaskRun task;
        private final Thread worker;
        private ScheduledFuture<?> beat;
        private volatile boolean lost;
        private volatile boolean finished;

        Attempt(TaskRun task, Thread worker) {
            this.task = task;
            this.worker = worker;
        }

        boolean isLost() {
            return lost;
        }
    }
}