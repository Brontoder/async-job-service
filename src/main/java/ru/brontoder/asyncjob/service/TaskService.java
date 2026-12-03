package ru.brontoder.asyncjob.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Service
public class TaskService {

    private static final Logger log = LoggerFactory.getLogger(TaskService.class);
    private static final int PROGRESS_STEPS = 10;

    private final TaskWorkRepository repository;
    private final ThreadPoolExecutor executor;
    private final Semaphore freeWorkers;
    private final long idlePollMs;
    private volatile boolean running = true;
    private Thread dispatcher;

    public TaskService(TaskWorkRepository repository,
                       ThreadPoolExecutor taskExecutor,
                       @Value("${worker.pool.size:4}") int poolSize,
                       @Value("${worker.poll-interval-ms:500}") long idlePollMs) {
        this.repository = repository;
        this.executor = taskExecutor;
        this.freeWorkers = new Semaphore(poolSize);
        this.idlePollMs = idlePollMs;
    }

    @PostConstruct
    void start() {
        dispatcher = Thread.ofPlatform().name("task-dispatcher").start(this::dispatchLoop);
        log.info("Диспетчер запущен, воркеров: {}", executor.getMaximumPoolSize());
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
                Optional<TaskRun> next = repository.captureNext(UUID.randomUUID());
                if (next.isEmpty()) {
                    Thread.sleep(idlePollMs);
                    continue;
                }
                TaskRun task = next.get();
                try {
                    executor.execute(() -> runTask(task));
                    handedOff = true;
                } catch (RejectedExecutionException e) {
                    // Не должно случаться при семафоре, но задача не должна остаться IN_PROGRESS
                    log.error("Пул отклонил задачу {}", task.id(), e);
                    repository.finish(task.id(), task.executionId(), TaskStatus.FAILED, "rejected by pool");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                if (!handedOff) {
                    freeWorkers.release();
                }
            }
        }
    }

    private void runTask(TaskRun task) {
        try {
            execute(task);
        } finally {
            freeWorkers.release();
        }
    }

    private void execute(TaskRun task) {
        try {
            long stepMs = Math.max(1, task.duration() / PROGRESS_STEPS);
            for (int step = 1; step <= PROGRESS_STEPS; step++) {
                Thread.sleep(stepMs); // имитация работы, позже здесь будет реальная логика
                int progress = step * 100 / PROGRESS_STEPS;
                if (!repository.updateProgress(task.id(), task.executionId(), progress)) {
                    log.warn("Задача {} больше не принадлежит попытке {}, прерываю", task.id(), task.executionId());
                    return;
                }
            }
            repository.finish(task.id(), task.executionId(), TaskStatus.COMPLETED,
                    "completed in " + task.duration() + " ms");
            log.info("Задача {} завершена", task.id());
        } catch (InterruptedException e) {
            // При остановке сервиса задача остаётся IN_PROGRESS. Восстановление таких задач - этап 7.
            Thread.currentThread().interrupt();
            log.warn("Задача {} прервана при остановке сервиса", task.id());
        } catch (RuntimeException e) {
            log.error("Ошибка выполнения задачи {}", task.id(), e);
            repository.finish(task.id(), task.executionId(), TaskStatus.FAILED,
                    e.getClass().getSimpleName() + ": " + e.getMessage());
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
        log.info("Пул воркеров остановлен");
    }
}