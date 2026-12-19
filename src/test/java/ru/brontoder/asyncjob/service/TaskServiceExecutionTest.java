package ru.brontoder.asyncjob.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import ru.brontoder.asyncjob.exception.PermanentTaskException;
import ru.brontoder.asyncjob.exception.TransientTaskException;
import ru.brontoder.asyncjob.metrics.TaskMetrics;
import ru.brontoder.asyncjob.model.TaskRun;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskServiceExecutionTest {

    private static final int MAX_ATTEMPTS = 3;

    private TaskWorkRepository repository;
    private SimpleMeterRegistry registry;
    private TaskService service;

    @BeforeEach
    void setUp() {
        repository = mock(TaskWorkRepository.class);
        registry = new SimpleMeterRegistry();

        when(repository.extendLease(anyLong(), any(), anyLong())).thenReturn(true);
        when(repository.updateProgress(anyLong(), any(), anyInt())).thenReturn(true);
        when(repository.finish(anyLong(), any(), any(), any())).thenReturn(true);

        // Инжектор сбоев: поведение выбирается по имени задачи
        TaskFaultInjector injector = task -> {
            if (task.name().startsWith("fail-transient")) {
                throw new TransientTaskException("injected transient", null);
            }
            if (task.name().startsWith("fail-permanent")) {
                throw new PermanentTaskException("injected permanent", null);
            }
        };

        // repository, taskExecutor, retryPolicy, metrics, faultInjector, poolSize, leaseMs, idlePollMs
        service = new TaskService(
                repository,
                mock(ThreadPoolExecutor.class),
                new RetryPolicy(MAX_ATTEMPTS, 1, 60),
                new TaskMetrics(registry),
                injector,
                1,
                300,
                100
        );
    }

    @AfterEach
    void clearInterruptFlag() {
        Thread.interrupted();
    }

    // TaskRun(long id, UUID executionId, String name, long duration, int attempts)
    private static TaskRun run(String name, long durationMs, int attempts) {
        return new TaskRun(1L, UUID.randomUUID(), name, durationMs, attempts);
    }

    private double counter(String name) {
        return registry.get(name).counter().count();
    }

    @Test
    void successCompletesTask() {
        TaskRun run = run("ok", 50, 1);

        service.runTask(run);

        verify(repository).finish(eq(run.id()), eq(run.executionId()), eq(TaskStatus.COMPLETED), any());
        verify(repository, never()).releaseWithError(anyLong(), any(), anyBoolean(), anyLong(), any());
    }

    @Test
    void transientErrorBelowLimitSchedulesRetry() {
        TaskRun run = run("fail-transient-x", 50, 1);

        service.runTask(run);

        verify(repository).releaseWithError(eq(run.id()), eq(run.executionId()),
                eq(false), anyLong(), any());
        verify(repository, never()).finish(anyLong(), any(), any(), any());
    }

    @Test
    void transientErrorOnLastAttemptIsExhausted() {
        TaskRun run = run("fail-transient-x", 50, MAX_ATTEMPTS);

        service.runTask(run);

        verify(repository).releaseWithError(eq(run.id()), eq(run.executionId()),
                eq(true), anyLong(), any());
        verify(repository, never()).finish(anyLong(), any(), any(), any());
    }

    @Test
    void permanentErrorFailsImmediately() {
        TaskRun run = run("fail-permanent-x", 50, 1);

        service.runTask(run);

        verify(repository).releaseWithError(eq(run.id()), eq(run.executionId()),
                eq(true), anyLong(), any());
        verify(repository, never()).finish(anyLong(), any(), any(), any());
    }

    @Test
    void saveErrorIsNotTreatedAsExecutionError() {
        when(repository.finish(anyLong(), any(), any(), any()))
                .thenThrow(new DataAccessResourceFailureException("db down"));

        assertThatCode(() -> service.runTask(run("ok", 50, 1))).doesNotThrowAnyException();

        assertThat(counter("task.save.errors")).isEqualTo(1.0);
        verify(repository, never()).releaseWithError(anyLong(), any(), anyBoolean(), anyLong(), any());
    }

    @Test
    void lostLeaseStopsWorkWithoutSavingResult() {
        when(repository.extendLease(anyLong(), any(), anyLong())).thenReturn(false);

        assertTimeout(Duration.ofSeconds(3), () -> service.runTask(run("long", 10_000, 1)));

        assertThat(counter("task.lease.lost")).isEqualTo(1.0);
        verify(repository, never()).finish(anyLong(), any(), any(), any());
        verify(repository, never()).releaseWithError(anyLong(), any(), anyBoolean(), anyLong(), any());
    }

    @Test
    void interruptDoesNotLeakIntoNextTask() {
        Thread.currentThread().interrupt();

        service.runTask(run("long", 10_000, 1));

        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        verify(repository, never()).finish(anyLong(), any(), any(), any());
        verify(repository, never()).releaseWithError(anyLong(), any(), anyBoolean(), anyLong(), any());
    }
}