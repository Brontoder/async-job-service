package ru.brontoder.asyncjob.unit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.BeanUtils;
import org.springframework.test.util.ReflectionTestUtils;
import ru.brontoder.asyncjob.model.Task;
import ru.brontoder.asyncjob.model.TaskStatus;

import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static ru.brontoder.asyncjob.model.TaskStatus.*;

class TaskTransitionsTest {

    static Stream<Arguments> transitions() {
        return Stream.of(
                arguments(NEW, NEW, false),
                arguments(NEW, IN_PROGRESS, true),
                arguments(NEW, COMPLETED, false),
                arguments(NEW, FAILED, false),
                arguments(IN_PROGRESS, NEW, true),
                arguments(IN_PROGRESS, IN_PROGRESS, false),
                arguments(IN_PROGRESS, COMPLETED, true),
                arguments(IN_PROGRESS, FAILED, true),
                arguments(COMPLETED, NEW, false),
                arguments(COMPLETED, IN_PROGRESS, false),
                arguments(COMPLETED, COMPLETED, false),
                arguments(COMPLETED, FAILED, false),
                arguments(FAILED, NEW, true),
                arguments(FAILED, IN_PROGRESS, false),
                arguments(FAILED, COMPLETED, false),
                arguments(FAILED, FAILED, false));
    }

    @ParameterizedTest(name = "{0} -> {1}: {2}")
    @MethodSource("transitions")
    void transitionTable(TaskStatus from, TaskStatus to, boolean allowed) {
        assertThat(from.canTransitionTo(to)).isEqualTo(allowed);
    }

    @Test
    void tableCoversAllPairs() {
        int n = TaskStatus.values().length;
        assertThat(transitions().count()).isEqualTo((long) n * n);
    }

    @Test
    void resetForManualRetryClearsExecutionState() {
        Task task = BeanUtils.instantiateClass(Task.class);     // работает и с protected-конструктором
        // Поля задаём через рефлексию, чтобы не зависеть от наличия сеттеров. СВЕРИТЬ имена полей
        ReflectionTestUtils.setField(task, "status", FAILED);
        ReflectionTestUtils.setField(task, "attempts", 3);
        ReflectionTestUtils.setField(task, "executionId", UUID.randomUUID());
        ReflectionTestUtils.setField(task, "startedAt", Instant.now());   // СВЕРИТЬ тип времени
        ReflectionTestUtils.setField(task, "finishedAt", Instant.now());
        ReflectionTestUtils.setField(task, "leaseUntil", Instant.now());
        ReflectionTestUtils.setField(task, "nextRetryAt", Instant.now());
        ReflectionTestUtils.setField(task, "progress", 40);
        ReflectionTestUtils.setField(task, "result", "partial");
        ReflectionTestUtils.setField(task, "lastError", "boom");

        task.resetForManualRetry();

        assertThat(task.getStatus()).isEqualTo(NEW);
        assertThat(task.getAttempts()).isZero();
        assertThat(task.getProgress()).isZero();
        assertThat(task.getExecutionId()).isNull();
        assertThat(task.getStartedAt()).isNull();
        assertThat(task.getFinishedAt()).isNull();
        assertThat(task.getLeaseUntil()).isNull();
        assertThat(task.getNextRetryAt()).isNull();
        assertThat(task.getResult()).isNull();
        assertThat(task.getLastError()).isNull();
    }
}