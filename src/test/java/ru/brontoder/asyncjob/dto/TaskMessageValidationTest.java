package ru.brontoder.asyncjob.dto;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import ru.brontoder.asyncjob.model.TaskLimits;

import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TaskMessageValidationTest {

    private static Validator validator;

    @BeforeAll
    static void setUp() {
        validator = Validation.buildDefaultValidatorFactory().getValidator();
    }

    private static TaskMessage valid() {
        return new TaskMessage(UUID.randomUUID(), "report", 1000L);
    }

    @Test
    void validMessagePasses() {
        assertThat(validator.validate(valid())).isEmpty();
    }

    @Test
    void nullEventIdFails() {
        TaskMessage msg = new TaskMessage(null, "report", 1000L);
        assertThat(violations(msg)).containsExactly("eventId");
    }

    @Test
    void blankNameFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "   ", 1000L);
        assertThat(violations(msg)).containsExactly("name");
    }

    @Test
    void nullNameFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), null, 1000L);
        assertThat(violations(msg)).containsExactly("name");
    }

    @Test
    void nameLongerThan255Fails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "a".repeat(256), 1000L);
        assertThat(violations(msg)).containsExactly("name");
    }

    @Test
    void name255CharsPasses() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "a".repeat(255), 1000L);
        assertThat(validator.validate(msg)).isEmpty();
    }

    @Test
    void nameIsTrimmed() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "  report  ", 1000L);
        assertThat(msg.name()).isEqualTo("report");
    }

    @Test
    void nullDurationFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "report", null);
        assertThat(violations(msg)).containsExactly("duration");
    }

    @Test
    void zeroDurationFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "report", 0L);
        assertThat(violations(msg)).containsExactly("duration");
    }

    @Test
    void negativeDurationFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "report", -5L);
        assertThat(violations(msg)).containsExactly("duration");
    }

    @Test
    void durationAboveMaxFails() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "report", TaskLimits.MAX_DURATION_MS + 1);
        assertThat(violations(msg)).containsExactly("duration");
    }

    @Test
    void durationEqualToMaxPasses() {
        TaskMessage msg = new TaskMessage(UUID.randomUUID(), "report", TaskLimits.MAX_DURATION_MS);
        assertThat(validator.validate(msg)).isEmpty();
    }

    private static Set<String> violations(TaskMessage msg) {
        return validator.validate(msg).stream()
                .map(ConstraintViolation::getPropertyPath)
                .map(Object::toString)
                .collect(java.util.stream.Collectors.toSet());
    }
}