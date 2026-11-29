package ru.brontoder.asyncjob.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import ru.brontoder.asyncjob.model.TaskLimits;

import java.util.UUID;

public record TaskMessage(

        @NotNull
        UUID eventId,

        @NotBlank
        @Size(max = 255)
        String name,

        @NotNull
        @Positive
        @Max(TaskLimits.MAX_DURATION_MS)
        Long duration
) {

    /**
     * Нормализация выполняется до валидации: канонический конструктор
     * вызывается и при десериализации из Kafka, и в тестах.
     */
    public TaskMessage {
        if (name != null) {
            name = name.trim();
        }
    }
}