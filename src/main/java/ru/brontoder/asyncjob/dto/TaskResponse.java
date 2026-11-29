package ru.brontoder.asyncjob.dto;

import ru.brontoder.asyncjob.model.Task;
import ru.brontoder.asyncjob.model.TaskStatus;

import java.time.Instant;

public record TaskResponse(
        Long id,
        TaskStatus status,
        int progress,
        String result,
        Instant createdAt,
        Instant startedAt,
        Instant finishedAt
) {

    public static TaskResponse from(Task task) {
        return new TaskResponse(
                task.getId(),
                task.getStatus(),
                task.getProgress(),
                task.getResult(),
                task.getCreatedAt(),
                task.getStartedAt(),
                task.getFinishedAt()
        );
    }
}