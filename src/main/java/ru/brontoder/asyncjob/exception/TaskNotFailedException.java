package ru.brontoder.asyncjob.exception;

import ru.brontoder.asyncjob.model.TaskStatus;

public class TaskNotFailedException extends RuntimeException {

    public TaskNotFailedException(Long id, TaskStatus status) {
        super("Задача " + id + " не в статусе FAILED, текущий статус: " + status);
    }
}