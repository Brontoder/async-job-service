package ru.brontoder.asyncjob.service;

import ru.brontoder.asyncjob.model.TaskRun;

public interface TaskFaultInjector {
    void beforeWork(TaskRun task);
}