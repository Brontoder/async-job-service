package ru.brontoder.asyncjob.service;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ru.brontoder.asyncjob.exception.TaskNotFailedException;
import ru.brontoder.asyncjob.exception.TaskNotFoundException;
import ru.brontoder.asyncjob.model.Task;
import ru.brontoder.asyncjob.model.TaskStatus;
import ru.brontoder.asyncjob.repository.TaskRepository;

@Service
public class ManualRetryService {

    private final TaskRepository tasks;

    public ManualRetryService(TaskRepository tasks) {
        this.tasks = tasks;
    }

    // Новая транзакция: строка блокируется только на время проверки и сброса
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void retry(Long id) {
        Task task = tasks.findByIdForUpdate(id)
                .orElseThrow(() -> new TaskNotFoundException(id));
        if (task.getStatus() != TaskStatus.FAILED) {
            throw new TaskNotFailedException(id, task.getStatus());
        }
        // Изменения управляемой сущности сохранятся при коммите
        task.resetForManualRetry();
    }
}