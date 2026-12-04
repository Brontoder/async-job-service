package ru.brontoder.asyncjob.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.brontoder.asyncjob.dto.TaskResponseDTO;
import ru.brontoder.asyncjob.exception.TaskNotFoundException;
import ru.brontoder.asyncjob.model.Task;
import ru.brontoder.asyncjob.repository.TaskRepository;

@Service
@RequiredArgsConstructor
public class TaskQueryService {

    private final TaskRepository taskRepository;

    @Transactional(readOnly = true)
    public TaskResponseDTO findById(Long id) {
        Task task = taskRepository.findById(id)
                .orElseThrow(() -> new TaskNotFoundException(id));
        return toDto(task);
    }

    private TaskResponseDTO toDto(Task task) {
        return new TaskResponseDTO(
                task.getId(),
                task.getEventId(),
                task.getName(),
                task.getDuration(),
                task.getStatus(),
                task.getProgress(),
                task.getResult(),
                task.getCreatedAt(),
                task.getStartedAt(),
                task.getFinishedAt()
        );
    }
}