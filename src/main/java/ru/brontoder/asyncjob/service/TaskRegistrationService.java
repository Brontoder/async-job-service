package ru.brontoder.asyncjob.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.brontoder.asyncjob.dto.InvalidTaskMessageException;
import ru.brontoder.asyncjob.dto.TaskEventDto;
import ru.brontoder.asyncjob.model.Task;
import ru.brontoder.asyncjob.repository.TaskRepository;

import java.time.Instant;

@Slf4j
@Service
public class TaskRegistrationService {

    private final TaskRepository taskRepository;

    public TaskRegistrationService(TaskRepository taskRepository) {
        this.taskRepository = taskRepository;
    }

    @Transactional
    public void register(TaskEventDto dto) {
        String hash = dto.contentHash();

        int inserted = taskRepository.insertIfAbsent(
                dto.eventId(), dto.name(), dto.duration(), hash, Instant.now());
        if (inserted == 1) {
            log.info("Задача зарегистрирована: eventId={}", dto.eventId());
            return;
        }

        Task existing = taskRepository.findByEventId(dto.eventId())
                .orElseThrow(() -> new IllegalStateException(
                        "eventId " + dto.eventId() + " не вставлен и не найден"));

        if (existing.getContentHash().equals(hash)) {
            log.info("Повтор сообщения, дубль не создан: eventId={}", dto.eventId());
            return;
        }

        throw new InvalidTaskMessageException(
                "eventId " + dto.eventId() + " уже зарегистрирован с другим содержимым");
    }
}