package ru.brontoder.asyncjob.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.brontoder.asyncjob.model.Task;

import java.util.Optional;
import java.util.UUID;

public interface TaskRepository extends JpaRepository<Task, Long> {

    Optional<Task> findByEventId(UUID eventId);
}