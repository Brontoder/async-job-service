package ru.brontoder.asyncjob.repository;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.brontoder.asyncjob.model.Task;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface TaskRepository extends JpaRepository<Task, Long> {

    Optional<Task> findByEventId(UUID eventId);

    // Возвращает 1, если строка вставлена, и 0, если eventId уже есть.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(value = """
            INSERT INTO tasks (event_id, name, duration, content_hash, status, progress, created_at, version)
            VALUES (:eventId, :name, :duration, :contentHash, 'NEW', 0, :createdAt, 0)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") UUID eventId,
                       @Param("name") String name,
                       @Param("duration") long duration,
                       @Param("contentHash") String contentHash,
                       @Param("createdAt") Instant createdAt);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select t from Task t where t.id = :id")
    Optional<Task> findByIdForUpdate(@Param("id") Long id);
}