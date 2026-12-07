package ru.brontoder.asyncjob.model;

import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "tasks")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Task {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, updatable = false)
    private UUID eventId;

    @Column(name = "name", nullable = false)
    private String name;

    @Column(name = "duration", nullable = false)
    private long duration;

    @Column(name = "content_hash", nullable = false, length = 64, updatable = false)
    private String contentHash;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private TaskStatus status;

    @Column(name = "progress", nullable = false)
    private int progress;

    @Column(name = "result")
    private String result;

    @Column(name = "execution_id")
    private UUID executionId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(name = "attempts", nullable = false)
    private int attempts;

    @Column(name = "lease_until")
    private Instant leaseUntil;

    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    @Column(name = "last_error")
    private String lastError;

    // Конструктор с бизнес-правилом оставляем вручную: новая задача всегда NEW с прогрессом 0.
    public Task(UUID eventId, String name, long duration, String contentHash) {
        this.eventId = eventId;
        this.name = name;
        this.duration = duration;
        this.contentHash = contentHash;
        this.status = TaskStatus.NEW;
        this.progress = 0;
        this.createdAt = Instant.now();
        this.attempts = 0;
        this.leaseUntil = null;
        this.nextRetryAt = null;
        this.lastError = null;
    }

    public void resetForManualRetry() {
        this.status = TaskStatus.NEW;
        this.executionId = null;
        this.startedAt = null;
        this.finishedAt = null;
        this.leaseUntil = null;
        this.nextRetryAt = null;
        this.progress = 0;
        this.result = null;
        this.lastError = null;
        this.attempts = 0;
    }
}