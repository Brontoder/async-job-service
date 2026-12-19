package ru.brontoder.asyncjob.model;

public enum TaskStatus {
    NEW,
    IN_PROGRESS,
    COMPLETED,
    FAILED;

    public boolean canTransitionTo(TaskStatus next) {
        return switch (this) {
            case NEW -> next == TaskStatus.IN_PROGRESS;
            case TaskStatus.IN_PROGRESS -> next == COMPLETED || next == FAILED || next == NEW; // NEW: повтор или отзыв аренды
            case FAILED -> next == NEW;                                             // ручной повтор
            case COMPLETED -> false;
        };
    }
}


