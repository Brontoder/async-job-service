package ru.brontoder.asyncjob.dto;

// Невалидное сообщение: повтор его не исправит, поэтому сразу в tasks.DLT.
public class InvalidTaskMessageException extends RuntimeException {

    public InvalidTaskMessageException(String message) {
        super(message);
    }

    public InvalidTaskMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}