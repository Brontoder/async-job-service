package ru.brontoder.asyncjob.exception;

/** Временный сбой: таймаут, недоступность внешнего сервиса. Повтор имеет смысл. */
public class TransientTaskException extends RuntimeException {

    public TransientTaskException(String message, Throwable cause) {
        super(message, cause);
    }
}