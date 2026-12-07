package ru.brontoder.asyncjob.exception;

/** Постоянный сбой: неверные данные, бизнес-ошибка. Повтор не поможет. */
public class PermanentTaskException extends RuntimeException {

    public PermanentTaskException(String message, Throwable cause) {
        super(message, cause);
    }
}