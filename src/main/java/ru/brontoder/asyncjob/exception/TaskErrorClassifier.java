package ru.brontoder.asyncjob.exception;

import org.springframework.dao.TransientDataAccessException;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeoutException;

public final class TaskErrorClassifier {

    private TaskErrorClassifier() {}

    public static RuntimeException classify(Throwable e) {
        if (e instanceof TransientTaskException || e instanceof PermanentTaskException) {
            return (RuntimeException) e;
        }
        if (e instanceof SocketTimeoutException
                || e instanceof TimeoutException
                || e instanceof ConnectException
                || e instanceof TransientDataAccessException) {
            return new TransientTaskException("Временный сбой: " + e.getMessage(), e);
        }
        return new PermanentTaskException("Постоянный сбой: " + e.getMessage(), e);
    }
}