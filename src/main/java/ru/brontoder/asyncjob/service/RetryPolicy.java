package ru.brontoder.asyncjob.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.brontoder.asyncjob.exception.TransientTaskException;

/**
 * Правила автоматического повтора задачи.
 * attempts везде означает число уже выполненных попыток (после первого запуска равно 1).
 */
@Component
public class RetryPolicy {

    private static final int MAX_SHIFT = 62;

    private final int maxAttempts;
    private final long baseSeconds;
    private final long maxDelaySeconds;

    public RetryPolicy(
            @Value("${app.worker.max-attempts:3}") int maxAttempts,
            @Value("${app.worker.backoff-base-seconds:2}") long baseSeconds,
            @Value("${app.worker.backoff-max-seconds:300}") long maxDelaySeconds) {
        if (maxAttempts <= 0) {
            throw new IllegalArgumentException("app.worker.max-attempts должен быть > 0");
        }
        if (baseSeconds <= 0) {
            throw new IllegalArgumentException("app.worker.backoff-base-seconds должен быть > 0");
        }
        if (maxDelaySeconds < baseSeconds) {
            throw new IllegalArgumentException(
                    "app.worker.backoff-max-seconds должен быть >= app.worker.backoff-base-seconds");
        }
        this.maxAttempts = maxAttempts;
        this.baseSeconds = baseSeconds;
        this.maxDelaySeconds = maxDelaySeconds;
    }

    /** Лимит попыток исчерпан: следующего автоматического запуска не будет. */
    public boolean isExhausted(int attempts) {
        return attempts >= maxAttempts;
    }

    /** Повторяем только временные ошибки и только пока лимит не исчерпан. */
    public boolean shouldRetry(Throwable error, int attempts) {
        return error instanceof TransientTaskException && !isExhausted(attempts);
    }

    /**
     * Задержка перед следующей попыткой: baseSeconds * 2^(attempts - 1),
     * но не больше maxDelaySeconds. После первой попытки задержка равна baseSeconds.
     */
    public long delaySeconds(int attempts) {
        int shift = Math.min(Math.max(attempts - 1, 0), MAX_SHIFT);
        // Сравниваем до умножения, чтобы long не переполнился
        if (baseSeconds > (maxDelaySeconds >> shift)) {
            return maxDelaySeconds;
        }
        return baseSeconds << shift;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }
}