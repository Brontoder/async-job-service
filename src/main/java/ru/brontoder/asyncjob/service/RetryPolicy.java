package ru.brontoder.asyncjob.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class RetryPolicy {

    private final int maxAttempts;
    private final long baseSeconds;
    private final long maxDelaySeconds;

    public RetryPolicy(
            @Value("${app.worker.max-attempts:3}") int maxAttempts,
            @Value("${app.worker.backoff-base-seconds:2}") long baseSeconds,
            @Value("${app.worker.backoff-max-seconds:300}") long maxDelaySeconds) {
        if (maxAttempts <= 0) throw new IllegalArgumentException("app.worker.max-attempts должен быть > 0");
        if (baseSeconds <= 0) throw new IllegalArgumentException("app.worker.backoff-base-seconds должен быть > 0");
        this.maxAttempts = maxAttempts;
        this.baseSeconds = baseSeconds;
        this.maxDelaySeconds = maxDelaySeconds;
    }

    public boolean isExhausted(int attempts) {
        return attempts >= maxAttempts;
    }

    public long delaySeconds(int attempts) {
        int exponent = Math.min(Math.max(attempts - 1, 0), 30);
        long delay = baseSeconds * (1L << exponent);
        return Math.min(delay, maxDelaySeconds);
    }
}