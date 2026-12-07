package ru.brontoder.asyncjob.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.brontoder.asyncjob.repository.TaskWorkRepository;

@Component
public class LeaseRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(LeaseRecoveryScheduler.class);

    private final TaskWorkRepository repository;
    private final int maxAttempts;
    private final long backoffBaseSeconds;

    public LeaseRecoveryScheduler(TaskWorkRepository repository,
                                  @Value("${app.worker.max-attempts:3}") int maxAttempts,
                                  @Value("${app.worker.backoff-base-seconds:2}") long backoffBaseSeconds) {
        this.repository = repository;
        this.maxAttempts = maxAttempts;
        this.backoffBaseSeconds = backoffBaseSeconds;
    }

    @Scheduled(fixedDelayString = "${app.worker.recovery-interval-ms:10000}")
    public void recover() {
        int recovered = repository.recoverExpiredLeases(backoffBaseSeconds, maxAttempts);
        if (recovered > 0) {
            log.info("Отозвано просроченных аренд: {}", recovered);
        }
    }
}