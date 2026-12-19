package ru.brontoder.asyncjob.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import java.util.concurrent.atomic.AtomicLong;

@Component
@ConditionalOnProperty(name = "app.metrics.sampler-enabled", havingValue = "true", matchIfMissing = true)
public class TaskQueueSampler {

    private static final Logger log = LoggerFactory.getLogger(TaskQueueSampler.class);

    private final JdbcClient jdbc;
    private final AtomicLong ready = new AtomicLong();
    private final AtomicLong oldestReadyAgeSec = new AtomicLong();
    private final AtomicLong inProgress = new AtomicLong();
    private final AtomicLong expiredLeases = new AtomicLong();

    public TaskQueueSampler(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        Gauge.builder("task.queue.ready", ready, AtomicLong::get)
                .description("Tasks in NEW that are ready to run now").register(registry);
        Gauge.builder("task.queue.oldest_ready.age.seconds", oldestReadyAgeSec, AtomicLong::get)
                .description("Age of the oldest ready NEW task").register(registry);
        Gauge.builder("task.in_progress", inProgress, AtomicLong::get)
                .description("Tasks in IN_PROGRESS").register(registry);
        Gauge.builder("task.lease.expired", expiredLeases, AtomicLong::get)
                .description("IN_PROGRESS tasks with expired lease, not yet recovered")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${app.metrics.sample-interval-ms:15000}")
    public void sample() {
        try {
            Snapshot s = jdbc.sql("""
                    SELECT
                      count(*) FILTER (WHERE status = 'NEW'
                            AND (next_retry_at IS NULL OR next_retry_at <= now())) AS ready,
                      GREATEST(0, COALESCE(EXTRACT(EPOCH FROM now() - min(COALESCE(next_retry_at, created_at))
                            FILTER (WHERE status = 'NEW')), 0)::bigint) AS oldest_age,
                      count(*) FILTER (WHERE status = 'IN_PROGRESS') AS in_progress,
                      count(*) FILTER (WHERE status = 'IN_PROGRESS'
                            AND lease_until < now()) AS expired
                    FROM tasks
                    """)
                    .query((rs, rowNum) -> new Snapshot(
                            rs.getLong("ready"),
                            rs.getLong("oldest_age"),
                            rs.getLong("in_progress"),
                            rs.getLong("expired")))
                    .single();

            ready.set(s.ready());
            oldestReadyAgeSec.set(s.oldestAge());
            inProgress.set(s.inProgress());
            expiredLeases.set(s.expired());
        } catch (DataAccessException e) {
            log.warn("Не удалось снять метрики очереди: {}", e.getMostSpecificCause().getMessage());
        }
    }

    private record Snapshot(long ready, long oldestAge, long inProgress, long expired) {}
}