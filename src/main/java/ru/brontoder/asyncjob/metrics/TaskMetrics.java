package ru.brontoder.asyncjob.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class TaskMetrics {

    private final MeterRegistry registry;
    private final Counter leaseLost;
    private final Counter leasesRecovered;
    private final Counter saveErrors;

    public TaskMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.leaseLost = Counter.builder("task.lease.lost")
                .description("Worker update affected 0 rows because lease was taken away")
                .register(registry);
        this.leasesRecovered = Counter.builder("task.lease.recovered")
                .description("Tasks returned from expired leases")
                .register(registry);
        this.saveErrors = Counter.builder("task.save.errors")
                .description("Errors while saving progress or result")
                .register(registry);
    }

    public void recordLeaseLost() {
        leaseLost.increment();
    }

    public void recordLeasesRecovered(int count) {
        if (count > 0) {
            leasesRecovered.increment(count);
        }
    }

    public void recordSaveError() {
        saveErrors.increment();
    }

    // result только из фиксированного набора: done, transient, permanent
    public void recordExecution(Duration duration, String result) {
        Timer.builder("task.execution.duration")
                .description("Task execution time without DB wait")
                .tag("result", result)
                .register(registry)
                .record(duration);
    }
}
