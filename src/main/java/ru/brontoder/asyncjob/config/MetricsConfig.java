package ru.brontoder.asyncjob.config;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
public class MetricsConfig {

    @Bean
    public MeterBinder workerPoolMetrics(ThreadPoolExecutor taskExecutor) { // <-- имя совпадает с бином
        return registry -> {
            Gauge.builder("task.worker.active", taskExecutor, ThreadPoolExecutor::getActiveCount)
                    .description("Workers currently executing a task")
                    .register(registry);
            Gauge.builder("task.worker.capacity", taskExecutor, ThreadPoolExecutor::getMaximumPoolSize)
                    .description("Configured worker capacity")
                    .register(registry);
        };
    }
}