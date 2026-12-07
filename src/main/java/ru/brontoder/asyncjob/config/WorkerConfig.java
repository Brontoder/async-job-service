package ru.brontoder.asyncjob.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
@EnableScheduling
public class WorkerConfig {

    @Bean(destroyMethod = "") // закрытием пула управляет TaskService, второго владельца быть не должно
    public ThreadPoolExecutor taskExecutor(@Value("${worker.pool.size:2}") int poolSize) {
        if (poolSize < 1) {
            throw new IllegalArgumentException("worker.pool.size должен быть положительным");
        }
        return new ThreadPoolExecutor(
                poolSize,
                poolSize,
                0L, TimeUnit.MILLISECONDS,
                new SynchronousQueue<>(),
                new CustomizableThreadFactory("task-worker-"),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }
}
