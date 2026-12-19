package ru.brontoder.asyncjob.it;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import ru.brontoder.asyncjob.exception.PermanentTaskException;
import ru.brontoder.asyncjob.exception.TransientTaskException;
import ru.brontoder.asyncjob.service.TaskFaultInjector;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Сквозной тест: реальные воркеры, Kafka-вход, PostgreSQL.
 * Имена задач содержат уникальный префикс запуска, поэтому тесты не мешают друг другу.
 * Префиксы fail-transient- и fail-permanent- обрабатываются тестовым хуком TaskFaultInjector.
 */
@SpringBootTest
@ActiveProfiles("e2e")
@Testcontainers
class EndToEndIT {

    private static final String TOPIC = "tasks";
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres =
            new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

    @Container
    @ServiceConnection
    static final KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbc;

    /** Тестовая реализация хука: временная ошибка только на первой попытке, постоянная всегда. */
    @TestConfiguration
    static class E2eFaultConfig {

        @Bean
        @Primary
        TaskFaultInjector e2eFaultInjector() {
            return task -> {
                String name = task.name();
                if (name.startsWith("fail-transient-") && task.attempts() == 1) {
                    throw new TransientTaskException("симуляция временного сбоя", null);
                }
                if (name.startsWith("fail-permanent-")) {
                    throw new PermanentTaskException("симуляция постоянного сбоя", null);
                }
            };
        }
    }

    @Test
    void twentyTasksCompleteWithoutRetriesOrDuplicates() throws Exception {
        String run = newRun();
        String like = "ok-" + run + "-%";

        for (int i = 1; i <= 20; i++) {
            send(UUID.randomUUID().toString(), "ok-" + run + "-" + i, 200);
        }

        Awaitility.await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(count("select count(*) from tasks where name like ? and status = 'COMPLETED'", like))
                        .isEqualTo(20));

        assertThat(count("select count(*) from tasks where name like ?", like)).isEqualTo(20);
        assertThat(count("select count(*) from tasks where name like ? and attempts <> 1", like)).isZero();
        assertThat(count("select count(*) from tasks where name like ? and progress <> 100", like)).isZero();
        assertThat(count("select count(*) from tasks where name like ? and status = 'IN_PROGRESS'", like)).isZero();
        assertThat(count(
                "select count(*) from (select event_id from tasks where name like ? "
                        + "group by event_id having count(*) > 1) d", like)).isZero();
    }

    @Test
    void transientFailureIsRetriedAndCompletes() throws Exception {
        String name = "fail-transient-" + newRun() + "-1";
        send(UUID.randomUUID().toString(), name, 200);

        awaitStatus(name, "COMPLETED");

        Map<String, Object> row = jdbc.queryForMap(
                "select attempts, progress from tasks where name = ?", name);
        assertThat(((Number) row.get("attempts")).intValue()).isEqualTo(2);
        assertThat(((Number) row.get("progress")).intValue()).isEqualTo(100);
    }

    @Test
    void permanentFailureBecomesFailedWithoutRetry() throws Exception {
        String name = "fail-permanent-" + newRun() + "-1";
        send(UUID.randomUUID().toString(), name, 200);

        awaitStatus(name, "FAILED");

        Map<String, Object> row = jdbc.queryForMap(
                "select attempts, last_error, finished_at from tasks where name = ?", name);
        assertThat(((Number) row.get("attempts")).intValue()).isEqualTo(1);
        assertThat((String) row.get("last_error")).contains("симуляция постоянного сбоя");
        assertThat(row.get("finished_at")).isNotNull();
    }

    private void send(String eventId, String name, long durationMs) throws Exception {
        String json = "{\"eventId\":\"%s\",\"name\":\"%s\",\"duration\":%d}"
                .formatted(eventId, name, durationMs);
        kafkaTemplate.send(TOPIC, eventId, json).get(10, TimeUnit.SECONDS);
    }

    private void awaitStatus(String name, String expected) {
        Awaitility.await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(jdbc.queryForList("select status from tasks where name = ?", String.class, name))
                        .containsExactly(expected));
    }

    private Long count(String sql, Object... args) {
        return jdbc.queryForObject(sql, Long.class, args);
    }

    private static String newRun() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}