package ru.brontoder.asyncjob.it;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;

import ru.brontoder.asyncjob.support.AbstractIntegrationTest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

class KafkaRegistrationIT extends AbstractIntegrationTest {

    private static final String TOPIC = "tasks";
    private static final String DLT = "tasks.DLT";

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;


    // Управляет сбоем DLT в тесте 6. Сбрасывается в @AfterEach, чтобы не сломать другие тесты.
    private final AtomicBoolean dltDown = new AtomicBoolean(false);

    private DefaultKafkaProducerFactory<String, String> producerFactory;
    private KafkaTemplate<String, String> producer;

    @BeforeEach
    void setUp() {
        // Каждый тест видит только свои строки в tasks.
        // Если на tasks есть внешние ключи, заменить на DELETE FROM tasks.
        jdbc.sql("TRUNCATE tasks").update();

        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerFactory = new DefaultKafkaProducerFactory<>(
                props, new StringSerializer(), new StringSerializer());
        producer = new KafkaTemplate<>(producerFactory);
    }

    @AfterEach
    void tearDown() {
        dltDown.set(false);
        producerFactory.destroy();
    }

    // ---------- 1. Обычная регистрация ----------

    @Test
    void validMessageCreatesNewTask() throws Exception {
        UUID eventId = UUID.randomUUID();

        send(eventId.toString(), json(eventId, "report", 1000));

        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(countByEventId(eventId)).isEqualTo(1));
        assertThat(statusOf(eventId)).isEqualTo("NEW");
        assertThat(nameOf(eventId)).isEqualTo("report");
    }

    // ---------- 2. Дубль в той же партиции ----------
    // Маркер идёт в ту же партицию после дубля, поэтому к его обработке дубль уже обработан.
    // Этот тест не проверяет повторную доставку после сбоя при фиксации смещения.

    @Test
    void duplicateMessageDoesNotCreateSecondTask() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID markerId = UUID.randomUUID();
        String message = json(eventId, "report", 1000);

        int partition = send(eventId.toString(), message);
        send(eventId.toString(), message);
        sendTo(partition, markerId.toString(), json(markerId, "marker", 1000));

        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(countByEventId(markerId)).isEqualTo(1));
        assertThat(countByEventId(eventId)).isEqualTo(1);
        assertThat(countAll()).isEqualTo(2);
    }

    // ---------- 3. Тот же eventId, другое содержимое ----------

    @Test
    void sameEventIdWithDifferentContentGoesToDlt() throws Exception {
        UUID eventId = UUID.randomUUID();
        String key = eventId.toString();
        String changedName = "changed-" + UUID.randomUUID();

        send(key, json(eventId, "original", 1000));
        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(countByEventId(eventId)).isEqualTo(1));

        send(key, json(eventId, changedName, 1000));

        Optional<ConsumerRecord<String, byte[]>> dead = findInDlt(changedName, Duration.ofSeconds(20));
        assertThat(dead).isPresent();

        String value = new String(dead.get().value(), StandardCharsets.UTF_8);
        assertThat(value).startsWith("{").contains(eventId.toString()).contains(changedName);
        assertThat(header(dead.get(), KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(TOPIC);

        assertThat(countByEventId(eventId)).isEqualTo(1);
        assertThat(nameOf(eventId)).isEqualTo("original");
    }

    // ---------- 4. Битый JSON ----------

    @Test
    void brokenJsonGoesToDltAndConsumerKeepsWorking() throws Exception {
        String broken = "{not json " + UUID.randomUUID();
        UUID nextId = UUID.randomUUID();

        int partition = send(UUID.randomUUID().toString(), broken);

        Optional<ConsumerRecord<String, byte[]>> dead = findInDlt(broken, Duration.ofSeconds(15));
        assertThat(dead).isPresent();
        assertThat(dead.get().value()).isEqualTo(broken.getBytes(StandardCharsets.UTF_8));
        assertThat(header(dead.get(), KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(TOPIC);
        assertThat(header(dead.get(), KafkaHeaders.DLT_EXCEPTION_FQCN)).isNotBlank();

        // Потребитель жив: следующее сообщение из того же раздела регистрируется.
        sendTo(partition, nextId.toString(), json(nextId, "after-broken", 1000));
        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(countByEventId(nextId)).isEqualTo(1));
        assertThat(countAll()).isEqualTo(1);
    }

    // ---------- 5. Недоступная DLT ----------

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void whenDltIsUnavailableMessageIsRedeliveredNotLost() throws Exception {
        dltDown.set(true);
        AtomicInteger failedPublications = new AtomicInteger();

        doAnswer(invocation -> {
            ProducerRecord<?, ?> record = invocation.getArgument(0);
            if (DLT.equals(record.topic()) && dltDown.get()) {
                failedPublications.incrementAndGet();
                throw new KafkaException("DLT недоступна (тест)");
            }
            return invocation.callRealMethod();
        }).when((KafkaTemplate) kafkaTemplateSpy).send(any(ProducerRecord.class));

        String broken = "{not json " + UUID.randomUUID();
        send(UUID.randomUUID().toString(), broken);

        // Две и более неудачные публикации: сообщение повторно доставлено, смещение не зафиксировано.
        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(failedPublications.get()).isGreaterThanOrEqualTo(2));
        assertThat(findInDlt(broken, Duration.ofSeconds(3))).isEmpty();

        // DLT восстановлена: сообщение доходит, ничего не потеряно.
        dltDown.set(false);
        assertThat(findInDlt(broken, Duration.ofSeconds(20))).isPresent();
    }

    // ---------- вспомогательные методы ----------

    /** Отправляет сообщение и возвращает номер партиции, в которую оно попало. */
    private int send(String key, String value) throws Exception {
        return producer.send(TOPIC, key, value)
                .get(10, SECONDS)
                .getRecordMetadata()
                .partition();
    }

    /** Отправляет сообщение в заданную партицию независимо от ключа. */
    private void sendTo(int partition, String key, String value) throws Exception {
        producer.send(TOPIC, partition, key, value).get(10, SECONDS);
    }

    private static String json(UUID eventId, String name, long duration) {
        return """
                {"eventId":"%s","name":"%s","duration":%d}""".formatted(eventId, name, duration);
    }

    /** Отдельный потребитель с уникальной группой читает DLT с начала и ищет запись по метке. */
    private Optional<ConsumerRecord<String, byte[]>> findInDlt(String marker, Duration timeout) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                props, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(DLT));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value() != null
                            && new String(record.value(), StandardCharsets.UTF_8).contains(marker)) {
                        return Optional.of(record);
                    }
                }
            }
        }
        return Optional.empty();
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private int countByEventId(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM tasks WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(Integer.class)
                .single();
    }

    private int countAll() {
        return jdbc.sql("SELECT count(*) FROM tasks").query(Integer.class).single();
    }

    private String statusOf(UUID eventId) {
        return jdbc.sql("SELECT status FROM tasks WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(String.class)
                .single();
    }

    private String nameOf(UUID eventId) {
        return jdbc.sql("SELECT name FROM tasks WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(String.class)
                .single();
    }
}