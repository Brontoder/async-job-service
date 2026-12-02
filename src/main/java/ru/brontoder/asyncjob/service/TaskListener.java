package ru.brontoder.asyncjob.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.brontoder.asyncjob.dto.InvalidTaskMessageException;
import ru.brontoder.asyncjob.dto.TaskEventDto;
import ru.brontoder.asyncjob.dto.TaskEventParser;

import java.util.UUID;

@Component
public class TaskListener {

    private final TaskEventParser parser;
    private final TaskRegistrationService registrationService;

    public TaskListener(TaskEventParser parser, TaskRegistrationService registrationService) {
        this.parser = parser;
        this.registrationService = registrationService;
    }

    @KafkaListener(topics = "tasks", groupId = "async-job-service")
    public void onMessage(ConsumerRecord<String, String> record) {
        TaskEventDto dto = parser.parse(record.value());
        checkKeyMatches(record.key(), dto.eventId());
        registrationService.register(dto);
    }

    // Ключ Kafka должен совпадать с eventId в теле, иначе сообщение неконсистентно.
    private void checkKeyMatches(String key, UUID eventId) {
        if (key == null) {
            throw new InvalidTaskMessageException("отсутствует ключ Kafka");
        }
        try {
            if (!UUID.fromString(key).equals(eventId)) {
                throw new InvalidTaskMessageException("ключ Kafka не совпадает с eventId");
            }
        } catch (IllegalArgumentException e) {
            throw new InvalidTaskMessageException("ключ Kafka не является UUID", e);
        }
    }
}