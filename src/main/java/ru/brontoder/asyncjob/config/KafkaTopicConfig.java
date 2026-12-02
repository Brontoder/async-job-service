package ru.brontoder.asyncjob.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic tasksTopic() {
        return new NewTopic("tasks", 3, (short) 1);
    }

    @Bean
    NewTopic tasksDltTopic() {
        return new NewTopic("tasks.DLT", 3, (short) 1);
    }
}