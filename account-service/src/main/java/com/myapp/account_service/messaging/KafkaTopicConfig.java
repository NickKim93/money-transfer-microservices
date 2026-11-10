package com.myapp.account_service.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Топики, владельцем которых является account-service: он продьюсер TransferResult. Топик
 * transfer.requested.v1 объявляет transfer-service — его владелец.
 */
@Configuration
public class KafkaTopicConfig {

    /** 3 партиции = до 3 параллельных консьюмеров в группе transfer-service; RF 1 — брокер один. */
    private static final int TRANSFER_RESULT_PARTITIONS = 3;

    @Bean
    public NewTopic transferResultTopic() {
        return TopicBuilder.name(KafkaNames.TRANSFER_RESULT_TOPIC)
                .partitions(TRANSFER_RESULT_PARTITIONS)
                .replicas(1)
                .build();
    }
}
