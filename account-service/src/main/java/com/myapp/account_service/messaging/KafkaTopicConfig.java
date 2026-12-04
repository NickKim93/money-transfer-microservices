package com.myapp.account_service.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Топики, владельцем которых является account-service: transfer.result.v1 (он продьюсер
 * TransferResult) и transfer.requested.v1.DLT (в него пишет его error handler). Сам
 * transfer.requested.v1 объявляет transfer-service — его владелец.
 */
@Configuration
public class KafkaTopicConfig {

    /** 3 партиции = до 3 параллельных консьюмеров в группе transfer-service; RF 1 — брокер один. */
    private static final int TRANSFER_RESULT_PARTITIONS = 3;

    /**
     * Столько же, сколько у transfer.requested.v1: recoverer кладёт запись в DLT в партицию с тем
     * же номером, что у исходной. Партиций меньше → публикация в DLT падает.
     */
    private static final int TRANSFER_REQUESTED_DLT_PARTITIONS = 3;

    @Bean
    public NewTopic transferResultTopic() {
        return TopicBuilder.name(KafkaNames.TRANSFER_RESULT_TOPIC)
                .partitions(TRANSFER_RESULT_PARTITIONS)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transferRequestedDeadLetterTopic() {
        return TopicBuilder.name(KafkaNames.TRANSFER_REQUESTED_DLT)
                .partitions(TRANSFER_REQUESTED_DLT_PARTITIONS)
                .replicas(1)
                .build();
    }
}
