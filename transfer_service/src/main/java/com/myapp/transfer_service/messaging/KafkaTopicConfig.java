package com.myapp.transfer_service.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Топики, владельцем которых является transfer-service: transfer.requested.v1 (владелец события =
 * продьюсер) и transfer.result.v1.DLT (в него пишет его error handler). Брокер запускается с
 * auto.create.topics.enable=false, поэтому топики создаёт KafkaAdmin при старте.
 */
@Configuration
public class KafkaTopicConfig {

    /** 3 партиции = до 3 параллельных консьюмеров в группе; RF 1 — брокер один. */
    private static final int TRANSFER_REQUESTED_PARTITIONS = 3;

    /**
     * Столько же, сколько у transfer.result.v1: recoverer кладёт запись в DLT в партицию с тем же
     * номером, что у исходной. Партиций меньше → публикация в DLT падает.
     */
    private static final int TRANSFER_RESULT_DLT_PARTITIONS = 3;

    @Bean
    public NewTopic transferRequestedTopic() {
        return TopicBuilder.name(KafkaNames.TRANSFER_REQUESTED_TOPIC)
                .partitions(TRANSFER_REQUESTED_PARTITIONS)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transferResultDeadLetterTopic() {
        return TopicBuilder.name(KafkaNames.TRANSFER_RESULT_DLT)
                .partitions(TRANSFER_RESULT_DLT_PARTITIONS)
                .replicas(1)
                .build();
    }
}
