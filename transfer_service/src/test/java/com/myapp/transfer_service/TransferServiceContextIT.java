package com.myapp.transfer_service;

import static org.assertj.core.api.Assertions.assertThat;

import com.myapp.transfer_service.messaging.KafkaNames;
import com.myapp.transfer_service.messaging.dto.TransferResultMessage;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Контекст приложения поднимается целиком, а настройки продьюсера из application.yaml реально
 * доходят до фабрики. Брокер не нужен: продьюсер подключается лениво, KafkaAdmin не создаёт топики.
 */
@SpringBootTest(
        properties = {
            "clients.account-service.base-url=http://localhost",
            "spring.kafka.admin.auto-create=false",
            "spring.kafka.listener.auto-startup=false"
        })
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class TransferServiceContextIT {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired KafkaTemplate<?, ?> kafkaTemplate;
    @Autowired ConsumerFactory<?, ?> consumerFactory;
    @Autowired NewTopic transferRequestedTopic;

    @Test
    void producerSettingsReachTheProducerFactory() {
        Map<String, Object> config =
                kafkaTemplate.getProducerFactory().getConfigurationProperties();
        assertThat(String.valueOf(config.get(ProducerConfig.ACKS_CONFIG))).isEqualTo("all");
        assertThat(String.valueOf(config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)))
                .isEqualTo("true");
        assertThat(String.valueOf(config.get("spring.json.add.type.headers"))).isEqualTo("false");
        assertThat(String.valueOf(config.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)))
                .isEqualTo("5000");
        assertThat(String.valueOf(config.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)))
                .isEqualTo("10000");
    }

    @Test
    void resultConsumerDeserializesIntoOwnDtoWithoutTypeHeaders() {
        Map<String, Object> config = consumerFactory.getConfigurationProperties();
        assertThat(String.valueOf(config.get(JsonDeserializer.USE_TYPE_INFO_HEADERS)))
                .isEqualTo("false");
        assertThat(String.valueOf(config.get(JsonDeserializer.VALUE_DEFAULT_TYPE)))
                .isEqualTo(TransferResultMessage.class.getName());
        assertThat(String.valueOf(config.get(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS)))
                .isEqualTo(JsonDeserializer.class.getName());
    }

    @Test
    void requestedTopicIsDeclaredByItsOwner() {
        assertThat(transferRequestedTopic.name()).isEqualTo(KafkaNames.TRANSFER_REQUESTED_TOPIC);
        assertThat(transferRequestedTopic.numPartitions()).isEqualTo(3);
    }
}
