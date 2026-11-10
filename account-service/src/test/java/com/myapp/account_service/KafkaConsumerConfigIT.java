package com.myapp.account_service;

import static org.assertj.core.api.Assertions.assertThat;

import com.myapp.account_service.messaging.dto.TransferRequestedMessage;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Контракт десериализации без type headers держится только на конфиге. Тест фиксирует, что конфиг
 * реально доходит до фабрики консьюмера. Сквозной тест через брокер — W3 Day 3.
 */
@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class KafkaConsumerConfigIT {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired ConsumerFactory<?, ?> consumerFactory;

    @Test
    void consumerDeserializesIntoOwnDtoWithoutTypeHeaders() {
        Map<String, Object> config = consumerFactory.getConfigurationProperties();
        assertThat(String.valueOf(config.get(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG)))
                .contains(ErrorHandlingDeserializer.class.getName());
        assertThat(String.valueOf(config.get(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS)))
                .isEqualTo(JsonDeserializer.class.getName());
        assertThat(String.valueOf(config.get(JsonDeserializer.USE_TYPE_INFO_HEADERS)))
                .isEqualTo("false");
        assertThat(String.valueOf(config.get(JsonDeserializer.VALUE_DEFAULT_TYPE)))
                .isEqualTo(TransferRequestedMessage.class.getName());
        assertThat(String.valueOf(config.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)))
                .isEqualTo("earliest");
    }
}
