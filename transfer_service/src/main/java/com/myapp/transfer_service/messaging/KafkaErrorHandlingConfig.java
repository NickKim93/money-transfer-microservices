package com.myapp.transfer_service.messaging;

import com.myapp.transfer_service.exception.MalformedMessageException;
import com.myapp.transfer_service.exception.TransferNotFoundException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Что делать, когда листенер не смог обработать запись.
 *
 * <ul>
 *   <li>временные ошибки (БД, optimistic lock) — повтор с растущей паузой;
 *   <li>битый контракт (DeserializationException, MalformedMessageException) и результат по
 *       неизвестному переводу (TransferNotFoundException) — сразу в DLT;
 *   <li>повторы кончились — тоже в DLT. Оффсет коммитится только после записи в DLT.
 * </ul>
 *
 * Spring Boot сам подключает бин CommonErrorHandler к фабрике контейнеров @KafkaListener.
 */
@Slf4j
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<Object, Object> kafkaTemplate,
            @Value("${app.kafka.retry.max-retries}") int maxRetries,
            @Value("${app.kafka.retry.initial-interval}") Duration initialInterval,
            @Value("${app.kafka.retry.max-interval}") Duration maxInterval) {

        var recoverer =
                new DeadLetterPublishingRecoverer(
                        deadLetterTemplates(kafkaTemplate),
                        (record, ex) ->
                                new TopicPartition(
                                        KafkaNames.TRANSFER_RESULT_DLT, record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval.toMillis());
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(maxInterval.toMillis());

        var handler = new DefaultErrorHandler(recoverer, backOff);
        // DeserializationException уже в списке не-ретраемых по умолчанию; добавляем свои.
        handler.addNotRetryableExceptions(
                MalformedMessageException.class, TransferNotFoundException.class);
        handler.setRetryListeners(new LoggingRetryListener());
        return handler;
    }

    /**
     * failedDelivery вызывается на КАЖДУЮ неудачную доставку, включая первую попытку не-ретраемой
     * ошибки, — поэтому это «доставка не удалась», а не «повторяем». Повтор — attempt ≥ 2. Причина
     * — самая глубокая: верхнее исключение — обёртка ListenerExecutionFailedException ("Listener
     * failed").
     */
    private static final class LoggingRetryListener implements RetryListener {
        @Override
        public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int attempt) {
            log.warn(
                    "Delivery failed {} attempt={} cause={}",
                    coordinates(record),
                    attempt,
                    NestedExceptionUtils.getMostSpecificCause(ex).toString());
        }

        @Override
        public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
            log.error(
                    "Parked in DLT {} cause={}",
                    coordinates(record),
                    NestedExceptionUtils.getMostSpecificCause(ex).toString());
        }

        @Override
        public void recoveryFailed(
                ConsumerRecord<?, ?> record, Exception original, Exception failure) {
            // DLT недоступен: оффсет не коммитится, запись будет доставлена снова.
            log.error(
                    "DLT publish failed {}, record will be redelivered",
                    coordinates(record),
                    failure);
        }

        private static String coordinates(ConsumerRecord<?, ?> record) {
            return record.topic() + "-" + record.partition() + "@" + record.offset();
        }
    }

    /**
     * Запись, которую не удалось десериализовать, recoverer публикует сырыми байтами из заголовка —
     * JsonSerializer превратил бы их в base64-строку. Поэтому для byte[] отдельный шаблон с
     * ByteArraySerializer; остальное — объект, его пишет обычный шаблон (JSON). Порядок важен:
     * выбирается первый подходящий класс.
     */
    private static Map<Class<?>, KafkaOperations<?, ?>> deadLetterTemplates(
            KafkaTemplate<Object, Object> jsonTemplate) {
        var bytesTemplate =
                new KafkaTemplate<>(
                        jsonTemplate
                                .getProducerFactory()
                                .copyWithConfigurationOverride(
                                        Map.of(
                                                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                                                ByteArraySerializer.class)));
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);
        return templates;
    }
}
