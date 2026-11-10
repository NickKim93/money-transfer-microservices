package com.myapp.account_service.messaging;

import com.myapp.account_service.exception.ResultPublicationException;
import com.myapp.account_service.messaging.dto.TransferResultMessage;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Публикация TransferResult из Kafka-листенера — синхронная: метод возвращается только после
 * подтверждения брокера (acks=all). Иначе листенер завершится раньше подтверждения, контейнер
 * закоммитит оффсет запроса, и потерянный результат больше никто не переотправит.
 *
 * <p>Таймауты срабатывают в таком порядке: max.block.ms (нет метаданных — send() бросает сразу),
 * delivery.timeout.ms (брокер не подтвердил — future завершается ошибкой), и только потом
 * app.kafka.publish-timeout — страховка на случай, если продьюсер завис дольше своих таймаутов.
 */
@Component
public class AccountTransferResultPublisher {

    private final KafkaTemplate<String, TransferResultMessage> kafkaTemplate;
    private final Duration publishTimeout;

    public AccountTransferResultPublisher(
            KafkaTemplate<String, TransferResultMessage> kafkaTemplate,
            @Value("${app.kafka.publish-timeout}") Duration publishTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.publishTimeout = publishTimeout;
    }

    public void publishTransferResult(TransferResultMessage message) {
        // Ключ = transferId: все результаты одного перевода (первый и переизданные при повторах)
        // идут в одну партицию и обрабатываются transfer-service по порядку.
        String key = message.transferId().toString();
        try {
            kafkaTemplate
                    .send(KafkaNames.TRANSFER_RESULT_TOPIC, key, message)
                    .get(publishTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new ResultPublicationException(message.transferId(), ex);
        } catch (ExecutionException ex) {
            throw new ResultPublicationException(message.transferId(), ex.getCause());
        } catch (TimeoutException ex) {
            throw new ResultPublicationException(message.transferId(), ex);
        }
    }
}
