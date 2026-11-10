package com.myapp.transfer_service.messaging;

import com.myapp.transfer_service.exception.TransferRequestNotPublishedException;
import com.myapp.transfer_service.messaging.dto.TransferRequestedMessage;
import com.myapp.transfer_service.model.Transfer;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Публикация TransferRequested из HTTP-потока. Асинхронная: ответ клиенту не ждёт подтверждения
 * брокера, исход отправки обрабатывается в whenComplete.
 *
 * <p>Два пути отказа: синхронный (нет метаданных за max.block.ms — запись не ушла, бросаем
 * TransferRequestNotPublishedException) и асинхронный (брокер не подтвердил за delivery.timeout.ms
 * — запись могла дойти, поэтому статус не трогаем, только лог).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransferRequestedPublisher {

    private final KafkaTemplate<String, TransferRequestedMessage> kafkaTemplate;

    public void publishTransferRequested(Transfer transfer) {
        TransferRequestedMessage message =
                new TransferRequestedMessage(
                        UUID.randomUUID(),
                        transfer.getId(),
                        transfer.getFromAccountId(),
                        transfer.getToAccountId(),
                        transfer.getAmount(),
                        Instant.now());

        // Ключ = fromAccountId: все списания с одного счёта попадают в одну партицию и
        // обрабатываются по порядку (обоснование — README, «Kafka design»).
        String key = message.fromAccountId().toString();

        // known gap: dual write, see outbox — Transfer=PENDING уже закоммичен, а асинхронная
        // отправка может не дойти до брокера (перевод зависнет в PENDING). Закрывается outbox'ом.
        try {
            kafkaTemplate
                    .send(KafkaNames.TRANSFER_REQUESTED_TOPIC, key, message)
                    .whenComplete(
                            (result, ex) -> {
                                if (ex != null) {
                                    log.error(
                                            "TransferRequested not confirmed by broker,"
                                                    + " transfer stays PENDING transferId={}",
                                            message.transferId(),
                                            ex);
                                } else {
                                    var metadata = result.getRecordMetadata();
                                    log.debug(
                                            "TransferRequested sent transferId={} partition={}"
                                                    + " offset={}",
                                            message.transferId(),
                                            metadata.partition(),
                                            metadata.offset());
                                }
                            });
        } catch (KafkaException | org.apache.kafka.common.KafkaException ex) {
            // Spring оборачивает немедленный отказ продьюсера в свой KafkaException; ошибки
            // сериализации kafka-clients бросает напрямую. В обоих случаях запись не отправлена.
            throw new TransferRequestNotPublishedException(message.transferId(), ex);
        }
    }
}
