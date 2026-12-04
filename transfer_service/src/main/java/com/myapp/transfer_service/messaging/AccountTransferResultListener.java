package com.myapp.transfer_service.messaging;

import com.myapp.transfer_service.exception.MalformedMessageException;
import com.myapp.transfer_service.messaging.dto.TransferResultMessage;
import com.myapp.transfer_service.service.TransferService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Результат перевода из transfer.result.v1. Повторы и replay — штатные: гвард в
 * TransferStatusService делает повтор в тот же статус no-op.
 *
 * <p>Все исключения пробрасываются в контейнер, что с ними делать — решает
 * KafkaErrorHandlingConfig: временные (БД, optimistic lock) повторяются с паузой; битый контракт
 * (MalformedMessageException) и результат по неизвестному переводу (TransferNotFoundException)
 * сразу уходят в DLT.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AccountTransferResultListener {
    private final TransferService transferService;

    @KafkaListener(
            topics = KafkaNames.TRANSFER_RESULT_TOPIC,
            groupId = KafkaNames.TRANSFER_SERVICE_GROUP)
    public void handleTransferResult(TransferResultMessage message) {
        if (message.transferId() == null || message.outcome() == null) {
            // Битый контракт: без transferId/outcome применять нечего, повтор не поможет.
            // Не-ретраемое исключение → error handler сразу кладёт запись в DLT.
            throw new MalformedMessageException(
                    "TransferResult without transferId or outcome, eventId=" + message.eventId());
        }
        try (MDC.MDCCloseable transfer =
                        MDC.putCloseable("transferId", message.transferId().toString());
                MDC.MDCCloseable event =
                        MDC.putCloseable("eventId", String.valueOf(message.eventId()))) {
            log.info("Processing transfer result outcome={}", message.outcome());
            transferService.updateTransferStatus(
                    message.transferId(), message.outcome(), message.failureReason());
        }
    }
}
