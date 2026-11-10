package com.myapp.transfer_service.messaging;

import com.myapp.transfer_service.exception.TransferNotFoundException;
import com.myapp.transfer_service.messaging.dto.TransferResultMessage;
import com.myapp.transfer_service.service.TransferService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Результат перевода из transfer.result.v1. Повторы и replay — штатные: гвард в
 * TransferStatusService делает повтор в тот же статус no-op. Остальные исключения (БД, optimistic
 * lock) пробрасываются в контейнер — оффсет не коммитится, будет повтор.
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
            // Битый контракт: повтор не поможет, исключение лишь сожгло бы 10 попыток
            // DefaultErrorHandler. known gap: такие сообщения только логируются, DLT — W3 Day 3.
            log.error("Skipping malformed TransferResult eventId={}", message.eventId());
            return;
        }
        try (MDC.MDCCloseable transfer =
                        MDC.putCloseable("transferId", message.transferId().toString());
                MDC.MDCCloseable event =
                        MDC.putCloseable("eventId", String.valueOf(message.eventId()))) {
            log.info("Processing transfer result outcome={}", message.outcome());
            transferService.updateTransferStatus(
                    message.transferId(), message.outcome(), message.failureReason());
        } catch (TransferNotFoundException ex) {
            // Результат по переводу, которого нет: повтор ничего не изменит.
            log.error("Skipping TransferResult for unknown transfer", ex);
        }
    }
}
