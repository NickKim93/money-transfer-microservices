package com.myapp.account_service.messaging;

import com.myapp.account_service.messaging.dto.TransferOutcome;
import com.myapp.account_service.messaging.dto.TransferRequestedMessage;
import com.myapp.account_service.messaging.dto.TransferResultMessage;
import com.myapp.account_service.service.AccountService;
import com.myapp.account_service.service.TransferResolution;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Тонкий адаптер: MDC → решение по переводу (AccountService) → публикация результата.
 *
 * <p>Любое исключение (БД, optimistic lock, брокер результата) пробрасывается в контейнер, оффсет
 * не коммитится, запрос придёт снова. Повтор безопасен: решение уже сохранено или не сохранено
 * вовсе. known gap: дефолтный DefaultErrorHandler — 10 попыток без паузы, затем запись
 * пропускается; backoff и DLT — W3 Day 3.
 */
@Component
@Slf4j
@RequiredArgsConstructor
public class TransferRequestedListener {
    private final AccountService accountService;
    private final AccountTransferResultPublisher transferResultPublisher;

    @KafkaListener(
            topics = KafkaNames.TRANSFER_REQUESTED_TOPIC,
            groupId = KafkaNames.ACCOUNT_SERVICE_GROUP)
    public void handleTransferRequested(TransferRequestedMessage message) {
        if (message.transferId() == null) {
            // Битый контракт: без transferId нельзя ни дедуплицировать, ни ответить результатом.
            // known gap: сообщение только логируется и пропускается, DLT — W3 Day 3.
            log.error(
                    "Skipping malformed TransferRequested without transferId eventId={}",
                    message.eventId());
            return;
        }
        try (MDC.MDCCloseable transfer =
                        MDC.putCloseable("transferId", message.transferId().toString());
                MDC.MDCCloseable event =
                        MDC.putCloseable("eventId", String.valueOf(message.eventId()))) {
            TransferResolution resolution =
                    accountService.transfer(
                            message.transferId(),
                            message.fromAccountId(),
                            message.toAccountId(),
                            message.amount());
            if (resolution.replayed()) {
                log.info(
                        "Transfer already decided outcome={}; re-publishing stored outcome",
                        resolution.decision());
            } else {
                log.info(
                        "Transfer decided outcome={} reason={}",
                        resolution.decision(),
                        resolution.failureReason());
            }
            // Синхронно: метод вернётся только после подтверждения брокера, иначе исключение —
            // и оффсет запроса не закоммитится, пока результат не записан.
            transferResultPublisher.publishTransferResult(toResult(message, resolution));
        }
    }

    private static TransferResultMessage toResult(
            TransferRequestedMessage message, TransferResolution resolution) {
        TransferOutcome outcome =
                switch (resolution.decision()) {
                    case COMPLETED -> TransferOutcome.COMPLETED;
                    case FAILED -> TransferOutcome.FAILED;
                };
        return new TransferResultMessage(
                UUID.randomUUID(),
                message.transferId(),
                outcome,
                resolution.failureReason(),
                Instant.now());
    }
}
