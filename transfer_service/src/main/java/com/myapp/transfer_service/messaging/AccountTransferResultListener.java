package com.myapp.transfer_service.messaging;

import com.myapp.transfer_service.exception.TransferNotFoundException;
import com.myapp.transfer_service.messaging.dto.TransferResultMessage;
import com.myapp.transfer_service.service.TransferService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountTransferResultListener {
    private final TransferService transferService;

    @RabbitListener(queues = RabbitNames.TRANSFER_RESULT_QUEUE)
    public void handleTransferResult(TransferResultMessage message) {
        if (message.transferId() == null || message.outcome() == null) {
            // Битый контракт: повтор не поможет, а исключение вернуло бы сообщение в очередь
            // по кругу. known gap: такие сообщения только логируются, DLT — W3 Day 3.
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
