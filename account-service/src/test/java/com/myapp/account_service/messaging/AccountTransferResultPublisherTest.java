package com.myapp.account_service.messaging;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.myapp.account_service.exception.ResultPublicationException;
import com.myapp.account_service.messaging.dto.TransferOutcome;
import com.myapp.account_service.messaging.dto.TransferResultMessage;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class AccountTransferResultPublisherTest {
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, TransferResultMessage> template = mock(KafkaTemplate.class);

    private final AccountTransferResultPublisher publisher =
            new AccountTransferResultPublisher(template, Duration.ofMillis(200));
    private final TransferResultMessage message =
            new TransferResultMessage(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    TransferOutcome.COMPLETED,
                    null,
                    Instant.now());

    @Test
    @SuppressWarnings("unchecked")
    void returnsOnlyAfterBrokerConfirmation() {
        SendResult<String, TransferResultMessage> confirmed = mock(SendResult.class);
        when(template.send(
                        eq(KafkaNames.TRANSFER_RESULT_TOPIC),
                        eq(message.transferId().toString()),
                        any()))
                .thenReturn(CompletableFuture.completedFuture(confirmed));
        assertThatCode(() -> publisher.publishTransferResult(message)).doesNotThrowAnyException();
    }

    @Test
    void brokerRejectionPropagatesWithCause() {
        when(template.send(any(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("expired")));
        assertThatThrownBy(() -> publisher.publishTransferResult(message))
                .isInstanceOf(ResultPublicationException.class)
                .hasCauseInstanceOf(TimeoutException.class);
    }

    @Test
    void missingConfirmationWithinPublishTimeoutPropagates() {
        when(template.send(any(), any(), any())).thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> publisher.publishTransferResult(message))
                .isInstanceOf(ResultPublicationException.class)
                .hasCauseInstanceOf(java.util.concurrent.TimeoutException.class);
    }
}
