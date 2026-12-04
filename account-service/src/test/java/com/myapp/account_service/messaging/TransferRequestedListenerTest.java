package com.myapp.account_service.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.myapp.account_service.exception.MalformedMessageException;
import com.myapp.account_service.exception.ResultPublicationException;
import com.myapp.account_service.idempotency.TransferDecision;
import com.myapp.account_service.messaging.dto.TransferOutcome;
import com.myapp.account_service.messaging.dto.TransferRequestedMessage;
import com.myapp.account_service.messaging.dto.TransferResultMessage;
import com.myapp.account_service.service.AccountService;
import com.myapp.account_service.service.TransferResolution;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.MDC;
import org.springframework.dao.DataAccessResourceFailureException;

class TransferRequestedListenerTest {
    private final AccountService service = mock(AccountService.class);
    private final AccountTransferResultPublisher publisher =
            mock(AccountTransferResultPublisher.class);
    private final TransferRequestedListener listener =
            new TransferRequestedListener(service, publisher);
    private final TransferRequestedMessage message =
            new TransferRequestedMessage(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    BigDecimal.TEN,
                    Instant.now());

    @Test
    void completedDecisionPublishesCompleted() {
        resolve(new TransferResolution(TransferDecision.COMPLETED, null, false));
        listener.handleTransferRequested(message);
        assertPublished(TransferOutcome.COMPLETED, null);
    }

    @Test
    void rejectionPublishesFailedWithReason() {
        resolve(new TransferResolution(TransferDecision.FAILED, "Insufficient funds", false));
        listener.handleTransferRequested(message);
        assertPublished(TransferOutcome.FAILED, "Insufficient funds");
    }

    @Test
    void replayPublishesStoredFailureNotAConstant() {
        resolve(new TransferResolution(TransferDecision.FAILED, "Account not found", true));
        listener.handleTransferRequested(message);
        assertPublished(TransferOutcome.FAILED, "Account not found");
    }

    @Test
    void replayPublishesStoredCompleted() {
        resolve(new TransferResolution(TransferDecision.COMPLETED, null, true));
        listener.handleTransferRequested(message);
        assertPublished(TransferOutcome.COMPLETED, null);
    }

    @Test
    void messageWithoutTransferIdIsRejectedAsMalformed() {
        var malformed =
                new TransferRequestedMessage(
                        UUID.randomUUID(),
                        null,
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        BigDecimal.TEN,
                        Instant.now());
        assertThatThrownBy(() -> listener.handleTransferRequested(malformed))
                .isInstanceOf(MalformedMessageException.class);
        verify(service, never()).transfer(any(), any(), any(), any());
        verify(publisher, never()).publishTransferResult(any());
    }

    @Test
    void infrastructureFailurePropagatesWithoutPublishing() {
        when(service.transfer(any(), any(), any(), any()))
                .thenThrow(new DataAccessResourceFailureException("database unavailable"));
        assertThatThrownBy(() -> listener.handleTransferRequested(message))
                .isInstanceOf(DataAccessResourceFailureException.class);
        verify(publisher, never()).publishTransferResult(any());
        assertThat(MDC.get("transferId")).isNull();
        assertThat(MDC.get("eventId")).isNull();
    }

    @Test
    void unconfirmedPublicationPropagates() {
        resolve(new TransferResolution(TransferDecision.COMPLETED, null, false));
        doThrow(new ResultPublicationException(message.transferId(), new RuntimeException()))
                .when(publisher)
                .publishTransferResult(any());
        assertThatThrownBy(() -> listener.handleTransferRequested(message))
                .isInstanceOf(ResultPublicationException.class);
        assertThat(MDC.get("transferId")).isNull();
    }

    private void resolve(TransferResolution resolution) {
        when(service.transfer(
                        message.transferId(),
                        message.fromAccountId(),
                        message.toAccountId(),
                        message.amount()))
                .thenReturn(resolution);
    }

    private void assertPublished(TransferOutcome outcome, String reason) {
        ArgumentCaptor<TransferResultMessage> result =
                ArgumentCaptor.forClass(TransferResultMessage.class);
        verify(publisher).publishTransferResult(result.capture());
        assertThat(result.getValue().outcome()).isEqualTo(outcome);
        assertThat(result.getValue().failureReason()).isEqualTo(reason);
        assertThat(result.getValue().transferId()).isEqualTo(message.transferId());
    }
}
