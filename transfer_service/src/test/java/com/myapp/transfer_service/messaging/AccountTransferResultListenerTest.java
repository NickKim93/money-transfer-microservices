package com.myapp.transfer_service.messaging;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.myapp.transfer_service.exception.MalformedMessageException;
import com.myapp.transfer_service.exception.TransferNotFoundException;
import com.myapp.transfer_service.messaging.dto.TransferOutcome;
import com.myapp.transfer_service.messaging.dto.TransferResultMessage;
import com.myapp.transfer_service.service.TransferService;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class AccountTransferResultListenerTest {
    private final TransferService service = mock(TransferService.class);
    private final AccountTransferResultListener listener =
            new AccountTransferResultListener(service);
    private final UUID transferId = UUID.randomUUID();

    @Test
    void failedResultCarriesReasonToTheStatusUpdate() {
        listener.handleTransferResult(
                result(transferId, TransferOutcome.FAILED, "Insufficient funds"));
        verify(service)
                .updateTransferStatus(transferId, TransferOutcome.FAILED, "Insufficient funds");
    }

    @Test
    void malformedResultIsRejectedAsMalformed() {
        assertThatThrownBy(
                        () ->
                                listener.handleTransferResult(
                                        result(null, TransferOutcome.COMPLETED, null)))
                .isInstanceOf(MalformedMessageException.class);
        assertThatThrownBy(() -> listener.handleTransferResult(result(transferId, null, null)))
                .isInstanceOf(MalformedMessageException.class);
        verify(service, never()).updateTransferStatus(any(), any(), any());
    }

    @Test
    void resultForUnknownTransferPropagatesToErrorHandler() {
        // Не повторять, а сразу в DLT — решает error handler по классу исключения, не листенер.
        doThrow(new TransferNotFoundException(transferId))
                .when(service)
                .updateTransferStatus(any(), any(), any());
        assertThatThrownBy(
                        () ->
                                listener.handleTransferResult(
                                        result(transferId, TransferOutcome.COMPLETED, null)))
                .isInstanceOf(TransferNotFoundException.class);
    }

    @Test
    void infrastructureFailurePropagatesForRedelivery() {
        doThrow(new DataAccessResourceFailureException("database unavailable"))
                .when(service)
                .updateTransferStatus(any(), any(), any());
        assertThatThrownBy(
                        () ->
                                listener.handleTransferResult(
                                        result(transferId, TransferOutcome.COMPLETED, null)))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }

    private static TransferResultMessage result(UUID id, TransferOutcome outcome, String reason) {
        return new TransferResultMessage(UUID.randomUUID(), id, outcome, reason, Instant.now());
    }
}
