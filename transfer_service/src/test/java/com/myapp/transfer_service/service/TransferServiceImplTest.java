package com.myapp.transfer_service.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.myapp.transfer_service.client.AccountClient;
import com.myapp.transfer_service.dto.request.TransferRequestDto;
import com.myapp.transfer_service.exception.TransferRequestNotPublishedException;
import com.myapp.transfer_service.messaging.TransferRequestedPublisher;
import com.myapp.transfer_service.model.Status;
import com.myapp.transfer_service.model.Transfer;
import com.myapp.transfer_service.repository.TransferRepository;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TransferServiceImplTest {
    private final TransferStatusService statusService = mock(TransferStatusService.class);
    private final TransferRequestedPublisher publisher = mock(TransferRequestedPublisher.class);
    private final TransferServiceImpl service =
            new TransferServiceImpl(
                    mock(AccountClient.class),
                    mock(TransferRepository.class),
                    statusService,
                    publisher);

    @Test
    void synchronousPublishFailureClosesTransferAsFailed() {
        var request = new TransferRequestDto(UUID.randomUUID(), UUID.randomUUID(), BigDecimal.TEN);
        Transfer pending = Transfer.builder().id(UUID.randomUUID()).status(Status.PENDING).build();
        when(statusService.createPending(request)).thenReturn(pending);
        doThrow(new TransferRequestNotPublishedException(pending.getId(), new RuntimeException()))
                .when(publisher)
                .publishTransferRequested(any());

        assertThatThrownBy(() -> service.createTransfer(request))
                .isInstanceOf(TransferRequestNotPublishedException.class);
        verify(statusService).markFailed(pending.getId(), TransferServiceImpl.NOT_PUBLISHED_REASON);
    }
}
