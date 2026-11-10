package com.myapp.account_service.service;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.myapp.account_service.idempotency.IdempotencyService;
import com.myapp.account_service.repository.AccountRepository;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class AccountServiceImplTest {
    private final AccountRepository accounts = mock(AccountRepository.class);
    private final IdempotencyService idempotency = mock(IdempotencyService.class);
    private final AccountServiceImpl service = new AccountServiceImpl(accounts, idempotency);

    @Test
    void infrastructureFailureIsNotRecordedAsDecision() {
        UUID transferId = UUID.randomUUID();
        when(idempotency.claim(transferId)).thenReturn(true);
        when(accounts.findById(any()))
                .thenThrow(new DataAccessResourceFailureException("database unavailable"));

        assertThatThrownBy(
                        () ->
                                service.transfer(
                                        transferId,
                                        UUID.randomUUID(),
                                        UUID.randomUUID(),
                                        BigDecimal.TEN))
                .isInstanceOf(DataAccessResourceFailureException.class);
        // Исход не записан; в реальной транзакции откат снимет и маркер — будет повтор.
        verify(idempotency, never()).record(any(), any(), any());
    }
}
