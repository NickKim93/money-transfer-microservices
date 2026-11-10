package com.myapp.account_service;

import static org.assertj.core.api.Assertions.assertThat;

import com.myapp.account_service.idempotency.ProcessedTransfer;
import com.myapp.account_service.idempotency.ProcessedTransferRepository;
import com.myapp.account_service.idempotency.TransferDecision;
import com.myapp.account_service.model.Account;
import com.myapp.account_service.repository.AccountRepository;
import com.myapp.account_service.service.AccountService;
import com.myapp.account_service.service.TransferResolution;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class AccountTransferIT {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired AccountService service;
    @Autowired AccountRepository accounts;
    @Autowired ProcessedTransferRepository processed;
    @Autowired TransactionTemplate tx;
    private Account sender;
    private Account recipient;

    @BeforeEach
    void setUp() {
        processed.deleteAll();
        accounts.deleteAll();
        sender = account("Sender", "1000", "USD");
        recipient = account("Recipient", "0", "USD");
    }

    @Test
    void successMovesMoneyOnceAndRecordsCompleted() {
        UUID id = UUID.randomUUID();
        TransferResolution first = transfer(id, "100");
        TransferResolution replay = transfer(id, "100");

        assertThat(first)
                .isEqualTo(new TransferResolution(TransferDecision.COMPLETED, null, false));
        assertThat(replay)
                .isEqualTo(new TransferResolution(TransferDecision.COMPLETED, null, true));
        assertBalances("900", "100");
        assertThat(stored(id).getOutcome()).isEqualTo(TransferDecision.COMPLETED);
    }

    @Test
    void rejectionIsRecordedAndCommittedWithoutMovingMoney() {
        UUID id = UUID.randomUUID();
        TransferResolution resolution = transfer(id, "5000");

        assertThat(resolution.decision()).isEqualTo(TransferDecision.FAILED);
        assertThat(resolution.failureReason()).startsWith("Insufficient funds");
        assertBalances("1000", "0");
        ProcessedTransfer row = stored(id);
        assertThat(row.getOutcome()).isEqualTo(TransferDecision.FAILED);
        assertThat(row.getFailureReason()).isEqualTo(resolution.failureReason());
    }

    @Test
    void replayOfRejectionReturnsStoredOutcomeEvenIfFundsArrived() {
        UUID id = UUID.randomUUID();
        TransferResolution first = transfer(id, "1500");
        tx.executeWithoutResult(
                status -> accounts.findById(sender.getId()).orElseThrow().deposit(bd("1000")));

        TransferResolution replay = transfer(id, "1500");

        assertThat(replay.replayed()).isTrue();
        assertThat(replay.decision()).isEqualTo(TransferDecision.FAILED);
        assertThat(replay.failureReason()).isEqualTo(first.failureReason());
        assertBalances("2000", "0");
    }

    @Test
    void everyBusinessRejectionIsRecorded() {
        Account euro = account("Euro", "100", "EUR");
        List<UUID> ids = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        service.transfer(ids.get(0), sender.getId(), UUID.randomUUID(), bd("10"));
        service.transfer(ids.get(1), sender.getId(), sender.getId(), bd("10"));
        service.transfer(ids.get(2), sender.getId(), euro.getId(), bd("10"));

        assertThat(ids)
                .allSatisfy(
                        id ->
                                assertThat(stored(id).getOutcome())
                                        .isEqualTo(TransferDecision.FAILED));
        assertThat(stored(ids.get(0)).getFailureReason()).startsWith("Account not found");
        assertThat(stored(ids.get(1)).getFailureReason()).contains("same account");
        assertThat(stored(ids.get(2)).getFailureReason()).contains("currencies");
        assertBalances("1000", "0");
    }

    @Test
    void legacyMarkerWithoutOutcomeIsTreatedAsCompleted() {
        UUID id = UUID.randomUUID();
        tx.executeWithoutResult(status -> processed.insertIfAbsent(id, Instant.now()));

        TransferResolution replay = transfer(id, "100");

        assertThat(replay)
                .isEqualTo(new TransferResolution(TransferDecision.COMPLETED, null, true));
        assertBalances("1000", "0");
    }

    @Test
    void concurrentRedeliveryMovesMoneyOnlyOnce() throws Exception {
        UUID id = UUID.randomUUID();
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            Callable<TransferResolution> attempt =
                    () -> {
                        if (!start.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting for start");
                        }
                        return transfer(id, "100");
                    };
            var first = executor.submit(attempt);
            var second = executor.submit(attempt);
            start.countDown();
            TransferResolution a = first.get(20, TimeUnit.SECONDS);
            TransferResolution b = second.get(20, TimeUnit.SECONDS);
            assertThat(a.decision()).isEqualTo(TransferDecision.COMPLETED);
            assertThat(b.decision()).isEqualTo(TransferDecision.COMPLETED);
            assertThat(a.replayed()).isNotEqualTo(b.replayed());
        }
        assertBalances("900", "100");
    }

    private TransferResolution transfer(UUID id, String amount) {
        return service.transfer(id, sender.getId(), recipient.getId(), bd(amount));
    }

    private ProcessedTransfer stored(UUID id) {
        return processed.findById(id).orElseThrow();
    }

    private Account account(String owner, String balance, String currency) {
        return accounts.saveAndFlush(
                Account.builder().ownerName(owner).currency(currency).balance(bd(balance)).build());
    }

    private void assertBalances(String senderBalance, String recipientBalance) {
        assertThat(accounts.findById(sender.getId()).orElseThrow().getBalance())
                .isEqualByComparingTo(senderBalance);
        assertThat(accounts.findById(recipient.getId()).orElseThrow().getBalance())
                .isEqualByComparingTo(recipientBalance);
    }

    private static BigDecimal bd(String value) {
        return new BigDecimal(value);
    }
}
