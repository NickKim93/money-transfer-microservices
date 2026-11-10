package com.myapp.account_service.idempotency;

import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Все методы — только внутри уже открытой транзакции (MANDATORY): маркер и эффект (движение денег
 * или запись отказа) коммитятся вместе или не коммитятся вовсе.
 */
@Service
@RequiredArgsConstructor
public class IdempotencyService {
    private final ProcessedTransferRepository processedTransferRepository;

    /** true — этот вызов первым занял transferId и принимает решение. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean claim(UUID transferId) {
        return processedTransferRepository.insertIfAbsent(transferId, Instant.now()) == 1;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void record(UUID transferId, TransferDecision decision, String failureReason) {
        if (processedTransferRepository.recordDecision(transferId, decision.name(), failureReason)
                != 1) {
            throw new IllegalStateException("Transfer " + transferId + " was not claimed");
        }
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public StoredDecision storedDecision(UUID transferId) {
        return processedTransferRepository
                .findById(transferId)
                .map(ProcessedTransfer::toStoredDecision)
                .orElseThrow(
                        () -> new IllegalStateException("Transfer " + transferId + " not claimed"));
    }
}
