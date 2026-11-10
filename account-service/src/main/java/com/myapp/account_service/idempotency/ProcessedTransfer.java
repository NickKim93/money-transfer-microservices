package com.myapp.account_service.idempotency;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import java.time.Instant;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * Решение по переводу, принятое один раз (по смыслу — Idempotency-Key платёжных API): первичный
 * ключ transferId — арбитр конкурентных дублей, outcome и failureReason — ответ, который
 * возвращается на любую повторную доставку.
 *
 * <p>outcome = NULL бывает только у строк, записанных до W3 Day 2: тогда маркер переживал лишь
 * успешный перевод (отказ откатывал его), поэтому NULL читается как COMPLETED.
 */
@Entity
@Getter
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedTransfer {

    @Id
    @Column(name = "transfer_id", nullable = false, unique = true)
    private UUID transferId;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    @Enumerated(EnumType.STRING)
    @Column(name = "outcome")
    private TransferDecision outcome;

    @Column(name = "failure_reason")
    private String failureReason;

    StoredDecision toStoredDecision() {
        return new StoredDecision(
                outcome == null ? TransferDecision.COMPLETED : outcome, failureReason);
    }
}
