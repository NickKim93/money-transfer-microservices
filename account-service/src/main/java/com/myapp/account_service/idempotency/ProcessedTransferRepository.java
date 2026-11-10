package com.myapp.account_service.idempotency;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedTransferRepository extends JpaRepository<ProcessedTransfer, UUID> {

    /**
     * 1 — строка вставлена, решение принимает этот вызов; 0 — решение уже есть. Конкурентный дубль
     * ждёт на уникальном ключе, пока первая транзакция не закоммитится или не откатится.
     */
    @Modifying
    @Query(
            value =
                    "INSERT INTO processed_transfer (transfer_id, processed_at)"
                            + " VALUES (:transferId, :processedAt)"
                            + " ON CONFLICT (transfer_id) DO NOTHING",
            nativeQuery = true)
    int insertIfAbsent(
            @Param("transferId") UUID transferId, @Param("processedAt") Instant processedAt);

    @Modifying
    @Query(
            value =
                    "UPDATE processed_transfer SET outcome = :outcome, failure_reason = :reason"
                            + " WHERE transfer_id = :transferId",
            nativeQuery = true)
    int recordDecision(
            @Param("transferId") UUID transferId,
            @Param("outcome") String outcome,
            @Param("reason") String failureReason);
}
