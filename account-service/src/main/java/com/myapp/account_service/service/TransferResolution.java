package com.myapp.account_service.service;

import com.myapp.account_service.idempotency.StoredDecision;
import com.myapp.account_service.idempotency.TransferDecision;

/**
 * Итог обработки запроса на перевод.
 *
 * @param replayed true — решение было принято раньше и возвращено из processed_transfer, деньги на
 *     этом вызове не двигались
 */
public record TransferResolution(
        TransferDecision decision, String failureReason, boolean replayed) {

    static TransferResolution completed() {
        return new TransferResolution(TransferDecision.COMPLETED, null, false);
    }

    static TransferResolution rejected(String reason) {
        return new TransferResolution(TransferDecision.FAILED, reason, false);
    }

    static TransferResolution replay(StoredDecision stored) {
        return new TransferResolution(stored.decision(), stored.failureReason(), true);
    }
}
