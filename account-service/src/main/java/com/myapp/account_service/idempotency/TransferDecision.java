package com.myapp.account_service.idempotency;

/** Решение по переводу, принятое один раз и сохранённое в processed_transfer.outcome. */
public enum TransferDecision {
    COMPLETED,
    FAILED
}
