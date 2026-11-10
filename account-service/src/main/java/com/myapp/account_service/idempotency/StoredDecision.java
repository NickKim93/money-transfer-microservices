package com.myapp.account_service.idempotency;

/** Сохранённый исход перевода: что вернуть на повторную доставку того же transferId. */
public record StoredDecision(TransferDecision decision, String failureReason) {}
