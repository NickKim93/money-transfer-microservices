package com.myapp.account_service.exception;

import java.util.UUID;

/**
 * Брокер не подтвердил запись TransferResult. Инфраструктурная ошибка: пробрасывается из листенера,
 * оффсет запроса не коммитится, и запрос придёт снова (исход уже сохранён — повтор безопасен).
 */
public class ResultPublicationException extends RuntimeException {
    public ResultPublicationException(UUID transferId, Throwable cause) {
        super("TransferResult for " + transferId + " was not confirmed by the broker", cause);
    }
}
