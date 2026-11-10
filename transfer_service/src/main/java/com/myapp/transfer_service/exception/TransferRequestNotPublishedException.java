package com.myapp.transfer_service.exception;

import java.util.UUID;

/**
 * Продьюсер отказал синхронно (нет метаданных топика за max.block.ms, ошибка сериализации): запись
 * не попала даже в буфер продьюсера, значит гарантированно не доставлена.
 */
public class TransferRequestNotPublishedException extends RuntimeException {
    private final UUID transferId;

    public TransferRequestNotPublishedException(UUID transferId, Throwable cause) {
        super("Transfer request " + transferId + " was not published to the message broker", cause);
        this.transferId = transferId;
    }

    public UUID getTransferId() {
        return transferId;
    }
}
