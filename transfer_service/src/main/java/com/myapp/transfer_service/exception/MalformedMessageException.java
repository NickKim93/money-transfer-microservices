package com.myapp.transfer_service.exception;

/**
 * Сообщение нарушает контракт (нет обязательного поля). Повтор не поможет: error handler сразу
 * отправляет такое сообщение в DLT, без ретраев.
 */
public class MalformedMessageException extends RuntimeException {
    public MalformedMessageException(String message) {
        super(message);
    }
}
