package com.myapp.account_service.messaging;

public final class KafkaNames {

    private KafkaNames() {}

    /** Владелец — transfer-service; account-service его читает. */
    public static final String TRANSFER_REQUESTED_TOPIC = "transfer.requested.v1";

    /** Владелец — account-service (KafkaTopicConfig); читает transfer-service. */
    public static final String TRANSFER_RESULT_TOPIC = "transfer.result.v1";

    public static final String ACCOUNT_SERVICE_GROUP = "account-service";

    /**
     * Владелец — account-service: сюда error handler паркует запросы, которые не удалось
     * обработать.
     */
    public static final String TRANSFER_REQUESTED_DLT = "transfer.requested.v1.DLT";
}
