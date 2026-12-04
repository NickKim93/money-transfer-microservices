package com.myapp.transfer_service.messaging;

public final class KafkaNames {

    private KafkaNames() {}

    /** Владелец — transfer-service (KafkaTopicConfig); читает account-service. */
    public static final String TRANSFER_REQUESTED_TOPIC = "transfer.requested.v1";

    /** Владелец — account-service; transfer-service его читает. */
    public static final String TRANSFER_RESULT_TOPIC = "transfer.result.v1";

    public static final String TRANSFER_SERVICE_GROUP = "transfer-service";

    /**
     * Владелец — transfer-service: сюда error handler паркует результаты, которые не удалось
     * применить.
     */
    public static final String TRANSFER_RESULT_DLT = "transfer.result.v1.DLT";
}
