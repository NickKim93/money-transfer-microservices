#!/usr/bin/env bash
# Ручные Kafka-команды для отладки (обёртки над CLI внутри контейнера kafka).
#
#   scripts/kafka.sh [-t requested|result|requested-dlt|result-dlt] [-g account|transfer] <команда>
#
#   -t  топик: requested = transfer.requested.v1 (по умолчанию), result = transfer.result.v1,
#       requested-dlt / result-dlt — их DLT (consume печатает и заголовки с причиной)
#   -g  группа: account = account-service, transfer = transfer-service
#       по умолчанию — группа-потребитель выбранного топика
#
#   topics          — список топиков
#   describe        — партиции / лидер / ISR топика
#   consume         — все сообщения топика: партиция, оффсет, ключ, значение
#   group           — оффсеты и lag группы
#   reset-earliest  — сбросить оффсеты группы на начало топика (сервис должен быть остановлен)
#   produce         — console producer, ввод "key|json" построчно (Ctrl+D — выход)

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

topic="$REQUESTED_TOPIC"
group=""
while getopts "t:g:" opt; do
    case "$opt" in
    t)
        case "$OPTARG" in
        requested) topic="$REQUESTED_TOPIC" ;;
        result) topic="$RESULT_TOPIC" ;;
        requested-dlt) topic="$REQUESTED_DLT" ;;
        result-dlt) topic="$RESULT_DLT" ;;
        *) fail "unknown topic alias: $OPTARG (requested|result|requested-dlt|result-dlt)" ;;
        esac
        ;;
    g)
        case "$OPTARG" in
        account) group="$ACCOUNT_GROUP" ;;
        transfer) group="$TRANSFER_GROUP" ;;
        *) fail "unknown group alias: $OPTARG (account|transfer)" ;;
        esac
        ;;
    *) exit 1 ;;
    esac
done
shift $((OPTIND - 1))
if [[ -z "$group" ]]; then
    [[ "$topic" == "$RESULT_TOPIC" ]] && group="$TRANSFER_GROUP" || group="$ACCOUNT_GROUP"
fi

cmd="${1:-help}"

case "$cmd" in
topics)
    kafka_exec "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --list
    ;;
describe)
    kafka_exec "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --describe --topic "$topic"
    ;;
consume)
    kafka_exec "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --topic "$topic" --from-beginning --timeout-ms 5000 \
        --property print.partition=true --property print.offset=true --property print.key=true         --property print.headers="$([[ "$topic" == *.DLT ]] && echo true || echo false)"
    ;;
group)
    kafka_exec "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --describe --group "$group"
    ;;
reset-earliest)
    reset_offsets "$group" "$topic"
    ;;
produce)
    produce_records "$topic"
    ;;
*)
    sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
    ;;
esac
