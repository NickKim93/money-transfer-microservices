#!/usr/bin/env bash
# Приёмка W3 Day 3, шаг 1: ошибки консьюмеров — повтор с backoff, затем DLT; ничего не теряется.
# Каждый сценарий сам проверяет результат и падает с exit 1 при расхождении.
#
#   scripts/acceptance-w3d3.sh               — все сценарии по порядку
#   scripts/acceptance-w3d3.sh <scenario>... — выбранные сценарии
#
# Сценарии:
#   up                стек поднимается, DLT-топики созданы владельцами-консьюмерами (3 партиции)
#   poison            не-JSON в transfer.requested.v1 → сразу в DLT сырыми байтами, без повторов
#   malformed-request TransferRequested без transferId → сразу в DLT (MalformedMessageException)
#   unknown-result    TransferResult по несуществующему переводу → сразу в DLT (TransferNotFound)
#   retry-recovers    transfer-db лежит → результат повторяется с паузой → БД вернулась → COMPLETED,
#                     в DLT ничего
#
# Регрессия: scripts/acceptance-w3d2.sh happy result-message result-durability failed-replay \
#            result-replay duplicate-result
# Требования: заполненный .env (cp .env.example .env), запущенный Docker, Git Bash / bash.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

RUN_IDS_FILE="$(mktemp)"
export RUN_IDS_FILE
trap 'rm -f "$RUN_IDS_FILE"' EXIT

scenario_up() {
    step "up: стек и DLT-топики"
    [[ -f .env ]] || fail ".env не найден: cp .env.example .env"
    docker compose up --build -d --wait --remove-orphans
    wait_services
    local t partitions
    for t in "$REQUESTED_DLT" "$RESULT_DLT"; do
        partitions="$(kafka_exec "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
            --describe --topic "$t" 2>/dev/null | grep -c "Partition: " || true)"
        assert_eq "$partitions" 3 "$t создан, партиций столько же, сколько у исходного топика"
    done
}

# Отправить одну запись "key|value" и проверить, что она легла в DLT с нужной причиной без повторов
expect_dead_letter() { # <service> <topic> <dlt> <group> <key|value> <needle> <exception>
    local service="$1" topic="$2" dlt="$3" group="$4" record="$5" needle="$6" exception="$7"
    local since line retries
    since="$(now_utc)"
    printf '%s\n' "$record" | produce_records "$topic"
    pass "отправлено в $topic: $record"
    line="$(wait_topic_record "$dlt" "$needle" 60)"
    info "$(dlt_summary "$line")"
    [[ "$line" == *"$exception"* ]] || fail "в заголовках DLT-записи нет $exception"
    [[ "$line" == *"kafka_dlt-original-topic:$topic"* ]] || fail "нет kafka_dlt-original-topic:$topic"
    pass "запись в $dlt, причина $exception, исходный топик в заголовке"
    wait_lag_zero 30 "$group" "$topic"
    retries="$(retry_count "$service" "$since" "$topic")"
    assert_eq "$retries" 0 "не-ретраемая ошибка: ни одного повтора"
    assert_eq "$(parked_count "$service" "$since" "$topic")" 1 "в логе $service — 'Parked in DLT'"
}

scenario_poison() {
    step "poison: не-JSON в $REQUESTED_TOPIC"
    local ts
    ts="$(date +%s%N)"
    expect_dead_letter account-service "$REQUESTED_TOPIC" "$REQUESTED_DLT" "$ACCOUNT_GROUP" \
        "poison-$ts|not-json-$ts" "not-json-$ts" DeserializationException
    # byte[]-шаблон: в DLT те же байты, а не base64 от JsonSerializer (иначе needle бы не нашёлся)
    pass "значение в DLT — исходные байты (not-json-$ts), не base64"
}

scenario_malformed_request() {
    step "malformed-request: TransferRequested без transferId"
    local event
    event="$(new_uuid)"
    expect_dead_letter account-service "$REQUESTED_TOPIC" "$REQUESTED_DLT" "$ACCOUNT_GROUP" \
        "$(new_uuid)|{\"eventId\":\"$event\",\"fromAccountId\":\"$(new_uuid)\",\"toAccountId\":\"$(new_uuid)\",\"amount\":1}" \
        "$event" MalformedMessageException
}

scenario_unknown_result() {
    step "unknown-result: TransferResult по несуществующему переводу"
    local id
    id="$(new_uuid)"
    expect_dead_letter transfer-service "$RESULT_TOPIC" "$RESULT_DLT" "$TRANSFER_GROUP" \
        "$id|{\"eventId\":\"$(new_uuid)\",\"transferId\":\"$id\",\"outcome\":\"COMPLETED\"}" \
        "$id" TransferNotFoundException
}

scenario_retry_recovers() {
    step "retry-recovers: transfer-db лежит, результат повторяется и применяется после её возврата"
    local id since i retries=0 dead
    stop_service account-service
    id="$(create_transfer "$PAYER" "$PAYEE" 10)"
    pass "перевод $id создан (PENDING), запрос ждёт в $REQUESTED_TOPIC"
    docker compose stop transfer-db >/dev/null
    pass "transfer-db stopped"
    since="$(now_utc)"
    start_service account-service

    # Каждая попытка ждёт соединение из пула до Hikari connectionTimeout (30 с), между попытками —
    # пауза backoff: первый повтор (attempt=2) виден примерно через минуту
    for ((i = 0; i < 150; i += 2)); do
        retries="$(retry_count transfer-service "$since" "$RESULT_TOPIC")"
        [[ "$retries" -ge 1 ]] && break
        sleep 2
    done
    [[ "$retries" -ge 1 ]] || fail "transfer-service не повторял результат за 150s"
    service_logs transfer-service "$since" | grep "Delivery failed $RESULT_TOPIC-" |
        sed -E 's/.*Delivery failed/    Delivery failed/' | cut -c1-200
    pass "временная ошибка → повтор с паузой (повторов: $retries)"

    docker compose up -d --wait transfer-db >/dev/null
    pass "transfer-db started"
    wait_status "$id" COMPLETED 180
    dead="$(topic_record "$RESULT_DLT" "$id" | grep -c . || true)"
    assert_eq "$dead" 0 "результат применился повтором, в $RESULT_DLT его нет"
}

ALL=(up poison malformed-request unknown-result retry-recovers)
scenarios=("$@")
[[ ${#scenarios[@]} -gt 0 ]] || scenarios=("${ALL[@]}")

for s in "${scenarios[@]}"; do
    fn="scenario_${s//-/_}"
    declare -F "$fn" >/dev/null || fail "неизвестный сценарий: $s (см. шапку скрипта)"
    [[ "$s" == up ]] || ensure_accounts
    "$fn"
done

step "готово: ${scenarios[*]}"
