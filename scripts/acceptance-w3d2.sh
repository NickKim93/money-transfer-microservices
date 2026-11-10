#!/usr/bin/env bash
# Приёмка W3 Day 2: result-путь на Kafka, второго брокера нет, исход перевода фиксируется один раз.
# Каждый сценарий сам проверяет результат и падает с exit 1 при расхождении.
#
#   scripts/acceptance-w3d2.sh               — все сценарии по порядку
#   scripts/acceptance-w3d2.sh <scenario>... — выбранные сценарии
#
# Сценарии:
#   up                 стек поднимается: только БД, Kafka, kafka-ui и два сервиса
#   happy              POST /transfers → PENDING → COMPLETED, балансы сдвинулись, сумма та же
#   result-message     событие в transfer.result.v1: ключ = transferId, партиция, оффсет
#   result-durability  transfer-service остановлен → результаты копятся в топике → старт → COMPLETED
#   failed-replay      отказ записан один раз: после пополнения и replay перевод FAILED, деньги на месте
#   result-replay      сброс оффсетов группы transfer-service → ни один статус не изменился
#   duplicate-result   одно и то же TransferResult дважды → статус не меняется, ошибок нет
#
# Сценарии кроме up работают на свежих счетах этого прогона (ensure_accounts).
# Требования: заполненный .env (cp .env.example .env), запущенный Docker, Git Bash / bash.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

AMOUNT=10
RUN_IDS_FILE="$(mktemp)"
export RUN_IDS_FILE
trap 'rm -f "$RUN_IDS_FILE"' EXIT

scenario_up() {
    step "up: стек только на Kafka"
    [[ -f .env ]] || fail ".env не найден: cp .env.example .env"
    local services
    services="$(docker compose config --services | sort | tr '
' ' ')"
    assert_eq "$services" "account-db account-service kafka kafka-ui transfer-db transfer-service "         "docker compose config --services: лишних брокеров нет"
    docker compose up --build -d --wait --remove-orphans
    docker compose ps
    wait_services
}

scenario_happy() {
    step "happy: POST /transfers → COMPLETED"
    local a0 b0 s0 id
    a0="$(balance "$PAYER")"
    b0="$(balance "$PAYEE")"
    s0="$(balance_sum)"
    id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
    pass "202 + PENDING, transferId=$id"
    wait_status "$id" COMPLETED
    assert_num_eq "$(balance "$PAYER")" "$(num_add "$a0" "-$AMOUNT")" "payer debited"
    assert_num_eq "$(balance "$PAYEE")" "$(num_add "$b0" "$AMOUNT")" "payee credited"
    assert_num_eq "$(balance_sum)" "$s0" "balance_sum unchanged"
    LAST_TRANSFER_ID="$id"
}

scenario_result_message() {
    step "result-message: событие в $RESULT_TOPIC"
    local id="${LAST_TRANSFER_ID:-}" line
    if [[ -z "$id" ]]; then
        id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
        wait_status "$id" COMPLETED
    fi
    line="$(scripts/kafka.sh -t result consume 2>/dev/null | grep "$id" | head -n 1 || true)"
    [[ -n "$line" ]] || fail "событие с transferId=$id не найдено в $RESULT_TOPIC"
    info "$line"
    [[ "$line" == *$'\t'"$id"$'\t'* ]] || fail "ключ события != transferId ($id)"
    [[ "$line" == *'"outcome":"COMPLETED"'* ]] || fail "outcome события != COMPLETED"
    pass "ключ = transferId, outcome = COMPLETED; партиция и оффсет — в строке выше"
}

scenario_result_durability() {
    step "result-durability: transfer-service остановлен, результаты копятся в топике"
    local a0 ids=() id lag
    a0="$(balance "$PAYER")"

    stop_service account-service
    for _ in 1 2 3; do ids+=("$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"); done
    pass "3 перевода созданы: ${ids[*]}"
    stop_service transfer-service

    start_service account-service
    wait_lag_zero 60 "$ACCOUNT_GROUP" "$REQUESTED_TOPIC"
    assert_num_eq "$(balance "$PAYER")" "$(num_add "$a0" "-$((AMOUNT * 3))")" \
        "деньги ушли, пока transfer-service лежит"
    lag="$(group_lag "$TRANSFER_GROUP" "$RESULT_TOPIC")"
    assert_eq "$lag" 3 "3 результата ждут в $RESULT_TOPIC (lag группы $TRANSFER_GROUP)"

    start_service transfer-service
    for id in "${ids[@]}"; do wait_status "$id" COMPLETED; done
    wait_lag_zero 60 "$TRANSFER_GROUP" "$RESULT_TOPIC"
}

scenario_failed_replay() {
    step "failed-replay: отказ записан один раз и переигрывается как FAILED"
    local poor rich id since replays
    poor="$(create_account "failed-replay-poor-$(date +%s)" 0)"
    rich="$(create_account "failed-replay-rich-$(date +%s)" 0)"
    id="$(create_transfer "$poor" "$rich" 1)"
    wait_status "$id" FAILED
    deposit "$poor" 1
    info "плательщик пополнен на 1 — денег на перевод $id теперь хватает"

    stop_service account-service
    reset_offsets "$ACCOUNT_GROUP" "$REQUESTED_TOPIC"
    since="$(now_utc)"
    start_service account-service
    wait_lag_zero 120 "$ACCOUNT_GROUP" "$REQUESTED_TOPIC"
    sleep 2

    assert_eq "$(transfer_status "$id")" FAILED "перевод остался FAILED"
    assert_number "$(balance "$poor")" "баланс плательщика"
    assert_num_eq "$(balance "$poor")" 1 "баланс плательщика не уменьшился"
    assert_num_eq "$(balance "$rich")" 0 "получатель ничего не получил"
    replays="$(service_logs account-service "$since" | grep "$id" | grep -c "already decided" || true)"
    [[ "$replays" -ge 1 ]] || fail "в логе account-service нет повтора сохранённого исхода для $id"
    pass "повтор вернул сохранённый исход ($replays раз)"
}

scenario_result_replay() {
    step "result-replay: сброс оффсетов группы $TRANSFER_GROUP на начало"
    local before after since noise noops
    before="$(run_statuses)"
    [[ -n "$before" ]] || fail "нет переводов этого прогона — запусти сценарии с переводами раньше"

    stop_service transfer-service
    reset_offsets "$TRANSFER_GROUP" "$RESULT_TOPIC"
    since="$(now_utc)"
    start_service transfer-service
    wait_lag_zero 120 "$TRANSFER_GROUP" "$RESULT_TOPIC"
    sleep 2

    after="$(run_statuses)"
    assert_eq "$after" "$before" "статусы переводов этого прогона не изменились"
    noise="$(service_logs transfer-service "$since" | grep -E " (WARN|ERROR) " |
        grep -c -F -f "$RUN_IDS_FILE" || true)"
    assert_eq "$noise" 0 "по переводам прогона нет WARN/ERROR"
    noops="$(service_logs transfer-service "$since" | grep -F -f "$RUN_IDS_FILE" |
        grep -c "no-op" || true)"
    [[ "$noops" -ge 1 ]] || fail "нет info no-op по переводам прогона"
    pass "переиграно $noops результатов, все — no-op"
}

scenario_duplicate_result() {
    step "duplicate-result: одно и то же TransferResult дважды"
    local id record status0 since noise noops
    id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
    wait_status "$id" COMPLETED
    wait_lag_zero 60 "$TRANSFER_GROUP" "$RESULT_TOPIC"
    status0="$(transfer_status "$id")"
    record="$(topic_records "$RESULT_TOPIC" | grep "$id" | head -n 1)"
    [[ -n "$record" ]] || fail "не нашёл результат transferId=$id в $RESULT_TOPIC"

    since="$(now_utc)"
    printf '%s\n%s\n' "$record" "$record" | produce_records "$RESULT_TOPIC"
    pass "тот же key + value отправлен ещё дважды"
    wait_lag_zero 60 "$TRANSFER_GROUP" "$RESULT_TOPIC"
    sleep 1

    assert_eq "$(transfer_status "$id")" "$status0" "статус не изменился"
    noise="$(service_logs transfer-service "$since" | grep "$id" | grep -c -E " (WARN|ERROR) " ||
        true)"
    assert_eq "$noise" 0 "ни WARN, ни ERROR"
    noops="$(service_logs transfer-service "$since" | grep "$id" | grep -c "no-op" || true)"
    assert_eq "$noops" 2 "оба дубля — info no-op"
}

# Статусы всех переводов этого прогона в стабильном порядке: "id STATUS" построчно
run_statuses() {
    local id
    while read -r id; do
        [[ -n "$id" ]] && printf '%s %s\n' "$id" "$(transfer_status "$id")"
    done <"$RUN_IDS_FILE"
}

ALL=(up happy result-message result-durability failed-replay result-replay duplicate-result)
scenarios=("$@")
[[ ${#scenarios[@]} -gt 0 ]] || scenarios=("${ALL[@]}")

for s in "${scenarios[@]}"; do
    fn="scenario_${s//-/_}"
    declare -F "$fn" >/dev/null || fail "неизвестный сценарий: $s (см. шапку скрипта)"
    [[ "$s" == up ]] || ensure_accounts
    "$fn"
done

step "готово: ${scenarios[*]}"
