#!/usr/bin/env bash
# Приёмка W3 Day 1: путь transfer.requested на Kafka.
# Каждый сценарий сам проверяет результат и падает с exit 1 при расхождении.
#
#   scripts/acceptance-w3d1.sh               — все сценарии по порядку (up → replay)
#   scripts/acceptance-w3d1.sh <scenario>... — выбранные сценарии
#
# Сценарии:
#   up          docker compose up --build, ожидание сервисов, засев данных
#   happy       POST /transfers → 202 PENDING → COMPLETED, балансы сдвинулись, сумма не изменилась
#   message     сообщение видно в топике: партиция, оффсет, ключ
#   durability  account-service остановлен → 3 перевода → старт → все COMPLETED
#   duplicate   одно и то же TransferRequested дважды → деньги двигаются один раз
#   replay      сброс оффсетов группы на начало → всё переигрывается, ни одного двойного списания
#   failed-replay  (не входит в all) воспроизводит known gap Day 1, с проверкой
#
# Сценарии кроме up работают на свежих счетах этого прогона (ensure_accounts): старые сообщения в
# топике не трогают эти счета, поэтому replay не зависит от истории.
#
# Требования: заполненный .env (cp .env.example .env), запущенный Docker, Git Bash / bash.

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

AMOUNT=10

scenario_up() {
    step "up: поднять стек"
    [[ -f .env ]] || fail ".env не найден: cp .env.example .env"
    set -a
    source .env
    set +a
    docker compose up --build -d --wait
    docker compose ps
    wait_services
    step "up: засеять данные (идемпотентно)"
    docker exec -i account-db psql -q -U "$POSTGRES_USER" -d "$ACCOUNT_DB_NAME" \
        <seed/account_seed.sql
    docker exec -i transfer-db psql -q -U "$POSTGRES_USER" -d "$TRANSFER_DB_NAME" \
        <seed/transfer_seed.sql
    pass "seed applied"
}

scenario_happy() {
    step "happy: POST /transfers → COMPLETED"
    local a0 b0 s0 id
    a0="$(balance "$PAYER")"
    b0="$(balance "$PAYEE")"
    s0="$(balance_sum)"
    info "before: payer=$a0 payee=$b0 sum=$s0"

    id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
    pass "202 + PENDING, transferId=$id"
    wait_status "$id" COMPLETED

    assert_num_eq "$(balance "$PAYER")" "$(num_add "$a0" "-$AMOUNT")" "payer debited"
    assert_num_eq "$(balance "$PAYEE")" "$(num_add "$b0" "$AMOUNT")" "payee credited"
    assert_num_eq "$(balance_sum)" "$s0" "balance_sum unchanged"
    LAST_TRANSFER_ID="$id"
}

scenario_message() {
    step "message: сообщение в топике $TOPIC"
    local id="${LAST_TRANSFER_ID:-}" line
    if [[ -z "$id" ]]; then
        id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
        wait_status "$id" COMPLETED
    fi
    line="$(scripts/kafka.sh consume 2>/dev/null | grep "$id" || true)"
    [[ -n "$line" ]] || fail "сообщение с transferId=$id не найдено в топике"
    info "$line"
    [[ "$line" == *$'\t'"$PAYER"$'\t'* ]] || fail "ключ сообщения != fromAccountId ($PAYER)"
    pass "ключ = fromAccountId, партиция и оффсет — в строке выше"
    step "message: партиции топика"
    scripts/kafka.sh describe
}

scenario_durability() {
    step "durability: консьюмер остановлен, сообщения ждут в логе"
    local a0 s0 ids=() id lag
    a0="$(balance "$PAYER")"
    s0="$(balance_sum)"
    stop_account_service

    for _ in 1 2 3; do ids+=("$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"); done
    pass "3 перевода созданы: ${ids[*]}"
    sleep 3
    for id in "${ids[@]}"; do assert_eq "$(transfer_status "$id")" PENDING "$id пока PENDING"; done
    lag="$(group_lag)"
    assert_eq "$lag" 3 "lag группы $GROUP при остановленном сервисе"

    start_account_service
    for id in "${ids[@]}"; do wait_status "$id" COMPLETED; done
    wait_lag_zero
    assert_num_eq "$(balance "$PAYER")" "$(num_add "$a0" "-$((AMOUNT * 3))")" "payer debited ×3"
    assert_num_eq "$(balance_sum)" "$s0" "balance_sum unchanged"
}

scenario_duplicate() {
    step "duplicate: одно TransferRequested дважды"
    local a0 s0 id record since dups
    a0="$(balance "$PAYER")"
    s0="$(balance_sum)"
    stop_account_service

    id="$(create_transfer "$PAYER" "$PAYEE" "$AMOUNT")"
    pass "transfer $id создан, сообщение лежит в топике"
    record="$(topic_records | grep "$id" | head -n 1)"
    [[ -n "$record" ]] || fail "не нашёл запись transferId=$id в топике"
    printf '%s\n' "$record" | produce_records
    pass "та же запись (тот же key + value) отправлена повторно"

    since="$(now_utc)"
    start_account_service
    wait_status "$id" COMPLETED
    wait_lag_zero

    assert_num_eq "$(balance "$PAYER")" "$(num_add "$a0" "-$AMOUNT")" "payer debited ровно один раз"
    assert_num_eq "$(balance_sum)" "$s0" "balance_sum unchanged"
    dups="$(docker compose logs account-service --since "$since" 2>/dev/null |
        grep "$id" | grep -c "already committed" || true)"
    assert_eq "$dups" 1 "дубль распознан дедупом (лог 'already committed')"
}

scenario_replay() {
    step "replay: сброс оффсетов группы $GROUP на начало"
    local a0 b0 s0 since dups
    a0="$(balance "$PAYER")"
    b0="$(balance "$PAYEE")"
    s0="$(balance_sum)"
    stop_account_service # reset работает только для неактивной группы

    scripts/kafka.sh reset-earliest
    info "lag после reset: $(group_lag)"

    since="$(now_utc)"
    start_account_service
    wait_lag_zero 120
    sleep 2

    assert_num_eq "$(balance "$PAYER")" "$a0" "payer не изменился"
    assert_num_eq "$(balance "$PAYEE")" "$b0" "payee не изменился"
    assert_num_eq "$(balance_sum)" "$s0" "balance_sum unchanged"
    dups="$(docker compose logs account-service --since "$since" 2>/dev/null |
        grep -c "already committed" || true)"
    pass "переиграно и отсечено дедупом: $dups сообщений"
}

# Known gap Day 1: маркер ProcessedTransfer откатывается вместе с бизнес-отказом, поэтому при replay
# ранее FAILED-перевод исполняется заново, если денег стало достаточно. Сценарий ДОЛЖЕН воспроизвести
# gap (exit 0); если gap не воспроизвёлся — exit 1 (значит, поведение изменилось и ожидание устарело).
scenario_failed_replay() {
    step "failed-replay: воспроизвести known gap Day 1"
    local poor rich id after
    poor="$(create_account "failed-replay-poor-$(date +%s)" 0)"
    rich="$(create_account "failed-replay-rich-$(date +%s)" 0)"
    id="$(create_transfer "$poor" "$rich" 1)"
    wait_status "$id" FAILED
    deposit "$poor" 1
    info "плательщик пополнен на 1 — теперь денег на перевод $id хватает"

    stop_account_service
    scripts/kafka.sh reset-earliest >/dev/null
    start_account_service
    wait_lag_zero 120
    sleep 2

    after="$(balance "$poor")"
    assert_number "$after" "баланс плательщика после replay"
    assert_eq "$(transfer_status "$id")" FAILED "статус в transfer-service остался FAILED (гвард F4)"
    assert_num_eq "$after" 0 "gap воспроизведён: при replay деньги ушли по FAILED-переводу"
}

ALL=(up happy message durability duplicate replay)
scenarios=("$@")
[[ ${#scenarios[@]} -gt 0 ]] || scenarios=("${ALL[@]}")

for s in "${scenarios[@]}"; do
    fn="scenario_${s//-/_}"
    [[ "$s" == up ]] || ensure_accounts
    declare -F "$fn" >/dev/null || fail "неизвестный сценарий: $s (см. шапку скрипта)"
    "$fn"
done

step "готово: ${scenarios[*]}"
