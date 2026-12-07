#!/usr/bin/env bash
set -Eeuo pipefail

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

pass() {
    printf 'PASS: %s\n' "$*"
}

trap 'fail "Unexpected error on line $LINENO"' ERR
cd "$(dirname "${BASH_SOURCE[0]}")/.."

for command in curl jq uuidgen docker; do
    command -v "$command" >/dev/null || fail "Required command missing: $command"
done

timeout_seconds=${E2E_TIMEOUT_SECONDS:-60}
[[ "$timeout_seconds" =~ ^[1-9][0-9]{0,3}$ ]] || fail "E2E_TIMEOUT_SECONDS must be between 1 and 9999"
uuid_pattern='^[[:xdigit:]]{8}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{12}$'

wait_for_health() {
    local service=$1 port=$2 deadline=$((SECONDS + timeout_seconds))
    while ((SECONDS < deadline)); do
        if curl --fail --silent --max-time 3 "http://127.0.0.1:$port/actuator/health" |
            jq -e '.status == "UP"' >/dev/null; then
            pass "$service health is UP"
            return
        fi
        sleep 1
    done
    fail "$service did not become healthy within ${timeout_seconds}s"
}

query_db() {
    local service=$1 user=$2 database=$3 sql=$4
    docker compose exec -T -e PGCONNECT_TIMEOUT=3 -e 'PGOPTIONS=-c statement_timeout=3000' "$service" \
        psql -X -v ON_ERROR_STOP=1 -At -U "$user" -d "$database" -c "$sql"
}

wait_for_health order-service 8080
wait_for_health notification-service 8081

customer_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
[[ "$customer_id" =~ $uuid_pattern ]] || fail "uuidgen did not return a customer UUID"
response=$(mktemp)
trap 'rm -f -- "$response"' EXIT

status=$(curl --silent --show-error --max-time 10 --output "$response" --write-out '%{http_code}' \
    -H 'Content-Type: application/json' --data "{\"customerId\":\"$customer_id\",\"totalAmount\":42.50}" \
    http://127.0.0.1:8080/api/v1/orders) || fail "Order creation request failed"
[[ "$status" == 201 ]] || fail "Expected HTTP 201, got $status. Response: $(cat "$response")"
order_id=$(jq -er '.id | strings' "$response") || fail "Order response has no ID"
[[ "$order_id" =~ $uuid_pattern ]] || fail "Order response ID is not a UUID"
pass "HTTP 201 created order $order_id for customer $customer_id"

order_count=$(query_db postgres orderflow orderflow "
    SELECT count(*) FROM orders WHERE id = '$order_id' AND customer_id = '$customer_id';
") || fail "Order database query failed"
[[ "$order_count" == 1 ]] || fail "Expected exactly one order row for $order_id, got $order_count"
pass "Order $order_id exists in the order database"

event_id=''
deadline=$((SECONDS + timeout_seconds))
while ((SECONDS < deadline)); do
    event_id=$(query_db postgres orderflow orderflow "
        SELECT id FROM outbox_events WHERE aggregate_id = '$order_id'
          AND event_type = 'OrderCreated' AND topic = 'orders.created.v1'
          AND published_at IS NOT NULL;
    ") || fail "Outbox query failed"
    if [[ -n "$event_id" ]]; then
        [[ "$event_id" =~ $uuid_pattern ]] || fail "Expected one published outbox event for $order_id"
        break
    fi
    sleep 1
done
[[ -n "$event_id" ]] || fail "Outbox event for $order_id was not marked published within ${timeout_seconds}s"
pass "Outbox event $event_id is marked published"

deadline=$((SECONDS + timeout_seconds))
while ((SECONDS < deadline)); do
    notification_counts=$(query_db notification-postgres notification notifications "
        SELECT count(*), count(*) FILTER (WHERE order_id = '$order_id' AND customer_id = '$customer_id')
        FROM notifications WHERE event_id = '$event_id';
    ") || fail "Notification database query failed"
    case "$notification_counts" in
        '1|1')
            pass "Exactly one matching notification exists for event $event_id"
            pass "End-to-end smoke test"
            exit 0
            ;;
        '0|0') sleep 1 ;;
        *) fail "Unexpected notification counts (total|matching) for event $event_id: $notification_counts" ;;
    esac
done
fail "Notification for event $event_id did not appear within ${timeout_seconds}s"
