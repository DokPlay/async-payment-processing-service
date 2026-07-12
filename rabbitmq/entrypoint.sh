#!/bin/sh
set -eu

secret_file=${RABBITMQ_PASSWORD_FILE:-/run/secrets/rabbitmq_password}
if [ ! -r "$secret_file" ]; then
    echo >&2 "RabbitMQ password secret is not readable: $secret_file"
    exit 1
fi

rabbitmq_password=$(cat "$secret_file")
if [ -z "$rabbitmq_password" ]; then
    echo >&2 "RabbitMQ password secret must not be empty"
    exit 1
fi

rabbitmq_user=${RABBITMQ_USER:-payments}
case "$rabbitmq_user" in
    ''|*[!A-Za-z0-9._-]*|guest)
        echo >&2 "RABBITMQ_USER must be a non-guest identifier using A-Z, a-z, 0-9, dot, underscore or dash"
        exit 1
        ;;
esac

retry_base_seconds=${RETRY_BASE_SECONDS:-2}
retry_base_ms=$(awk -v seconds="$retry_base_seconds" \
    'BEGIN { if (seconds <= 0) exit 1; printf "%d", seconds * 1000 }')
case "$retry_base_ms" in
    ''|*[!0-9]*)
        echo >&2 "RETRY_BASE_SECONDS must be a positive number"
        exit 1
        ;;
esac
if [ "$retry_base_ms" -lt 1 ]; then
    retry_base_ms=1
fi
retry_second_ms=$((retry_base_ms * 2))

delivery_limit=${RABBITMQ_DELIVERY_LIMIT:-20}
queue_max_length_bytes=${RABBITMQ_QUEUE_MAX_LENGTH_BYTES:-134217728}
dlq_max_length_bytes=${RABBITMQ_DLQ_MAX_LENGTH_BYTES:-536870912}
require_positive_integer() {
    value_name=$1
    value=$2
    case "$value" in
        ''|*[!0-9]*|0)
            echo >&2 "$value_name must be a positive integer"
            exit 1
            ;;
    esac
}
require_positive_integer RABBITMQ_DELIVERY_LIMIT "$delivery_limit"
require_positive_integer RABBITMQ_QUEUE_MAX_LENGTH_BYTES "$queue_max_length_bytes"
require_positive_integer RABBITMQ_DLQ_MAX_LENGTH_BYTES "$dlq_max_length_bytes"
rm -f /tmp/payment-policies-ready

# Start with RabbitMQ's loopback-only bootstrap guest account. The service is
# not healthy yet, so no application can connect before the file-backed user,
# permissions and policies have been installed.
/usr/local/bin/docker-entrypoint.sh rabbitmq-server &
server_pid=$!

cleanup() {
    if kill -0 "$server_pid" 2>/dev/null; then
        kill -TERM "$server_pid" 2>/dev/null || true
        wait "$server_pid" || true
    fi
}
trap cleanup EXIT
trap 'exit 143' INT TERM

attempt=0
until su-exec rabbitmq rabbitmq-diagnostics -q ping >/dev/null 2>&1; do
    if ! kill -0 "$server_pid" 2>/dev/null; then
        wait "$server_pid"
        exit $?
    fi
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 90 ]; then
        echo >&2 "RabbitMQ did not become ready before the policy timeout"
        exit 1
    fi
    sleep 1
done

# A node can answer diagnostics ping a moment before the Rabbit application is
# ready to serve rabbitmqctl commands. Wait for a real application query as
# well, otherwise a first boot on an empty volume can race list_users.
attempt=0
until su-exec rabbitmq rabbitmqctl list_users --quiet >/dev/null 2>&1; do
    if ! kill -0 "$server_pid" 2>/dev/null; then
        wait "$server_pid"
        exit $?
    fi
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 90 ]; then
        echo >&2 "RabbitMQ application did not become ready before the policy timeout"
        exit 1
    fi
    sleep 1
done

if su-exec rabbitmq rabbitmqctl list_users --quiet \
    | awk -v user="$rabbitmq_user" '$1 == user { found = 1 } END { exit !found }'; then
    su-exec rabbitmq rabbitmqctl change_password "$rabbitmq_user" "$rabbitmq_password"
else
    su-exec rabbitmq rabbitmqctl add_user "$rabbitmq_user" "$rabbitmq_password"
fi
su-exec rabbitmq rabbitmqctl set_permissions --vhost / "$rabbitmq_user" '.*' '.*' '.*'
su-exec rabbitmq rabbitmqctl set_user_tags "$rabbitmq_user" management
if su-exec rabbitmq rabbitmqctl list_users --quiet \
    | awk '$1 == "guest" { found = 1 } END { exit !found }'; then
    su-exec rabbitmq rabbitmqctl delete_user guest
fi
unset rabbitmq_password

# Policies are applied before the container can become healthy, therefore the
# consumer never races queue declaration against TTL/DLX configuration.
su-exec rabbitmq rabbitmqctl set_policy \
    payments-main-dlx '^payments\.new$' \
    "{\"dead-letter-exchange\":\"payments.dlx\",\"dead-letter-routing-key\":\"payments.dead\",\"dead-letter-strategy\":\"at-least-once\",\"overflow\":\"reject-publish\",\"delivery-limit\":$delivery_limit,\"max-length-bytes\":$queue_max_length_bytes}" \
    --vhost / --apply-to quorum_queues --priority 20
su-exec rabbitmq rabbitmqctl set_policy \
    payments-retry-1 '^payments\.retry\.1$' \
    "{\"message-ttl\":$retry_base_ms,\"dead-letter-exchange\":\"payments.events\",\"dead-letter-routing-key\":\"payments.new\",\"dead-letter-strategy\":\"at-least-once\",\"overflow\":\"reject-publish\",\"max-length-bytes\":$queue_max_length_bytes}" \
    --vhost / --apply-to quorum_queues --priority 20
su-exec rabbitmq rabbitmqctl set_policy \
    payments-retry-2 '^payments\.retry\.2$' \
    "{\"message-ttl\":$retry_second_ms,\"dead-letter-exchange\":\"payments.events\",\"dead-letter-routing-key\":\"payments.new\",\"dead-letter-strategy\":\"at-least-once\",\"overflow\":\"reject-publish\",\"max-length-bytes\":$queue_max_length_bytes}" \
    --vhost / --apply-to quorum_queues --priority 20
su-exec rabbitmq rabbitmqctl set_policy \
    payments-dlq-capacity '^payments\.dlq$' \
    "{\"overflow\":\"reject-publish\",\"max-length-bytes\":$dlq_max_length_bytes}" \
    --vhost / --apply-to quorum_queues --priority 20

touch /tmp/payment-policies-ready
wait "$server_pid"
