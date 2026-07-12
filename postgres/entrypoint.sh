#!/bin/sh
set -eu

ready_file=/tmp/payment-postgres-ready
rm -f "$ready_file"

# Preserve the image's normal behaviour for maintenance commands. The Compose
# service itself always starts with `postgres`.
if [ "${1:-}" != "postgres" ]; then
    exec /usr/local/bin/docker-entrypoint.sh "$@"
fi

pgdata=${PGDATA:-/var/lib/postgresql/data}

# The official entrypoint correctly consumes POSTGRES_PASSWORD_FILE during
# first-time cluster initialisation, but exports the value and the final server
# inherits it. Let it complete initialisation once, stop that transient server,
# and then exec the long-lived server from this clean parent environment.
if [ ! -s "$pgdata/PG_VERSION" ]; then
    /usr/local/bin/docker-entrypoint.sh "$@" &
    bootstrap_pid=$!

    forward_signal() {
        if kill -0 "$bootstrap_pid" 2>/dev/null; then
            kill -TERM "$bootstrap_pid" 2>/dev/null || true
        fi
    }
    trap forward_signal INT TERM

    attempt=0
    while :; do
        if ! kill -0 "$bootstrap_pid" 2>/dev/null; then
            wait "$bootstrap_pid"
            echo >&2 "PostgreSQL initialisation process exited before the final server was ready"
            exit 1
        fi

        command_name=$(cat "/proc/$bootstrap_pid/comm" 2>/dev/null || true)
        if [ "$command_name" = "postgres" ] \
            && gosu postgres pg_isready -q \
                -U "${POSTGRES_USER:-postgres}" \
                -d "${POSTGRES_DB:-${POSTGRES_USER:-postgres}}"; then
            break
        fi

        attempt=$((attempt + 1))
        if [ "$attempt" -ge 120 ]; then
            echo >&2 "PostgreSQL initialisation did not finish before the timeout"
            forward_signal
            wait "$bootstrap_pid" || true
            exit 1
        fi
        sleep 1
    done

    kill -TERM "$bootstrap_pid"
    wait "$bootstrap_pid"
    trap - INT TERM
fi

# The healthcheck also waits for pg_isready, so touching the marker immediately
# before exec cannot expose a half-started database.
touch "$ready_file"
unset POSTGRES_PASSWORD POSTGRES_PASSWORD_FILE
exec gosu postgres "$@"
