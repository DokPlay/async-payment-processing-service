#!/bin/sh
set -eu

role="${1:-api}"
if [ "$#" -gt 0 ]; then
    shift
fi

case "$role" in
    api)
        exec /app/scripts/entrypoint-api.sh "$@"
        ;;
    migrate)
        exec /app/scripts/entrypoint-migrate.sh "$@"
        ;;
    consumer)
        exec python -m payment_service.worker "$@"
        ;;
    *)
        exec "$role" "$@"
        ;;
esac
