#!/bin/sh
set -eu

echo "Applying database migrations..."
alembic upgrade head

echo "Starting HTTP API..."
log_level=$(printf '%s' "${LOG_LEVEL:-INFO}" | tr '[:upper:]' '[:lower:]')
exec uvicorn payment_service.api.main:app \
    --host 0.0.0.0 \
    --port 8000 \
    --log-level "$log_level" \
    --proxy-headers \
    --forwarded-allow-ips="${FORWARDED_ALLOW_IPS:-127.0.0.1}"
