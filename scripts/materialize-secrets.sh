#!/bin/sh
set -eu

env_file=${1:-.env}
target_dir=${2:-.secrets}

if [ ! -r "$env_file" ]; then
    echo >&2 "Environment file is not readable: $env_file"
    exit 1
fi

mkdir -p "$target_dir"

write_secret() {
    key=$1
    target=$2
    value=$(sed -n "s/^${key}=//p" "$env_file" | tail -n 1)
    if [ -z "$value" ]; then
        echo >&2 "Missing required secret $key in $env_file"
        exit 1
    fi
    printf '%s\n' "$value" > "$target_dir/$target"
    chmod 600 "$target_dir/$target" 2>/dev/null || true
}

write_secret API_KEY api_key
write_secret WEBHOOK_SIGNING_SECRET webhook_secret
write_secret POSTGRES_PASSWORD postgres_password
write_secret RABBITMQ_PASSWORD rabbitmq_password
