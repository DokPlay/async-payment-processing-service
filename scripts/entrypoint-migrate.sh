#!/bin/sh
set -eu

echo "Provisioning least-privilege runtime database roles..."
python /app/scripts/provision_database_roles.py prepare

echo "Applying database migrations with the owner role..."
alembic upgrade head

echo "Applying exact runtime database grants..."
python /app/scripts/provision_database_roles.py grant
