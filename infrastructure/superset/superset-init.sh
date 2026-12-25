#!/bin/bash
set -e

# Create or migrate the metadata database (SQLite in /app/superset_home)
superset db upgrade

# Create the admin user. Fails harmlessly if the user already exists.
superset fab create-admin \
    --username "$SUPERSET_ADMIN_USERNAME" \
    --firstname Admin \
    --lastname User \
    --email admin@example.com \
    --password "$SUPERSET_ADMIN_PASSWORD" || true

# Default roles and permissions
superset init

exec /usr/bin/run-server.sh
