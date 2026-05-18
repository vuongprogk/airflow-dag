#!/usr/bin/env bash
# entrypoint.sh — optional custom entrypoint
set -euo pipefail

# Fix SSH key permissions if mounted
if [ -f /home/airflow/.ssh/id_rsa ]; then
    chmod 600 /home/airflow/.ssh/id_rsa
    echo "[entrypoint] SSH key permissions set."
fi

exec "$@"
