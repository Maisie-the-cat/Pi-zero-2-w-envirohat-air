#!/bin/bash
set -euo pipefail
# Backup sensor_data with mysqldump. Reads DB_* from .env beside this
# script (or $ENV_FILE); writes a timestamped, gzipped dump to
# ${BACKUP_DIR:-./backups}. Restore with:
#   gunzip -c backups/sensor_data-YYYYmmdd-HHMMSS.sql.gz | mysql -u root -p sensor_data
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$SCRIPT_DIR/.env}"
BACKUP_DIR="${BACKUP_DIR:-$SCRIPT_DIR/backups}"
if [[ -f "$ENV_FILE" ]]; then
    set -a
    # shellcheck disable=SC1090  # operator-owned env file, by design
    source "$ENV_FILE"
    set +a
fi
: "${DB_HOST:=localhost}" "${DB_PORT:=3306}" "${DB_USER:=sensor_user}" "${DB_NAME:=sensor_data}"
if [[ -z "${DB_PASSWORD:-}" ]]; then
    echo "Error: DB_PASSWORD is not set (checked $ENV_FILE)." >&2
    exit 1
fi
mkdir -p "$BACKUP_DIR"
out="$BACKUP_DIR/${DB_NAME}-$(date -u +%Y%m%d-%H%M%S).sql.gz"
tmp_cnf="$(mktemp)"
chmod 600 "$tmp_cnf"
trap 'rm -f -- "$tmp_cnf"' EXIT
{
    printf '[client]\n'
    printf 'host=%s\n' "$DB_HOST"
    printf 'port=%s\n' "$DB_PORT"
    printf 'user=%s\n' "$DB_USER"
    printf 'password=%s\n' "$DB_PASSWORD"
} > "$tmp_cnf"
mysqldump --defaults-extra-file="$tmp_cnf" --single-transaction \
    --routines "$DB_NAME" | gzip > "$out"
chmod 600 "$out"
echo "Backup written: $out"
