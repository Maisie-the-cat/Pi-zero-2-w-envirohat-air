#!/bin/bash
set -euo pipefail
# Backup sensor_data with mysqldump. Reads DB_* from .env beside this
# script (or $ENV_FILE); writes a timestamped, gzipped dump to
# ${BACKUP_DIR:-./backups}. Restore with:
#   gunzip -c backups/sensor_data-YYYYmmdd-HHMMSS.sql.gz | mysql -u root -p sensor_data
#
# The dump is written to a .partial file and renamed to its final name
# only after mysqldump succeeds, so a failed run never leaves a
# truncated file that looks like a real backup.
#
# BACKUP_RETENTION_DAYS (default 30, 0 disables) prunes this
# database's older backups after a successful run, so scheduled
# backups do not accumulate without bound.
#
# Point BACKUP_DIR at storage off the Pi's microSD card (USB drive,
# NAS mount, another machine): backups on the same card do not
# survive card failure. The script warns when BACKUP_DIR shares a
# filesystem with the script directory.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$SCRIPT_DIR/.env}"
if [[ -f "$ENV_FILE" ]]; then
    set -a
    # shellcheck disable=SC1090  # operator-owned env file, by design
    source "$ENV_FILE"
    set +a
fi
BACKUP_DIR="${BACKUP_DIR:-$SCRIPT_DIR/backups}"
BACKUP_RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-30}"
: "${DB_HOST:=localhost}" "${DB_PORT:=3306}" "${DB_USER:=sensor_user}" "${DB_NAME:=sensor_data}"
if [[ -z "${DB_PASSWORD:-}" ]]; then
    echo "Error: DB_PASSWORD is not set (checked $ENV_FILE)." >&2
    exit 1
fi
if ! [[ "$BACKUP_RETENTION_DAYS" =~ ^[0-9]+$ ]]; then
    echo "Error: BACKUP_RETENTION_DAYS must be a non-negative integer (got '$BACKUP_RETENTION_DAYS')." >&2
    exit 1
fi
mkdir -p "$BACKUP_DIR"
if [[ "$(stat -c %d "$BACKUP_DIR")" == "$(stat -c %d "$SCRIPT_DIR")" ]]; then
    echo "Warning: BACKUP_DIR ($BACKUP_DIR) is on the same filesystem as this script." >&2
    echo "Backups there will not survive microSD card failure; set BACKUP_DIR to off-card storage." >&2
fi
out="$BACKUP_DIR/${DB_NAME}-$(date -u +%Y%m%d-%H%M%S).sql.gz"
partial="$out.partial.$$"
tmp_cnf="$(mktemp)"
chmod 600 "$tmp_cnf"
cleanup() { rm -f -- "$tmp_cnf" "$partial"; }
trap cleanup EXIT
{
    printf '[client]\n'
    printf 'host=%s\n' "$DB_HOST"
    printf 'port=%s\n' "$DB_PORT"
    printf 'user=%s\n' "$DB_USER"
    printf 'password=%s\n' "$DB_PASSWORD"
} > "$tmp_cnf"
mysqldump --defaults-extra-file="$tmp_cnf" --single-transaction \
    --routines "$DB_NAME" | gzip > "$partial"
chmod 600 "$partial"
mv -- "$partial" "$out"
echo "Backup written: $out"
if (( BACKUP_RETENTION_DAYS > 0 )); then
    # Only this database's backup files, only in BACKUP_DIR itself.
    find "$BACKUP_DIR" -maxdepth 1 -type f \
        -name "${DB_NAME}-*.sql.gz" \
        -mtime "+$BACKUP_RETENTION_DAYS" -print -delete |
        while IFS= read -r pruned; do
            echo "Pruned old backup: $pruned"
        done
fi
