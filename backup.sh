#!/bin/bash
set -euo pipefail
# Backup sensor_data with mysqldump. Reads DB_* from .env beside this
# script (or $ENV_FILE); variables already exported in the environment
# take precedence over .env. Writes a gzipped dump to
# ${BACKUP_DIR:-<script dir>/backups}. Restore with:
#   gunzip -c backups/sensor_data-YYYYmmdd-HHMMSS.sql.gz | mysql -u root -p sensor_data
#
# The dump is written to a mktemp-created .partial file inside
# BACKUP_DIR (O_EXCL, mode 600: a pre-planted symlink at a predictable
# path is never followed) and hard-linked to its final name only after
# mysqldump succeeds, so a failed run never leaves a truncated file
# that looks like a real backup, and a same-second rerun gets a
# suffixed name instead of overwriting the previous backup.
#
# BACKUP_RETENTION_DAYS (default 30, 0 disables) prunes this
# database's older backups after a successful run, so scheduled
# backups do not accumulate without bound. A pruning failure warns
# but does not fail the backup that just succeeded.
#
# Point BACKUP_DIR at storage off the Pi's microSD card (USB drive,
# NAS mount, another machine): backups on the same card do not
# survive card failure. The script warns when BACKUP_DIR shares a
# filesystem with the script directory.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$SCRIPT_DIR/.env}"
# Snapshot exported values so they win over .env (sourcing .env would
# otherwise silently override e.g. a cron/systemd-provided DB_PASSWORD
# or BACKUP_DIR with stale file values).
declare -A _exported=()
for _var in DB_HOST DB_PORT DB_USER DB_PASSWORD DB_NAME \
        BACKUP_DIR BACKUP_RETENTION_DAYS; do
    if [[ -v "$_var" ]]; then
        _exported["$_var"]="${!_var}"
    fi
done
if [[ -f "$ENV_FILE" ]]; then
    set -a
    # shellcheck disable=SC1090  # operator-owned env file, by design
    source "$ENV_FILE"
    set +a
fi
for _var in "${!_exported[@]}"; do
    printf -v "$_var" '%s' "${_exported[$_var]}"
    export "${_var?}"  # indirect export of the named variable
done
unset _exported _var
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
# Values written to the mysqldump option file must not contain
# newlines: one would inject extra option-file lines (e.g. a second
# host/password) instead of being part of the value.
for _var in DB_HOST DB_PORT DB_USER DB_PASSWORD DB_NAME; do
    if [[ "${!_var}" == *$'\n'* || "${!_var}" == *$'\r'* ]]; then
        echo "Error: $_var must not contain a newline." >&2
        exit 1
    fi
done
unset _var
if ! [[ "$DB_PORT" =~ ^[0-9]+$ ]] || (( DB_PORT < 1 || DB_PORT > 65535 )); then
    echo "Error: DB_PORT must be an integer between 1 and 65535." >&2
    exit 1
fi
# DB_NAME becomes part of the backup filename and the pruning glob.
if [[ "$DB_NAME" == */* || "$DB_NAME" == *\\* || "$DB_NAME" == -* ]]; then
    echo "Error: DB_NAME must not contain a path separator or start with '-'." >&2
    exit 1
fi
mkdir -p "$BACKUP_DIR"
if [[ "$(stat -c %d "$BACKUP_DIR")" == "$(stat -c %d "$SCRIPT_DIR")" ]]; then
    echo "Warning: BACKUP_DIR ($BACKUP_DIR) is on the same filesystem as this script." >&2
    echo "Backups there will not survive microSD card failure; set BACKUP_DIR to off-card storage." >&2
fi
partial="$(mktemp "$BACKUP_DIR/.${DB_NAME}-backup.partial.XXXXXX")"
tmp_cnf="$(mktemp)"
chmod 600 "$tmp_cnf" "$partial"
cleanup() { rm -f -- "$tmp_cnf" "$partial"; }
trap cleanup EXIT
# Quote option-file values, escaping backslash and quote, so '#', ';'
# or spaces in a password are data, not option-file syntax.
_escape_cnf() {
    local value="$1"
    value="${value//\\/\\\\}"
    value="${value//\"/\\\"}"
    printf '"%s"' "$value"
}
{
    printf '[client]\n'
    printf 'host=%s\n' "$(_escape_cnf "$DB_HOST")"
    printf 'port=%s\n' "$DB_PORT"
    printf 'user=%s\n' "$(_escape_cnf "$DB_USER")"
    printf 'password=%s\n' "$(_escape_cnf "$DB_PASSWORD")"
} > "$tmp_cnf"
mysqldump --defaults-extra-file="$tmp_cnf" --single-transaction \
    --routines "$DB_NAME" | gzip > "$partial"
chmod 600 "$partial"
# Publish by hard link: atomic, and ln fails rather than following or
# replacing an existing file/symlink, so same-second collisions (and
# planted symlinks) get a suffixed name instead of clobbering.
base="${DB_NAME}-$(date -u +%Y%m%d-%H%M%S)"
out="$BACKUP_DIR/${base}.sql.gz"
suffix=1
while true; do
    if ln -- "$partial" "$out" 2>/dev/null; then
        rm -f -- "$partial"
        break
    fi
    if [[ ! -e "$out" && ! -L "$out" ]]; then
        # Hard links unsupported (e.g. FAT USB backup drive): fall
        # back to a no-clobber rename within the same directory.
        mv -n -- "$partial" "$out" 2>/dev/null || true
        if [[ ! -e "$partial" ]]; then
            break
        fi
        if [[ ! -e "$out" && ! -L "$out" ]]; then
            echo "Error: cannot create backup file $out" >&2
            exit 1
        fi
    fi
    suffix=$((suffix + 1))
    if (( suffix > 100 )); then
        echo "Error: cannot find an unused backup filename in $BACKUP_DIR" >&2
        exit 1
    fi
    out="$BACKUP_DIR/${base}-${suffix}.sql.gz"
done
echo "Backup written: $out"
if (( BACKUP_RETENTION_DAYS > 0 )); then
    # Only this database's backup files, only in BACKUP_DIR itself.
    # Pruning is housekeeping: warn on failure, never fail a backup
    # that has already succeeded.
    if ! find "$BACKUP_DIR" -maxdepth 1 -type f \
        -name "${DB_NAME}-*.sql.gz" \
        -mtime "+$BACKUP_RETENTION_DAYS" -print -delete |
        while IFS= read -r pruned; do
            echo "Pruned old backup: $pruned"
        done; then
        echo "Warning: pruning old backups in $BACKUP_DIR failed; the new backup is unaffected." >&2
    fi
fi
