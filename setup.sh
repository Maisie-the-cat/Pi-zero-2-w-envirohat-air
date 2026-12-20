#!/bin/bash
set -euo pipefail

# Enviro+ Air HAT Sensor Logger Setup Script (version 1.3.0)
# Run this as the regular user who will run the logger (for example, pi),
# NOT as root / with sudo: files created here (venv, .env) must belong to
# that user. The script uses sudo itself for the steps that need it.
#
# Usage:
#   ./setup.sh                    # normal setup (apt-get update only)
#   ./setup.sh --upgrade-system   # also run a full apt-get upgrade
#   UPGRADE_SYSTEM=1 ./setup.sh   # same, via environment

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.env"
SCHEMA_FILE="$SCRIPT_DIR/connectDB.sql"
DB_NAME="sensor_data"
DB_HOST="localhost"
DB_PORT="3306"
UPGRADE_SYSTEM="${UPGRADE_SYSTEM:-0}"
# pip itself is pinned exactly (not "latest"): the installer that
# verifies every other package's hash should not be an unpinned,
# unverified download. 25.3 supports Python 3.10+, covering Raspberry
# Pi OS Bookworm (3.11) and newer. Bump deliberately, like any pin.
PIP_VERSION="25.3"

for arg in "$@"; do
    case "$arg" in
        --upgrade-system)
            UPGRADE_SYSTEM=1
            ;;
        -h|--help)
            echo "Usage: $0 [--upgrade-system]"
            echo "  --upgrade-system  also run 'apt-get upgrade' (off by default:"
            echo "                    a full upgrade is slow on a Pi and can change"
            echo "                    far more than this logger needs)"
            exit 0
            ;;
        *)
            echo "Error: unknown argument: $arg (try --help)" >&2
            exit 1
            ;;
    esac
done

# Refuse to run as root. Previously this only warned, and a root run left
# a root-owned venv/.env that the service user then could not read/write.
if [[ "$EUID" -eq 0 ]]; then
    echo "Error: do not run setup.sh as root or with sudo." >&2
    echo "Run it as the user who will run the logger, e.g.:" >&2
    echo "  ./setup.sh" >&2
    echo "It will ask for sudo itself where root is genuinely needed." >&2
    exit 1
fi
SERVICE_USER="$(id -un)"

cleanup_temp_files() {
    local f
    for f in "${ROOT_SQL_FILE:-}" "${CLIENT_CNF_FILE:-}" \
             "${SERVICE_TMP_FILE:-}" "${ENV_TMP_FILE:-}"; do
        if [[ -n "$f" && -f "$f" ]]; then
            rm -f -- "$f"
        fi
    done
}
trap cleanup_temp_files EXIT

# Write KEY='value' into a dotenv file, replacing any existing KEY= line.
# The value is single-quoted with embedded single quotes escaped as \',
# which python-dotenv reads back literally (spaces, #, $, ", \ and
# friends survive intact). Values are passed to Python as data via the
# environment, never interpolated into code or sed expressions.
# Known limitation: python-dotenv interpolates ${...} even inside single
# quotes, so validate_db_password rejects passwords containing '${'.
write_env_value() {
    local key="$1"
    local value="$2"
    local file="$3"
    local temp_file

    temp_file="$(mktemp "${file}.XXXXXX")"
    chmod 600 "$temp_file"

    DB_ENV_KEY="$key" DB_ENV_VALUE="$value" python3 - "$file" "$temp_file" <<'PY'
import os
import sys

source_path, target_path = sys.argv[1:]
key = os.environ["DB_ENV_KEY"]
value = os.environ["DB_ENV_VALUE"]

try:
    with open(source_path, "r", encoding="utf-8") as source:
        lines = source.readlines()
except FileNotFoundError:
    lines = []

escaped = value.replace("'", "\\'")
replacement = f"{key}='{escaped}'\n"
found = False
updated = []
for line in lines:
    if line.startswith(f"{key}="):
        if not found:
            updated.append(replacement)
            found = True
    else:
        updated.append(line)

if not found:
    if updated and not updated[-1].endswith("\n"):
        updated.append("\n")
    updated.append(replacement)

with open(target_path, "w", encoding="utf-8") as target:
    target.writelines(updated)
os.replace(target_path, source_path)
PY
}

validate_db_user() {
    local user="$1"
    if [[ ! "$user" =~ ^[A-Za-z0-9_]{1,32}$ ]]; then
        echo "Error: database username must contain only letters, numbers, and underscores (max 32 characters)." >&2
        exit 1
    fi
}

validate_db_password() {
    local password="$1"
    if [[ -z "$password" ]]; then
        echo "Error: database password must not be empty." >&2
        exit 1
    fi
    # shellcheck disable=SC2016  # the '${' pattern below is literal, by design
    case "$password" in
        CHANGE_ME|your_secure_password|password|changeme)
            echo "Error: '$password' is a placeholder, not a real password." >&2
            echo "Choose a unique password for the database user." >&2
            exit 1
            ;;
        *'${'*)
            echo "Error: password must not contain the sequence '\${'." >&2
            echo "python-dotenv would interpolate it in .env and corrupt the value." >&2
            exit 1
            ;;
    esac
    if [[ "${#password}" -lt 12 ]]; then
        echo "Warning: database password is shorter than 12 characters." >&2
    fi
}

# SQL string literals are escaped while NO_BACKSLASH_ESCAPES is active. This
# makes a single quote data rather than executable SQL, including in passwords.
escape_sql_literal() {
    printf '%s' "$1" | sed "s/'/''/g"
}

# Escape a value for a MySQL client option file ([client] section).
# Double-quoted, with backslash and double-quote escaped, so spaces, #,
# ; and other special characters in a password cannot break parsing or
# smuggle in extra options.
escape_cnf_value() {
    local value="$1"
    value="${value//\\/\\\\}"
    value="${value//\"/\\\"}"
    printf '"%s"' "$value"
}

# Run a SQL file (or stdin) as the database administrator.
# First actually test socket authentication with a real query: on a stock
# Raspberry Pi OS MariaDB install, root@localhost uses unix_socket auth, so
# 'sudo mysql' just works. The old script tested 'mysql --help', which
# succeeds even when login would fail, so its password fallback was dead
# code. If the socket test fails, fall back to prompting for root's
# password.
run_mysql_as_admin() {
    if sudo mysql -N -e 'SELECT 1' >/dev/null 2>&1; then
        sudo mysql
    else
        echo "Socket authentication as root did not work; prompting for the MySQL root password..."
        sudo mysql -u root -p
    fi
}

env_has_placeholder_password() {
    [[ -f "$ENV_FILE" ]] && grep -Eq "^DB_PASSWORD=['\"]?(CHANGE_ME|your_secure_password)['\"]?$" "$ENV_FILE"
}

echo "=========================================="
echo "Enviro+ Air HAT Sensor Logger Setup"
echo "=========================================="
echo "Installing for user: $SERVICE_USER"
echo

# Check if running on Raspberry Pi
if ! grep -q "Raspberry Pi" /proc/device-tree/model 2>/dev/null; then
    echo "Warning: This script is designed for Raspberry Pi."
    echo "Some features may not work on other systems."
    echo
fi

# Step 1: Update package lists (full upgrade is opt-in)
echo "Step 1: Updating package lists..."
sudo apt-get update -qq
if [[ "$UPGRADE_SYSTEM" == "1" ]]; then
    echo "Upgrading system packages (--upgrade-system / UPGRADE_SYSTEM=1)..."
    sudo apt-get upgrade -y
else
    echo "Skipping full system upgrade (pass --upgrade-system to include it)."
fi

# Step 2: Install dependencies
echo
echo "Step 2: Installing system dependencies..."
sudo apt-get install -y -qq python3 python3-pip python3-venv python3-dev

# Step 3: Create virtual environment (owned by the service user, since we
# refused to run as root)
echo
echo "Step 3: Creating Python virtual environment..."
if [[ ! -d "$SCRIPT_DIR/venv" ]]; then
    python3 -m venv "$SCRIPT_DIR/venv"
    echo "✓ Virtual environment created"
else
    echo "✓ Virtual environment already exists"
    if [[ ! -w "$SCRIPT_DIR/venv" ]]; then
        echo "Warning: $SCRIPT_DIR/venv is not writable by $SERVICE_USER." >&2
        echo "It may have been created by an earlier root run. Fix with:" >&2
        echo "  sudo chown -R $SERVICE_USER \"$SCRIPT_DIR/venv\"" >&2
    fi
fi

# Step 4: Install Python dependencies (runtime + Pi hardware libraries)
echo
echo "Step 4: Installing Python dependencies..."
# shellcheck disable=SC1091  # venv activate script is generated, not in repo
source "$SCRIPT_DIR/venv/bin/activate"
python -m pip install --upgrade --only-binary=:all: "pip==$PIP_VERSION" -q
# Runtime dependencies come from the hash-pinned lockfile with
# --require-hashes --only-binary, exactly as in CI: every wheel is
# verified against a reviewed hash and no package setup script runs.
# The lock also contains the test dependencies (pytest and friends,
# all pure Python) -- the cost of a single lock; they are harmless on
# the Pi and make ./tests/run_tests.sh work without another install.
# mysql-connector-python is the only platform-specific package; its
# lock entry carries hashes for many platform/Python combinations.
# If this Pi's architecture/Python has no matching wheel, fail loudly
# rather than silently falling back to an unverified install.
if ! python -m pip install --require-hashes --only-binary=:all: \
        -r "$SCRIPT_DIR/requirements-lock.txt" -q; then
    echo "Error: hash-verified runtime install from requirements-lock.txt failed." >&2
    echo "The lockfile may have no wheel for this architecture/Python version." >&2
    echo "Regenerate it on this machine (see the lockfile header) instead of" >&2
    echo "installing requirements.txt unverified." >&2
    exit 1
fi
if [[ -f "$SCRIPT_DIR/requirements-hardware.txt" ]]; then
    # Honest limitation: the hardware direct pins are exact, but this
    # install is NOT hash-verified and enviroplus's transitive
    # dependencies resolve unpinned -- several hardware packages build
    # from source on ARM, so no off-Pi hash lock exists for them yet
    # (see requirements-hardware.txt). --no-deps is not an option: it
    # would skip transitive libraries the HAT genuinely needs.
    echo "Warning: hardware dependencies are pinned but not hash-verified;" >&2
    echo "their transitive dependencies resolve at install time" >&2
    echo "(see requirements-hardware.txt for why, and the planned fix)." >&2
    python -m pip install -r "$SCRIPT_DIR/requirements-hardware.txt" -q
else
    echo "Warning: requirements-hardware.txt not found; sensor libraries not installed." >&2
fi

# Step 5: Create .env file
echo
echo "Step 5: Creating configuration file..."
if [[ ! -f "$ENV_FILE" ]]; then
    cp "$SCRIPT_DIR/.env.example" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    echo "✓ .env file created from .env.example"
    echo "  It still contains the placeholder DB_PASSWORD=CHANGE_ME, which"
    echo "  must be replaced (database setup below does this for you)."
else
    chmod 600 "$ENV_FILE"
    echo "✓ .env file already exists"
fi

# Step 6: Setup database
echo
echo "Step 6: Setting up database..."
read -r -p "Do you want to set up the MySQL database now? (y/N): " -n 1 setup_database
printf '\n'
if [[ "$setup_database" =~ ^[Yy]$ ]]; then
    if ! command -v mysql >/dev/null 2>&1; then
        echo "MySQL/MariaDB not found. Installing..."
        sudo apt-get install -y mariadb-server
        sudo mysql_secure_installation
    fi

    read -r -p "Enter database username [sensor_user]: " db_user
    db_user="${db_user:-sensor_user}"
    validate_db_user "$db_user"

    read -r -s -p "Enter database password: " db_pass
    printf '\n'
    read -r -s -p "Confirm database password: " db_pass_confirm
    printf '\n'

    if [[ "$db_pass" != "$db_pass_confirm" ]]; then
        echo "Error: Passwords do not match!" >&2
        exit 1
    fi
    validate_db_password "$db_pass"

    escaped_db_pass="$(escape_sql_literal "$db_pass")"
    ROOT_SQL_FILE="$(mktemp)"
    chmod 600 "$ROOT_SQL_FILE"

    # Keep credentials out of shell command arguments. The temporary SQL file
    # is mode 600 and is removed by the EXIT trap.
    #
    # Least privilege: the runtime user gets SELECT, INSERT, UPDATE, DELETE
    # only -- everything the logger, Grafana and the daily rollup need.
    # CREATE/INDEX/ALTER are setup-time privileges; the schema below is
    # imported as admin, so the runtime user never needs them. (If an older
    # install granted them, revoke manually -- see connectDB.sql.)
    cat > "$ROOT_SQL_FILE" <<SQL
SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES';
CREATE DATABASE IF NOT EXISTS \`$DB_NAME\`;
CREATE USER IF NOT EXISTS '$db_user'@'$DB_HOST' IDENTIFIED BY '$escaped_db_pass';
ALTER USER '$db_user'@'$DB_HOST' IDENTIFIED BY '$escaped_db_pass';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$DB_NAME\`.* TO '$db_user'@'$DB_HOST';
FLUSH PRIVILEGES;
SQL

    echo "Creating database and user (as database admin)..."
    run_mysql_as_admin < "$ROOT_SQL_FILE"

    # Update .env with safely quoted values (see write_env_value).
    write_env_value "DB_HOST" "$DB_HOST" "$ENV_FILE"
    write_env_value "DB_PORT" "$DB_PORT" "$ENV_FILE"
    write_env_value "DB_USER" "$db_user" "$ENV_FILE"
    write_env_value "DB_PASSWORD" "$db_pass" "$ENV_FILE"
    write_env_value "DB_NAME" "$DB_NAME" "$ENV_FILE"
    chmod 600 "$ENV_FILE"

    # Import the schema as admin: creating tables/procedures needs CREATE
    # privileges the runtime user deliberately does not have.
    echo "Importing database schema (as database admin)..."
    run_mysql_as_admin < "$SCHEMA_FILE"

    # Verify the runtime credentials actually work, without putting the
    # password in the mysql process arguments.
    CLIENT_CNF_FILE="$(mktemp)"
    chmod 600 "$CLIENT_CNF_FILE"
    {
        printf '[client]\n'
        printf 'host=%s\n' "$(escape_cnf_value "$DB_HOST")"
        printf 'port=%s\n' "$DB_PORT"
        printf 'user=%s\n' "$(escape_cnf_value "$db_user")"
        printf 'password=%s\n' "$(escape_cnf_value "$db_pass")"
        printf 'database=%s\n' "$(escape_cnf_value "$DB_NAME")"
    } > "$CLIENT_CNF_FILE"

    echo "Verifying runtime database login..."
    mysql --defaults-extra-file="$CLIENT_CNF_FILE" \
        -N -e 'SELECT COUNT(*) FROM sensor_readings' >/dev/null
    echo "✓ Database, schema and runtime login configured"
    unset db_pass db_pass_confirm escaped_db_pass
else
    echo "Skipping database setup. You can set it up manually later"
    echo "(see the header of connectDB.sql for the manual import + grants)."
fi

if env_has_placeholder_password; then
    echo
    echo "WARNING: $ENV_FILE still contains the placeholder DB_PASSWORD." >&2
    echo "The logger will not be able to connect until you set a real one." >&2
fi

# Step 7: Test sensor libraries AND hardware presence.
# Importing a library only proves the package installed; it says nothing
# about whether the HAT is attached or I2C/SPI/serial are enabled. Check
# both, and say plainly which part failed.
echo
echo "Step 7: Testing sensor libraries and hardware..."
# shellcheck disable=SC1091  # venv activate script is generated, not in repo
source "$SCRIPT_DIR/venv/bin/activate"
python -c "
import sys
failed = False
for name, import_stmt in [
    ('bme280', 'import bme280'),
    ('pms5003', 'import pms5003'),
    ('enviroplus', 'from enviroplus import gas, light'),
]:
    try:
        exec(import_stmt)
        print(f'✓ {name} imported successfully')
    except ImportError as e:
        failed = True
        print(f'✗ {name} import failed: {e}')
sys.exit(1 if failed else 0)
" || echo "Warning: some sensor libraries failed to import (see above)." >&2

hardware_missing=0
check_device() {
    local label="$1"
    shift
    local dev
    for dev in "$@"; do
        if [[ -e "$dev" ]]; then
            echo "✓ $label device present: $dev"
            return 0
        fi
    done
    echo "✗ $label device NOT found (looked for: $*)" >&2
    hardware_missing=1
    return 0
}
check_device "I2C (BME280/gas/light)" /dev/i2c-1
check_device "SPI (display/ADC)" /dev/spidev0.0 /dev/spidev0.1
check_device "GPIO" /dev/gpiomem /dev/gpiochip0
check_device "Serial (PMS5003)" /dev/serial0 /dev/ttyAMA0 /dev/ttyS0

user_groups=" $(id -nG) "
for group in i2c spi gpio; do
    if getent group "$group" >/dev/null 2>&1 && [[ "$user_groups" != *" $group "* ]]; then
        echo "Warning: $SERVICE_USER is not in the '$group' group; sensor access may fail." >&2
        echo "  Fix with: sudo usermod -aG $group $SERVICE_USER  (then log out/in)" >&2
    fi
done

if [[ "$hardware_missing" -ne 0 ]]; then
    echo
    echo "WARNING: sensor libraries may import fine, but hardware devices are" >&2
    echo "missing, so the logger will NOT be able to read the HAT yet." >&2
    echo "Check the HAT is seated, then enable the interfaces:" >&2
    echo "  sudo raspi-config   # Interface Options: enable I2C, SPI, and" >&2
    echo "                      # Serial Port (login shell OFF, hardware ON)" >&2
    echo "Reboot after changing interface settings, then re-run this check." >&2
fi

# Step 8: Setup systemd service (optional)
echo
echo "Step 8: Setting up systemd service (optional)..."
# Tracks what happened to /etc/sensor-logger.env for the final
# instructions: installed | kept-existing | not-installed.
SERVICE_ENV_STATE="not-installed"
read -r -p "Do you want to set up the sensor logger as a systemd service? (y/N): " -n 1 setup_service
printf '\n'
if [[ "$setup_service" =~ ^[Yy]$ ]]; then
    if env_has_placeholder_password; then
        echo "Error: $ENV_FILE still has the placeholder DB_PASSWORD." >&2
        echo "Set a real password first; refusing to install a service that" >&2
        echo "can only fail to connect." >&2
        exit 1
    fi

    # Rewrite User= and the placeholder checkout path in a temp copy.
    # Python string replacement, not sed, so paths containing &, | or
    # spaces cannot corrupt the unit.
    SERVICE_TMP_FILE="$(mktemp)"
    UNIT_SERVICE_USER="$SERVICE_USER" UNIT_SCRIPT_DIR="$SCRIPT_DIR" \
        python3 - "$SCRIPT_DIR/sensor-logger.service" "$SERVICE_TMP_FILE" <<'PY'
import os
import re
import sys

source_path, target_path = sys.argv[1:]
with open(source_path, "r", encoding="utf-8") as source:
    unit = source.read()
unit = unit.replace(
    "/home/pi/Pi-zero-2-w-envirohat-air", os.environ["UNIT_SCRIPT_DIR"]
)
unit = re.sub(
    r"^User=.*$",
    "User=" + os.environ["UNIT_SERVICE_USER"],
    unit,
    count=1,
    flags=re.MULTILINE,
)
with open(target_path, "w", encoding="utf-8") as target:
    target.write(unit)
PY
    sudo install -m 0644 "$SERVICE_TMP_FILE" /etc/systemd/system/sensor-logger.service

    # The systemd copy of the environment: console logging only, since the
    # journal already captures it (avoids double-logging to an SD-card file).
    # This copy is the drift risk: the service reads /etc/sensor-logger.env,
    # manual runs read the checkout .env, and editing one does not update
    # the other. So if an /etc copy already exists and differs from what
    # we would install, ask before overwriting it -- silently clobbering
    # hand-edited service settings (or silently keeping stale ones) are
    # both bad outcomes.
    ENV_TMP_FILE="$(mktemp)"
    chmod 600 "$ENV_TMP_FILE"
    cp "$ENV_FILE" "$ENV_TMP_FILE"
    write_env_value "LOG_TO_FILE" "false" "$ENV_TMP_FILE"
    write_env_value "LOG_TO_CONSOLE" "true" "$ENV_TMP_FILE"
    if sudo test -e /etc/sensor-logger.env \
            && ! sudo cmp -s "$ENV_TMP_FILE" /etc/sensor-logger.env; then
        echo "Warning: /etc/sensor-logger.env already exists and differs from"
        echo "$ENV_FILE (plus the service LOG_TO_* settings)."
        echo "The service reads the /etc copy, not the checkout .env."
        read -r -p "Overwrite /etc/sensor-logger.env with the checkout .env? (y/N): " -n 1 overwrite_env
        printf '\n'
        if [[ "$overwrite_env" =~ ^[Yy]$ ]]; then
            sudo install -m 0600 "$ENV_TMP_FILE" /etc/sensor-logger.env
            SERVICE_ENV_STATE="installed"
            echo "✓ /etc/sensor-logger.env updated from $ENV_FILE"
        else
            SERVICE_ENV_STATE="kept-existing"
            echo "Keeping existing /etc/sensor-logger.env unchanged." >&2
            echo "The service will keep using those values, which now differ" >&2
            echo "from $ENV_FILE. Reconcile them manually if that is not intended." >&2
        fi
    else
        sudo install -m 0600 "$ENV_TMP_FILE" /etc/sensor-logger.env
        SERVICE_ENV_STATE="installed"
    fi

    for group in i2c spi gpio; do
        if ! getent group "$group" >/dev/null 2>&1; then
            echo "Warning: group '$group' does not exist; systemd will refuse" >&2
            echo "to start the unit until you remove it from SupplementaryGroups" >&2
            echo "in /etc/systemd/system/sensor-logger.service." >&2
        fi
    done

    sudo systemctl daemon-reload
    sudo systemctl enable sensor-logger.service
    echo "✓ Systemd service set up (User=$SERVICE_USER, path=$SCRIPT_DIR)"
    echo "  Start with: sudo systemctl start sensor-logger.service"
    echo "  Check status: sudo systemctl status sensor-logger.service"
    echo "  View logs: journalctl -u sensor-logger.service -f"
else
    echo "Skipping systemd service setup."
fi

# Step 9: Final instructions
echo
echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo
echo "To start the logger manually:"
echo "  cd $SCRIPT_DIR"
echo "  source venv/bin/activate"
echo "  python logger.py"
echo
echo "Async mode and Prometheus are off by default; enable in .env with"
echo "USE_ASYNC=true / ENABLE_PROMETHEUS=true if you need them."
echo
# Env drift: two copies of the configuration exist and they do not sync
# themselves. Say so plainly, with the exact resync commands, whichever
# state Step 8 left things in.
case "$SERVICE_ENV_STATE" in
    installed)
        echo "Configuration note: manual runs read $ENV_FILE, but the systemd"
        echo "service reads /etc/sensor-logger.env (just installed from it,"
        echo "with LOG_TO_FILE=false / LOG_TO_CONSOLE=true for the journal)."
        ;;
    kept-existing)
        echo "Configuration note: manual runs read $ENV_FILE, but the systemd"
        echo "service reads the pre-existing /etc/sensor-logger.env you chose"
        echo "to keep. The two now differ; the service uses the /etc values."
        ;;
    *)
        echo "Configuration note: manual runs read $ENV_FILE. If you install"
        echo "the systemd service later, it will read /etc/sensor-logger.env"
        echo "instead -- a separate copy that does not track .env edits."
        ;;
esac
echo "Editing .env does NOT update the service. After changing .env,"
echo "either re-run ./setup.sh, or resync and restart manually:"
echo "  sudo install -m 0600 \"$ENV_FILE\" /etc/sensor-logger.env"
echo "  # then re-apply LOG_TO_FILE=false / LOG_TO_CONSOLE=true in the"
echo "  # /etc copy if you want journal-only logging, and:"
echo "  sudo systemctl restart sensor-logger.service"
echo
echo "To run tests (pytest is already installed from the lockfile):"
echo "  source venv/bin/activate"
echo "  ./tests/run_tests.sh"
echo
echo "For more information, see Readme.md"
echo
