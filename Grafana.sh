#!/bin/bash
set -euo pipefail

# Grafana Installation Script for Enviro+ Air HAT Sensor Logger (version 1.2.0)
#
# This script needs root for apt/systemd, so run it with sudo:
#   sudo ./Grafana.sh
# Everything project-owned (venv, .env) is created as the service user --
# $SUDO_USER, or $SERVICE_USER if set, or pi -- never as root, so the
# logger service can read/write its own files afterwards.
#
# Optional: pin the expected Grafana signing-key fingerprint. Get the
# fingerprint from Grafana's official documentation (not from this script)
# and pass it in; the install then fails if the downloaded key differs:
#   sudo GRAFANA_KEY_FINGERPRINT="<fingerprint from grafana.com docs>" ./Grafana.sh
# Without it, the fingerprint of the downloaded key is printed for you to
# compare against Grafana's documentation before trusting the repository.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APT_KEYRING="/etc/apt/keyrings/grafana.asc"
APT_SOURCE="/etc/apt/sources.list.d/grafana.list"
GRAFANA_KEY_URL="https://apt.grafana.com/gpg-full.key"
VENV_DIR="$SCRIPT_DIR/venv"
SERVICE_USER="${SERVICE_USER:-${SUDO_USER:-pi}}"

if [[ "$EUID" -ne 0 ]]; then
    echo "This script requires root privileges. Please run with sudo:" >&2
    echo "  sudo ./Grafana.sh" >&2
    exit 1
fi

if [[ "$SERVICE_USER" == "root" ]] || ! id "$SERVICE_USER" >/dev/null 2>&1; then
    echo "Error: service user '$SERVICE_USER' does not exist (or is root)." >&2
    echo "Run via sudo from the logger user's account, or set SERVICE_USER:" >&2
    echo "  sudo SERVICE_USER=<user> ./Grafana.sh" >&2
    exit 1
fi
SERVICE_HOME="$(getent passwd "$SERVICE_USER" | cut -d: -f6)"

# Run a command as the service user with that user's HOME (so pip caches
# and venv files are owned correctly, not dropped in /root).
run_as_service_user() {
    runuser -u "$SERVICE_USER" -- env HOME="$SERVICE_HOME" USER="$SERVICE_USER" "$@"
}

echo "=========================================="
echo "Grafana Installation Script"
echo "=========================================="
echo "Project files will be owned by: $SERVICE_USER"

# Prerequisites. Errors are deliberately not suppressed: if apt fails, you
# need to see why, not discover it three steps later.
printf '%s\n' "Updating package lists..."
apt-get update
printf '%s\n' "Installing prerequisites..."
apt-get install -y apt-transport-https ca-certificates wget gnupg python3 python3-venv
install -d -m 0755 /etc/apt/keyrings

# Download Grafana's signing key over HTTPS and show its fingerprint.
# The key is fetched fresh on every run so a rotated/revoked key is picked
# up; if the download fails but a keyring from a previous run exists, that
# keyring is reused with a loud warning.
tmp_key="$(mktemp)"
trap 'rm -f -- "$tmp_key"' EXIT
key_downloaded=0
printf '%s\n' "Downloading Grafana GPG key from $GRAFANA_KEY_URL ..."
if wget --https-only --max-redirect=0 --timeout=30 --tries=3 \
        --output-document="$tmp_key" "$GRAFANA_KEY_URL"; then
    key_downloaded=1
elif [[ -s "$APT_KEYRING" ]]; then
    printf '%s\n' "WARNING: could not download the Grafana key; reusing existing $APT_KEYRING." >&2
    cp "$APT_KEYRING" "$tmp_key"
else
    printf '%s\n' "Error: could not download the Grafana signing key and no keyring exists." >&2
    exit 1
fi

# Fingerprint(s) of the key material we are about to trust. A "full" key
# file can contain more than one key; list every primary fingerprint.
key_fingerprints="$(gpg --batch --show-keys --with-fingerprint --with-colons "$tmp_key" \
    | awk -F: '$1 == "fpr" { print $10 }')"
if [[ -z "$key_fingerprints" ]]; then
    printf '%s\n' "Error: downloaded file is not a readable OpenPGP key; refusing to install it." >&2
    exit 1
fi
printf '%s\n' "Grafana signing key fingerprint(s):"
while IFS= read -r fingerprint; do
    printf '  %s\n' "$fingerprint"
done <<< "$key_fingerprints"

if [[ -n "${GRAFANA_KEY_FINGERPRINT:-}" ]]; then
    expected="$(printf '%s' "$GRAFANA_KEY_FINGERPRINT" | tr -d '[:space:]' | tr '[:lower:]' '[:upper:]')"
    matched=0
    while IFS= read -r fingerprint; do
        actual="$(printf '%s' "$fingerprint" | tr -d '[:space:]' | tr '[:lower:]' '[:upper:]')"
        if [[ "$actual" == "$expected" ]]; then
            matched=1
        fi
    done <<< "$key_fingerprints"
    if [[ "$matched" -ne 1 ]]; then
        printf '%s\n' "Error: Grafana key fingerprint does not match GRAFANA_KEY_FINGERPRINT." >&2
        printf '%s\n' "Refusing to trust this key. Check Grafana's documentation for the" >&2
        printf '%s\n' "current fingerprint before retrying." >&2
        exit 1
    fi
    printf '%s\n' "✓ Key fingerprint matches GRAFANA_KEY_FINGERPRINT"
else
    printf '%s\n' "Compare the fingerprint above with Grafana's official documentation."
    printf '%s\n' "To enforce it on future runs:"
    printf '%s\n' "  sudo GRAFANA_KEY_FINGERPRINT=\"<fingerprint>\" ./Grafana.sh"
fi

if [[ "$key_downloaded" -eq 1 ]]; then
    install -m 0644 "$tmp_key" "$APT_KEYRING"
fi
rm -f -- "$tmp_key"
trap - EXIT

# APT verifies package signatures against this dedicated keyring.
printf 'deb [signed-by=%s] https://apt.grafana.com stable main\n' "$APT_KEYRING" \
    > "$APT_SOURCE"

printf '%s\n' "Updating package lists (with Grafana repository)..."
apt-get update

# Install Grafana. No 2>/dev/null here: install errors must be visible.
printf '%s\n' "Installing Grafana..."
apt-get install -y grafana

printf '%s\n' "Starting Grafana service..."
systemctl daemon-reload
systemctl start grafana-server
systemctl enable grafana-server

if systemctl is-active --quiet grafana-server; then
    printf '%s\n' "✓ Grafana service is running"
else
    printf '%s\n' "✗ Failed to start Grafana service" >&2
    printf '%s\n' "  Inspect with: journalctl -u grafana-server -e" >&2
    exit 1
fi

# Install the pinned Python dependencies in the project virtual
# environment, as the service user. If a previous (buggy) run left a
# root-owned venv behind, hand it over first.
printf '%s\n' "Installing Python dependencies as $SERVICE_USER..."
for req in requirements.txt requirements-hardware.txt; do
    if [[ ! -f "$SCRIPT_DIR/$req" ]]; then
        printf '%s\n' "$req is required for a pinned installation." >&2
        exit 1
    fi
done
if [[ -d "$VENV_DIR" && "$(stat -c %U "$VENV_DIR")" != "$SERVICE_USER" ]]; then
    printf '%s\n' "Fixing ownership of existing venv (was not owned by $SERVICE_USER)..."
    chown -R "$SERVICE_USER" "$VENV_DIR"
fi
if [[ ! -d "$VENV_DIR" ]]; then
    run_as_service_user python3 -m venv "$VENV_DIR"
fi
run_as_service_user "$VENV_DIR/bin/python" -m pip install --upgrade --only-binary=:all: pip -q
run_as_service_user "$VENV_DIR/bin/python" -m pip install \
    -r "$SCRIPT_DIR/requirements.txt" \
    -r "$SCRIPT_DIR/requirements-hardware.txt" -q

# Create .env from the example if needed, as the service user. The example
# contains DB_PASSWORD=CHANGE_ME, a placeholder setup.sh rejects and the
# logger cannot connect with -- it is not a usable password.
if [[ -f "$SCRIPT_DIR/.env.example" && ! -f "$SCRIPT_DIR/.env" ]]; then
    printf '%s\n' "Creating .env file from example (as $SERVICE_USER)..."
    run_as_service_user cp "$SCRIPT_DIR/.env.example" "$SCRIPT_DIR/.env"
    run_as_service_user chmod 600 "$SCRIPT_DIR/.env"
    printf '%s\n' "✓ .env file created. It contains the placeholder DB_PASSWORD=CHANGE_ME;"
    printf '%s\n' "  replace it with the real database password (or run ./setup.sh as"
    printf '%s\n' "  $SERVICE_USER, which sets it for you) before starting the logger."
elif [[ -f "$SCRIPT_DIR/.env" ]]; then
    # Repair ownership/permissions from any earlier root-owned copy.
    chown "$SERVICE_USER" "$SCRIPT_DIR/.env"
    chmod 600 "$SCRIPT_DIR/.env"
    if grep -Eq "^DB_PASSWORD=['\"]?(CHANGE_ME|your_secure_password)['\"]?$" "$SCRIPT_DIR/.env"; then
        printf '%s\n' "WARNING: $SCRIPT_DIR/.env still contains a placeholder DB_PASSWORD." >&2
        printf '%s\n' "Set a real password before starting the logger." >&2
    fi
fi

printf '%s\n' "Setting permissions..."
chmod +x "$SCRIPT_DIR/logger.py"

printf '%s\n' ""
printf '%s\n' "=========================================="
printf '%s\n' "Installation Complete!"
printf '%s\n' "=========================================="
printf '%s\n' ""
printf '%s\n' "Grafana is now installed and running. Set a unique admin password on first login."
printf '%s\n' "Grafana listens on port 3000; expose it only through HTTPS or a trusted local network."
printf '%s\n' ""
printf '%s\n' "Next steps (as $SERVICE_USER, not root):"
printf '%s\n' "1. Run ./setup.sh to configure the database, .env and the service"
printf '%s\n' "   (or edit .env manually and import connectDB.sql as DB admin)"
printf '%s\n' "2. Start the logger service: sudo systemctl start sensor-logger"
printf '%s\n' "3. Add MariaDB/MySQL as a Grafana data source (timestamps are UTC;"
printf '%s\n' "   set the dashboard timezone accordingly)"
printf '%s\n' ""
