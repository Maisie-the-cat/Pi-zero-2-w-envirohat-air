# Enviro+ Air HAT Sensor Logger for Raspberry Pi Zero 2 W

Version 1.2.0. A Python logger that reads a Pimoroni Enviro+ Air HAT on a
Raspberry Pi Zero 2 W (the board this repository is named for) and stores the
readings in MySQL/MariaDB, with optional Prometheus metrics and Grafana
visualisation.

> **Pi Zero W (original) compatibility:** the logger itself is plain Python
> and should run on an original Pi Zero W, but that board is single-core
> ARMv6 with 512 MB RAM. Expect slow package installs (some wheels are not
> published for ARMv6 and build from source), and running MariaDB + Grafana +
> Prometheus on the same Zero W is likely to swap and wear the SD card. On a
> Zero W, prefer pointing `DB_HOST` at another machine (see
> [Moving the stack off the Pi](#moving-grafana-prometheus-and-mariadb-off-the-pi))
> and keep the default small pool/batch settings. The Zero 2 W (quad-core,
> still 512 MB) is the tested target.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Hardware Requirements](#hardware-requirements)
- [Software Requirements](#software-requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Temperature Compensation](#temperature-compensation)
- [Failure Policy and Shutdown](#failure-policy-and-shutdown)
- [Async Mode](#async-mode)
- [Prometheus Metrics](#prometheus-metrics)
- [Grafana Dashboard Setup](#grafana-dashboard-setup)
- [Database Schema, Retention and Rollup](#database-schema-retention-and-rollup)
- [Moving Grafana, Prometheus and MariaDB off the Pi](#moving-grafana-prometheus-and-mariadb-off-the-pi)
- [Testing and CI](#testing-and-ci)
- [Security Notes](#security-notes)
- [Troubleshooting](#troubleshooting)
- [Project Structure](#project-structure)
- [Contributing](#contributing)
- [License](#license)

## Overview

Each cycle the logger reads the BME280 (temperature, pressure, humidity), the
gas sensor (oxidising, reducing, NH3), the light sensor, the PMS5003
particulate sensor (PM1, PM2.5, PM10) and the Pi CPU temperature, stamps the
reading with the **UTC time it was taken**, and batch-inserts it into the
`sensor_readings` table. A sensor that fails or is not sampled that cycle
records `NULL` for its fields — never a fake `0.0` — so averages are not
poisoned. Grafana can then chart the database, and an optional loopback-only
Prometheus endpoint exposes logger health and current values.

## Features

- Periodic readings (default every 60 s) on a monotonic schedule, so a slow
  cycle does not make the interval drift.
- Per-reading UTC timestamps, preserved through batching and outages.
- Batched, parameterised inserts; a partial batch is flushed once its oldest
  reading is `BATCH_MAX_AGE_SECONDS` old (default 300 s).
- Bounded in-memory queue during database outages (`MAX_QUEUED_READINGS`,
  default 1000, drop-oldest) with exponential backoff and jitter on retries.
- Per-sensor failure isolation: NaN/inf and out-of-range values become
  `NULL`, one dead sensor does not lose the rest of the reading.
- Optional PMS5003 sampling interval (fan/laser life) and BME280
  CPU-temperature compensation for HAT self-heating (on by default,
  factor 2.25), with humidity corrected to match.
- Optional Prometheus metrics on `127.0.0.1` only, including health and
  last-successful-reading gauges.
- Optional async mode (default off; see [Async Mode](#async-mode) for what it
  does and does not do).
- Rotating file log plus console log; graceful shutdown that flushes the
  pending batch.
- Daily rollup table (`sensor_daily_stats`) and optional retention pruning.

## Hardware Requirements

- Raspberry Pi Zero 2 W (see the Zero W caveat above)
- Pimoroni Enviro+ Air HAT (with PMS5003 particulate sensor)
- microSD card, 16 GB+ recommended, decent quality — the database and logs
  write to it continuously
- Power supply 5 V / 2.5 A recommended

## Software Requirements

- Raspberry Pi OS (64-bit recommended on the Zero 2 W) with I2C and SPI enabled
- Python 3.10+
- MySQL/MariaDB server (on the Pi or another machine)
- Optional: Grafana, Prometheus

## Installation

```bash
sudo apt-get update && sudo apt-get upgrade
sudo apt-get install python3 python3-pip python3-venv mariadb-server
sudo mysql_secure_installation   # if MariaDB runs on this Pi

git clone https://github.com/Maisie-the-cat/Pi-zero-2-w-envirohat-air.git
cd Pi-zero-2-w-envirohat-air

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt -r requirements-hardware.txt
```

`requirements.txt` is hardware-free (database, metrics, config) so it also
installs in CI; the Enviro+/Pi-only libraries are in
`requirements-hardware.txt` and are only needed on the Pi. Test dependencies
are in `requirements-dev.txt`.

Then either run the guided setup:

```bash
chmod +x setup.sh && ./setup.sh
```

or configure manually: copy `.env.example` to `.env`, set a real
`DB_PASSWORD`, create the database/user, and import the authoritative schema
as a database administrator:

```bash
cp .env.example .env && chmod 600 .env
mysql -u root -p < connectDB.sql
```

The logger's runtime database user only needs `SELECT, INSERT, UPDATE,
DELETE` on `sensor_data.*` (see the commented grants at the bottom of
`connectDB.sql`); it does not need `CREATE`/`ALTER` in normal operation.
Grafana can be installed with `./Grafana.sh` — read the
[Grafana warning](#grafana-dashboard-setup) before exposing it.

## Configuration

All configuration is via environment variables (`.env` file, or the systemd
`EnvironmentFile`). Invalid values — a non-positive interval/batch/pool, an
out-of-range port, a misspelled boolean such as `USE_ASYNC=ture` — raise
`ValueError` at startup instead of being silently replaced with a default, so
a typo fails loudly rather than running with settings you did not ask for.
Booleans accept `1/true/yes/on` and `0/false/no/off` (case-insensitive).

| Variable | Default | Meaning / validation |
|----------|---------|----------------------|
| `DB_HOST` | `localhost` | MySQL/MariaDB host. Required, non-empty. |
| `DB_PORT` | `3306` | MySQL/MariaDB port, 1–65535. Honoured in the connection config. |
| `DB_USER` | `sensor_user` | Database user. Required, non-empty. |
| `DB_PASSWORD` | *(empty)* | Database password. Avoid `${` and newlines (python-dotenv interpolation). |
| `DB_NAME` | `sensor_data` | Database name. Required, non-empty. |
| `CONNECTION_POOL_SIZE` | `2` | Connection pool size, ≥ 1. Small on purpose: one process on a Pi Zero. |
| `CONNECTION_POOL_NAME` | `sensor_pool` | Pool name. |
| `DB_RETRY_ATTEMPTS` | `5` | Database connect/insert retry attempts (backoff with jitter between them). |
| `DB_RETRY_DELAY` | `5` | Base retry delay in seconds; doubles each attempt, plus jitter. |
| `READING_INTERVAL` | `60` | Seconds between readings, ≥ 1. Scheduled monotonically. |
| `BATCH_SIZE` | `5` | Readings per insert batch, ≥ 1. |
| `BATCH_MAX_AGE_SECONDS` | `300` | Flush a partial batch once its oldest reading is this old. `0` disables age-based flushing. |
| `MAX_QUEUED_READINGS` | `1000` | Max readings held in memory while the DB is unreachable; beyond this the oldest are dropped (counted/logged). `0` = no explicit cap (not recommended). Negative is invalid. |
| `PMS_READING_INTERVAL_SECONDS` | *(blank)* | How often to sample the PMS5003. Blank/`0` = every reading; e.g. `300` samples particulates every 5 minutes (NULL in between) to extend fan/laser life. |
| `PMS_TIMEOUT_SECONDS` | `5` | PMS5003 read timeout in seconds. |
| `SENSOR_RETRY_ATTEMPTS` | `3` | Sensor initialisation retry attempts. |
| `RETRY_DELAY_SECONDS` | `10` | Delay between sensor retry attempts / after unexpected loop errors. |
| `CPU_TEMP_COMPENSATION_FACTOR` | `2.25` | Divisor for CPU-temperature compensation of the BME280: `corrected = raw − (smoothed_cpu − raw) / factor`. `0` or blank disables. See [Temperature Compensation](#temperature-compensation). |
| `CPU_TEMP_SMOOTHING_WINDOW` | `5` | Moving-average window (samples, 1–60) for the CPU temperature used in compensation. `1` disables smoothing. |
| `TEMP_COMPENSATION_FACTOR` | `0.0` | **Deprecated** fixed offset in °C, subtracted after CPU compensation. Leave at `0.0`; do not normally use both. |
| `RETENTION_DAYS` | `0` | Delete raw readings older than this many days. `0` = keep forever (default). See [retention](#database-schema-retention-and-rollup). |
| `USE_ASYNC` | `false` | Async mode. Default off; see [Async Mode](#async-mode). |
| `ENABLE_PROMETHEUS` | `false` | Enable the Prometheus metrics endpoint (loopback only). |
| `PROMETHEUS_PORT` | `8000` | Metrics port, 1–65535, bound to `127.0.0.1`. If the bind fails, metrics are disabled and logged — the port is never silently changed. |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL`. Batch-insert detail is logged at `DEBUG`. |
| `LOG_FILE` | `sensor_logger.log` | Rotating log file path. |
| `LOG_TO_FILE` | *(see note)* | Write logs to the rotating file. Default: on if `LOG_FILE` is set (`.env.example` sets both), otherwise off, to avoid duplicating the systemd journal. |
| `LOG_TO_CONSOLE` | *(see note)* | Write logs to the console/stderr (the journal under systemd). Default: on unless file logging is on; set explicitly to have both. |
| `LOG_MAX_BYTES` | `5242880` | Rotate the log file at this size (5 MB). |
| `LOG_BACKUP_COUNT` | `3` | Rotated log files to keep. |
| `DB_CONNECTION_TIMEOUT_SECONDS` | `10` | Database connection timeout, 1–60. Advanced. |
| `PROMETHEUS_BIND_ADDRESS` | `127.0.0.1` | Metrics bind address. Leave on loopback; the endpoint has no authentication. Advanced. |
| `SHUTDOWN_FLUSH_TIMEOUT_SECONDS` | `20` | Time budget for flushing the pending batch on shutdown, 1–29 (must stay under the systemd stop timeout). Advanced. |
| `ASYNC_EXECUTOR_WORKERS` | `2` | Thread-pool size in async mode, 1–4. Advanced. |

Never commit `.env`; it is already in `.gitignore`.

## Usage

```bash
source venv/bin/activate
python3 logger.py                                  # sync mode, defaults
ENABLE_PROMETHEUS=true python3 logger.py            # + metrics on 127.0.0.1:8000
USE_ASYNC=true python3 logger.py                   # async mode (see below)
```

### Running as a service (recommended)

Use the supplied `sensor-logger.service` unit (adjust user/paths if yours
differ), put the environment in `/etc/sensor-logger.env`, then:

```bash
sudo cp sensor-logger.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now sensor-logger.service
systemctl status sensor-logger.service
journalctl -u sensor-logger.service -f
```

Under systemd the console log already lands in the journal, so the unit turns
file logging off to avoid writing everything twice.

## Temperature Compensation

The Enviro+ HAT sits directly on the Pi, so the BME280 is warmed by the
CPU and reads several degrees above room temperature. The logger
compensates using the CPU temperature (read from
`/sys/class/thermal/thermal_zone0/temp`, the same value stored in
`cpu_temp`):

```
corrected = raw - (smoothed_cpu_temp - raw) / CPU_TEMP_COMPENSATION_FACTOR
```

This is the approach in Pimoroni's Enviro+ examples. Details:

- **Default factor 2.25.** Larger factor = smaller correction. `0` or a
  blank value disables compensation; the factor must otherwise be
  between 0.5 and 20 or startup fails naming the variable.
- **Smoothing:** the CPU temperature is averaged over the last
  `CPU_TEMP_SMOOTHING_WINDOW` samples (default 5; about 5 minutes at a
  60 s interval) so CPU load spikes do not jitter the corrected value.
  `1` disables smoothing.
- **Humidity** is measured at the raw (warm) temperature, so it is
  re-expressed at the corrected temperature using the Magnus formula
  (actual vapour pressure is unchanged; cooler air means higher
  relative humidity), clamped to 0–100 %. The stored `temperature` and
  `humidity`, Grafana and the Prometheus gauges therefore all agree.
- **CPU temperature unavailable** (read failure, stored as `NULL`): that
  reading's temperature and humidity are stored raw and uncompensated —
  never compensated against a stale or fabricated CPU temperature.
- The raw BME280 temperature is not stored in the database, but is
  exposed as the `sensor_temperature_raw_celsius` Prometheus gauge;
  `sensor_temperature_celsius` is the compensated value.
- The old `TEMP_COMPENSATION_FACTOR` fixed offset still works
  (subtracted after CPU compensation) but is deprecated. Do not
  normally use both.
- **Existing rows are uncompensated** (or fixed-offset compensated), so
  expect a step change in temperature and humidity when you upgrade.
  That discontinuity is real: the old values were biased warm/dry.

### Calibrating the factor

The default is a starting point, not a guarantee — case, airflow and
CPU load all change the coupling. To calibrate:

1. Put a reference thermometer next to the Pi (same height, out of
   direct sun/draughts) and let everything settle for at least
   30 minutes at a typical CPU load.
2. Note the reference temperature, the raw temperature
   (`sensor_temperature_raw_celsius`, or temporarily set
   `CPU_TEMP_COMPENSATION_FACTOR=0`) and the CPU temperature.
3. Solve for the factor:
   `factor = (cpu_temp - raw) / (raw - reference)`.
   Example: CPU 45 °C, raw 25 °C, reference 21 °C gives
   `20 / 4 = 5.0` — a much smaller correction than the default, as
   happens with good airflow or a heatsink/fan.
4. Set `CPU_TEMP_COMPENSATION_FACTOR` to that value, restart, and
   re-check over a day against the reference at different CPU loads.
   Adjust in small steps; if the corrected value tracks CPU load, the
   factor is too small (over-correcting).

## Failure Policy and Shutdown

- **Sensor failure:** each sensor is read in isolation. A failed, missing,
  NaN/inf or out-of-range value is stored as `NULL`; the rest of the reading
  is kept. PMS5003 and CPU-temperature failures are `NULL`, never `0.0`.
- **Database outage:** readings keep being taken and queued in memory, each
  with its original UTC timestamp, and inserts retry with exponential
  backoff plus jitter. The queue is bounded by `MAX_QUEUED_READINGS`
  (default 1000 ≈ 16 hours at a 60 s interval); when it fills, the **oldest**
  queued readings are dropped and the drop is logged/counted. Memory use is
  therefore bounded, but a long enough outage does lose the oldest data —
  that is the deliberate trade-off on a 512 MB Pi.
- **Health:** `sensor_logger_health` goes to 0 on failures and recovers to 1
  on the next successful reading/insert; `sensor_last_success_timestamp_seconds`
  shows when the last good reading happened, which is the better alert signal.
- **Prometheus bind failure:** metrics are disabled for that run and the
  failure is logged. The logger never silently moves to a different port, so
  a scrape target either works at the configured port or is visibly down.
- **Shutdown:** SIGTERM/SIGINT only set the stop flag (no database I/O inside
  the signal handler). The main loop then exits and the pending batch is
  flushed — awaited in async mode — before connections close. A reading taken
  but not yet batched is therefore written on a clean stop; it is only lost
  on power loss / `SIGKILL`.

## Async Mode

`USE_ASYNC=false` is the default and the recommended setting on a Pi Zero.

What async mode actually does: the same sequential cycle — read sensors, then
store, then sleep — but the blocking sensor and database calls run in a
thread-pool executor (`run_in_executor`) so the event loop itself is not
blocked while they run, and the shutdown flush is awaited.

What it does **not** do: it does not read sensors concurrently (the Enviro+
libraries are synchronous and share I2C/SPI buses), and it does not make a
single reading cycle faster. It can help only if database latency is high
(e.g. MariaDB on another machine over a slow link) and you want the loop to
stay responsive during inserts; on a Pi Zero with a local database it adds
threads and complexity for no throughput gain. If in doubt, leave it off.

## Prometheus Metrics

Enable with `ENABLE_PROMETHEUS=true`. The endpoint binds **`127.0.0.1` only**
on `PROMETHEUS_PORT` (default 8000). Do not open it in a firewall: scrape it
from a Prometheus running on the Pi, or reach it from your workstation over an
SSH tunnel:

```bash
ssh -L 8000:127.0.0.1:8000 pi@your-pi
curl http://localhost:8000/metrics
```

| Metric | Type | Description |
|--------|------|-------------|
| `sensor_logger_info` | Info | Version (1.2.0) and mode flags |
| `sensor_logger_health` | Gauge | 1 = healthy, 0 = unhealthy; recovers on success |
| `sensor_last_success_timestamp_seconds` | Gauge | Unix time of the last successful reading |
| `sensor_readings_total` | Counter | Reading cycles attempted (once per cycle) |
| `sensor_readings_dropped_total` | Counter | Readings dropped when the bounded outage queue overflowed |
| `sensor_readings_success_total` | Counter | Successful reading cycles (once per reading) |
| `sensor_readings_failed_total` | Counter | Failed reading cycles |
| `db_inserts_total` | Counter | Rows inserted |
| `db_inserts_failed_total` | Counter | Rows in failed insert batches |
| `db_connection_retries_total` | Counter | Database connection retries |
| `sensor_temperature_celsius` (compensated), `sensor_temperature_raw_celsius` (raw BME280), `sensor_pressure_hpa`, `sensor_humidity_percent`, `sensor_light_lux`, `sensor_gas_oxidising`, `sensor_gas_reducing`, `sensor_gas_nh3`, `sensor_pm1_ugm3`, `sensor_pm25_ugm3`, `sensor_pm10_ugm3`, `sensor_cpu_temperature_celsius` | Gauge | Current sensor values (not updated for a `NULL` field) |

Scrape config (Prometheus on the Pi):

```yaml
scrape_configs:
  - job_name: 'sensor_logger'
    static_configs:
      - targets: ['localhost:8000']
    scrape_interval: 15s
```

Example queries:

```promql
up{job="sensor_logger"}
sensor_temperature_celsius
# Reading success rate: successes over all attempted cycles
# (all three counters increment once per cycle).
rate(sensor_readings_success_total[5m]) / rate(sensor_readings_total[5m])
rate(db_inserts_total[5m])
# Seconds since the last good reading — a good alert condition:
time() - sensor_last_success_timestamp_seconds
```

## Grafana Dashboard Setup

> **⚠️ Change the default Grafana password immediately.** A fresh Grafana
> install accepts `admin` / `admin` and prompts for a new password on first
> login — set a strong one, and do not leave the default in place. Also
> restrict who can reach Grafana at all: it listens on port 3000 on all
> interfaces by default, so keep it on your LAN only (never port-forward it
> to the internet), or bind/tunnel it like the metrics endpoint:
> `ssh -L 3000:127.0.0.1:3000 pi@your-pi`, then open
> `http://localhost:3000`. Anyone who can reach the login page can try the
> well-known default credentials.

1. Open Grafana (via tunnel or LAN), log in, and change the admin password.
2. Add a MySQL data source: host `localhost:3306` (or wherever MariaDB
   runs), database `sensor_data`, the logger's read user. Prefer a dedicated
   read-only Grafana user (`SELECT` only) over reusing the logger's user.
3. **Timezone:** timestamps are stored in **UTC** in a `DATETIME` column that
   carries no timezone. Tell Grafana to interpret them as UTC and convert for
   display: set the dashboard/profile time zone to your local zone for
   display, and if your MySQL data source offers a timezone/session setting,
   set it to UTC (`+00:00`) so values are not shifted twice. If charts look
   offset by exactly your UTC offset, this setting is the cause.
4. Optionally add a Prometheus data source pointing at
   `http://localhost:8000` (wherever Prometheus runs; the logger endpoint
   itself is loopback-only on the Pi).
5. Create panels, e.g.:

```sql
SELECT timestamp, temperature FROM sensor_readings
WHERE timestamp >= UTC_TIMESTAMP() - INTERVAL 24 HOUR
ORDER BY timestamp;
```

```sql
SELECT date, avg_temperature, avg_humidity, avg_pm25
FROM sensor_daily_stats ORDER BY date;
```

## Database Schema, Retention and Rollup

`connectDB.sql` is the authoritative schema; the table the logger creates on
first run matches it, and a test asserts the two agree.

### `sensor_readings`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `BIGINT UNSIGNED` | Auto-increment primary key |
| `timestamp` | `DATETIME NOT NULL` | **UTC** time the reading was taken; the table's only index (`idx_sensor_readings_timestamp`) |
| `temperature` | `FLOAT NULL` | °C, CPU-compensated (raw value is not stored; see `sensor_temperature_raw_celsius` gauge) |
| `pressure` | `FLOAT NULL` | hPa |
| `humidity` | `FLOAT NULL` | % RH, re-expressed at the compensated temperature |
| `light` | `FLOAT NULL` | lux |
| `oxidised` | `FLOAT NULL` | Gas resistance |
| `reduced` | `FLOAT NULL` | Gas resistance |
| `nh3` | `FLOAT NULL` | Gas resistance |
| `pm1` / `pm25` / `pm10` | `FLOAT NULL` | µg/m³; `NULL` when the PMS5003 was not sampled or failed |
| `cpu_temp` | `FLOAT NULL` | Pi CPU °C; `NULL` if unreadable |

Measurement columns are nullable on purpose: `NULL` means "no data", whereas
`0.0` would be a plausible-looking measurement that poisons averages. The
timestamp is the only index — dashboards query by time, and extra indexes
would slow every insert on the Pi; add one only if `EXPLAIN` on a real query
shows it is needed. Upgrading a pre-1.2.0 table whose measurement columns are
`NOT NULL`: run the commented migration at the bottom of `connectDB.sql`
once, as admin (`CREATE TABLE IF NOT EXISTS` does not alter existing tables).

### Daily rollup

`sensor_daily_stats` holds one row per UTC day (avg/min/max temperature,
humidity, pressure; avg/max PM2.5; reading count), filled by the
`rollup_sensor_daily_stats` procedure in `connectDB.sql`:

```sql
CALL rollup_sensor_daily_stats(NULL);          -- yesterday (UTC)
CALL rollup_sensor_daily_stats('2026-12-11');  -- a specific UTC date
```

It is safe to re-run for a date. Schedule it after midnight UTC via cron or
the optional MariaDB `EVENT` at the bottom of `connectDB.sql`. `AVG`/`MIN`/
`MAX` ignore `NULL`s, so partially-missing days still summarise correctly.

### Retention / downsampling

Default `RETENTION_DAYS=0` keeps raw readings forever: at a 60 s interval
that is ~1,440 rows/day (~525k/year), which MariaDB handles comfortably, and
the timestamp index keeps recent-row queries fast. If SD-card space matters,
set `RETENTION_DAYS=N` to delete raw rows older than N days — but make sure
the daily rollup runs first, so long-term history survives in
`sensor_daily_stats` (one small row per day) after the raw rows are pruned.
That rollup-then-prune combination is the downsampling path; there is no
separate hourly table.

## Moving Grafana, Prometheus and MariaDB off the Pi

The Pi Zero 2 W has 512 MB RAM and an SD card; it only really needs to run
the logger. Running MariaDB, Grafana and Prometheus on the same board works
for a light setup, but moving them to a NAS, mini-PC or another Pi is a
supported and often better option:

- **MariaDB elsewhere:** set `DB_HOST`/`DB_PORT` to that machine, create the
  database/user there (allow the Pi's host in the grant), and import
  `connectDB.sql` there. The bounded queue covers network/database outages,
  dropping oldest readings only after `MAX_QUEUED_READINGS` accumulate.
- **Grafana elsewhere:** point its MySQL data source at the database host.
  This also removes the temptation to expose Grafana from the Pi.
- **Prometheus elsewhere:** the metrics endpoint is loopback-only by design,
  so a remote Prometheus cannot scrape it directly. Options: run a small
  Prometheus (or a scrape agent) on the Pi and remote-write/federate, or
  tunnel. Do not "fix" this by opening port 8000 to the network — the
  endpoint has no authentication.

Benefits: less SD-card wear, more RAM headroom for the logger, and dashboards
stay up when the Pi reboots.

## Testing and CI

Unit tests need no MySQL, no Pi hardware and no network: hardware libraries
are stubbed in `tests/conftest.py` and the database is mocked.

```bash
python3 -m venv venv
./venv/bin/pip install -r requirements-dev.txt
PYTHON=./venv/bin/python ./tests/run_tests.sh
# or, with the venv activated:
./tests/run_tests.sh            # extra args pass through, e.g. -k queue -q
python3 -m pytest tests/ -q
```

`run_tests.sh` never installs anything; if dependencies are missing it says
so and prints the install commands. Coverage includes config validation,
sensor-failure handling, per-reading timestamps, the bounded queue, shutdown
flushing, health recovery, and schema consistency between `logger.py` and
`connectDB.sql`.

GitHub Actions (`.github/workflows/ci.yml`) installs
`requirements.txt` + `requirements-dev.txt` and runs the unit suite on
pushes and pull requests; the security workflows (Bandit, `pip-audit`,
Gitleaks) run alongside it. Live behaviour — real sensors, a real MariaDB, systemd — still
needs a smoke test on the Pi itself; the unit suite deliberately cannot
cover it.

## Security Notes

- Prometheus metrics bind to `127.0.0.1` only and have no authentication;
  reach them via SSH tunnel or a local Prometheus, never a firewall opening.
- Change Grafana's default `admin`/`admin` password immediately and restrict
  access to port 3000 (LAN only or SSH tunnel; never port-forward).
- The logger never installs packages at runtime; missing sensor libraries
  fail startup with a clear error.
- Dependencies are pinned exactly in `requirements*.txt`; GitHub Actions are
  pinned to commit SHAs.
- Keep `.env` out of version control and `chmod 600` it; the database
  runtime user gets only `SELECT, INSERT, UPDATE, DELETE`.

## Troubleshooting

1. **Sensor not detected** — reseat the HAT; enable I2C and SPI in
   `sudo raspi-config`; check `sudo i2cdetect -y 1`.
2. **Startup exits with a `ValueError` about configuration** — a variable in
   `.env` is invalid (typo'd boolean, out-of-range port, non-positive
   interval/batch/pool). The message names the variable; fix it rather than
   expecting a silent default.
3. **Database connection errors** — check MariaDB is running
   (`systemctl status mariadb`), `DB_HOST`/`DB_PORT`/credentials, and that
   the user is granted from the Pi's host if the DB is remote. Readings queue
   (bounded, drop-oldest) while the DB is down; check the log for drops.
4. **Prometheus not accessible** — is `ENABLE_PROMETHEUS=true`? Is something
   already on the port (`ss -tulnp | grep 8000`)? A bind failure disables
   metrics for that run (logged) instead of moving ports. Remember it is
   loopback-only: use an SSH tunnel from another machine.
5. **Grafana charts offset by hours** — timestamps are UTC; see the Grafana
   timezone step above.
6. **Temperature reads high or low** — CPU/HAT self-heating. Compensation
   is on by default (`CPU_TEMP_COMPENSATION_FACTOR=2.25`); calibrate the
   factor against a reference thermometer (see
   [Temperature Compensation](#temperature-compensation)), and/or improve
   airflow. Compare `sensor_temperature_raw_celsius` with
   `sensor_temperature_celsius` in Prometheus to see the correction.
7. **Particulates are `NULL` most of the time** — expected if
   `PMS_READING_INTERVAL_SECONDS` is set larger than `READING_INTERVAL`.
8. **Import errors** — activate the venv and reinstall:
   `pip install -r requirements.txt -r requirements-hardware.txt`
   (hardware file only on the Pi).
9. **Permission errors** — the service user needs write access to the log
   file directory (or set `LOG_TO_FILE=false` under systemd).

Logs: `sensor_logger.log` (rotated, 3 × 5 MB by default),
`journalctl -u sensor-logger.service`, MariaDB's error log. Set
`LOG_LEVEL=DEBUG` for batch-insert detail.

## Project Structure

```
Pi-zero-2-w-envirohat-air/
├── logger.py                  # Main sensor logger (version 1.2.0)
├── connectDB.sql              # Authoritative schema, daily rollup, retention notes
├── setup.sh                   # Guided install (database, user, service)
├── Grafana.sh                 # Grafana installation script
├── sensor-logger.service      # systemd unit template
├── requirements.txt           # Runtime deps (hardware-free; installs in CI)
├── requirements-hardware.txt  # Enviro+/Pi-only sensor libraries
├── requirements-dev.txt       # Test dependencies (pytest + runtime deps)
├── .env.example               # Every configuration variable, with defaults
├── tests/
│   ├── conftest.py            # Hardware stubs, env isolation, fixtures
│   ├── test_config.py         # Config validation, binding, import side effects
│   ├── test_database.py       # Mocked DB writes, schema consistency
│   ├── test_regressions.py    # Timestamps, queue, sensor failure, shutdown
│   └── run_tests.sh           # Test runner (installs nothing)
├── .github/workflows/         # CI: tests + security scans
├── Readme.md                  # This documentation
├── CHANGES.md                 # Changelog
├── LICENSE                    # GPLv3
└── .gitignore
```

## Contributing

Contributions are welcome; please open a pull request. Run
`./tests/run_tests.sh` before submitting, and keep `connectDB.sql`,
`logger.py`, `.env.example` and this README in agreement when you change
schema or configuration — tests check some of that consistency for you.

## License

GPLv3 — see [LICENSE](LICENSE).

## Acknowledgments

Pimoroni (Enviro+ Air HAT), Raspberry Pi Foundation, MariaDB, Grafana and
Prometheus communities.
