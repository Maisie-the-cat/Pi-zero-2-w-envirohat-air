#!/usr/bin/env python3
"""
Enviro+ Air HAT Data Logger for Raspberry Pi Zero W.

Logs sensor data to MySQL continuously, with optional async execution,
connection pooling, batching and Prometheus metrics.

Design notes (version 1.3.0)
----------------------------
* Timestamps are UTC. ``read_sensors()`` captures a timezone-aware
  ``datetime.now(timezone.utc)`` per reading and stores it in the reading
  dict under ``'timestamp'``. That exact value is inserted; MySQL
  ``DATETIME`` has no timezone, so the column holds UTC wall time.
  Grafana/dashboards must therefore treat ``timestamp`` as UTC.
* Importing this module has no side effects: it does not load ``.env``,
  open a log file, register Prometheus metrics or install signal handlers.
  Call ``load_config()``, ``configure_logging()`` and ``init_metrics()``
  explicitly (``main()`` and ``EnviroSensorLogger.run()`` do). For backward
  compatibility, module-level metric/config names (``HEALTH_CHECK``,
  ``READING_INTERVAL``, ...) are resolved lazily via ``__getattr__``.
* Failure policy: a missing sensor library or invalid configuration is
  fatal and exits clearly. A failing individual sensor yields ``None``
  (SQL ``NULL``) for its fields only; other fields are still recorded.
  If every field fails, no reading is recorded. Database failures keep
  readings in a bounded in-memory queue and retry with exponential
  backoff + jitter; beyond ``MAX_QUEUED_READINGS`` the oldest queued
  readings are dropped, logged and counted rather than growing memory
  without bound. No fabricated values (clamped boundaries, ``0.0`` for a
  failed PMS5003/CPU read) are ever stored.
* BME280 temperature is compensated for CPU/HAT self-heating by
  default: corrected = raw - (smoothed_cpu_temp - raw) /
  CPU_TEMP_COMPENSATION_FACTOR (default 2.25, the factor used in
  Pimoroni's Enviro+ examples; 0 or blank disables). Relative humidity
  is re-expressed at the corrected temperature (Magnus formula) so DB,
  Grafana and Prometheus all see consistent values. If the CPU
  temperature is unavailable the raw values are stored uncompensated.
  The old TEMP_COMPENSATION_FACTOR fixed offset still works but is
  deprecated; do not normally use both. Existing rows are
  uncompensated, so expect a step change at upgrade.
* Async mode is kept: sensor reads and DB work run in a bounded
  daemon-thread executor; the event loop only schedules. Shutdown sets
  a stop event from the signal handler and nothing else; loops notice
  it, flush once within one shared bounded budget
  (``SHUTDOWN_FLUSH_TIMEOUT_SECONDS``, default 20s, < systemd's 30s
  stop timeout; enforced inside DB setup/insert work, not just
  between retries) and close the pool exactly once. Daemon workers
  mean a wedged sensor/DB thread can never block process exit.
* The BME280/light/gas group shares the I2C bus and is read serially
  in one thread; the PMS5003 (serial) and CPU temperature (sysfs) run
  in parallel with it. A hung group yields NULLs, sets health to 0,
  and blocks systemd watchdog pings until its thread returns, so a
  wedged bus is restarted instead of pinging forever on the surviving
  sensors. READY=1 is sent only after sensor init and the first
  usable reading; pings then require recent reading success plus a
  fresh loop heartbeat or a bounded, progressing activity
  (maintenance/migration/DB work), so long reading intervals and long
  maintenance are not false-killed.
"""

import asyncio
import ipaddress
import json
import logging
import math
import os
import queue
import secrets
import signal
import socket
import sqlite3
import sys
import threading
import time
import uuid
from collections import deque
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time as dt_time, timedelta, timezone
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv

try:
    from sensor_spool import ReadingSpool
except ImportError:  # pragma: no cover - package-style import fallback
    from .sensor_spool import ReadingSpool  # type: ignore
from mysql.connector import Error, pooling
from prometheus_client import Counter, Gauge, Info, start_http_server

VERSION = "1.3.0"
__version__ = VERSION

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Defaults (single source; environment overrides are parsed in load_config)
# ---------------------------------------------------------------------------
DEFAULT_DB_HOST = "localhost"
DEFAULT_DB_PORT = 3306
DEFAULT_DB_USER = "sensor_user"
DEFAULT_DB_NAME = "sensor_data"
DEFAULT_READING_INTERVAL = 60  # seconds
DEFAULT_BATCH_SIZE = 5
DEFAULT_BATCH_MAX_AGE_SECONDS = 300  # 0 disables the age-based flush
DEFAULT_MAX_QUEUED_READINGS = 1000  # 0 means no explicit cap
DEFAULT_CONNECTION_POOL_SIZE = 1
DEFAULT_CONNECTION_POOL_NAME = "sensor_pool"
DEFAULT_DB_CONNECTION_TIMEOUT_SECONDS = 10
DEFAULT_DB_RETRY_ATTEMPTS = 5
DEFAULT_DB_RETRY_DELAY = 5  # seconds, base for exponential backoff
DEFAULT_PMS_TIMEOUT_SECONDS = 5
DEFAULT_SENSOR_RETRY_ATTEMPTS = 3  # sensor *initialisation* attempts
DEFAULT_RETRY_DELAY_SECONDS = 10  # delay between init attempts
DEFAULT_RETENTION_DAYS = 0  # 0 = keep raw readings forever
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_LOG_MAX_BYTES = 5242880  # 5MB
DEFAULT_LOG_BACKUP_COUNT = 3
DEFAULT_PROMETHEUS_PORT = 8000
DEFAULT_PROMETHEUS_BIND_ADDRESS = "127.0.0.1"
DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECONDS = 20
DEFAULT_ASYNC_EXECUTOR_WORKERS = 2
DEFAULT_DB_STATEMENT_TIMEOUT_SECONDS = 30
DEFAULT_SENSOR_READ_TIMEOUT_SECONDS = 10.0
DEFAULT_SPOOL_PATH = "sensor_spool.sqlite3"
DEFAULT_SPOOL_DEAD_LETTER_MAX = 1000
# systemd WatchdogSec is 180 in sensor-logger.service: ping at most
# every 30s, and only while the loop heartbeat / a bounded activity
# proves progress (see _watchdog_eligible).
WATCHDOG_PING_INTERVAL_SECONDS = 30.0
WATCHDOG_HEARTBEAT_STALE_SECONDS = 90.0
SCHEMA_VERSION = 2
PLACEHOLDER_DB_PASSWORDS = {
    "change_me", "your_secure_password", "password", "changeme",
}
# Deprecated fixed offset in degrees C (see CPU compensation below).
DEFAULT_TEMP_COMPENSATION_FACTOR = 0.0
# CPU-temperature compensation for BME280 self-heating:
#   corrected = raw - (smoothed_cpu_temp - raw) / factor
# 2.25 is the factor in Pimoroni's Enviro+ examples; calibrate against a
# reference thermometer. 0 (or blank) disables compensation.
DEFAULT_CPU_TEMP_COMPENSATION_FACTOR = 2.25
# Moving-average window (samples) for the CPU temperature used in the
# compensation, so CPU load spikes do not jitter the corrected value.
# 1 disables smoothing. At the default 60s interval, 5 samples span
# about 5 minutes.
DEFAULT_CPU_TEMP_SMOOTHING_WINDOW = 5

# Cap for exponential backoff so a long DB outage does not push retries
# hours into the future; the queue bound is what protects memory.
MAX_BACKOFF_SECONDS = 300.0
# Maintenance (daily rollup + retention) cadence.
MAINTENANCE_INTERVAL_SECONDS = 86400.0
MAINTENANCE_RETRY_SECONDS = 3600.0

MEASUREMENT_FIELDS = (
    "temperature", "pressure", "humidity", "light", "oxidised", "reduced",
    "nh3", "pm1", "pm25", "pm10", "cpu_temp",
)

# Sensor validation ranges. Values outside a range, NaN or infinite are
# rejected as None (NULL) for that field; they are never clamped to a
# fabricated boundary value.
SENSOR_RANGES = {
    "temperature": (-50, 100),    # °C
    "pressure": (800, 1100),      # hPa
    "humidity": (0, 100),         # %
    "light": (0, 100000),         # lux
    "oxidised": (0, 1000000),     # resistance
    "reduced": (0, 1000000),      # resistance
    "nh3": (0, 1000000),          # resistance
    "pm1": (0, 1000),             # µg/m³
    "pm25": (0, 1000),            # µg/m³
    "pm10": (0, 1000),           # µg/m³
    "cpu_temp": (0, 100),         # °C
}

# Authoritative schema. This must match connectDB.sql exactly: BIGINT
# UNSIGNED id, DATETIME NOT NULL timestamp (UTC wall time, always supplied
# explicitly by the logger; DEFAULT CURRENT_TIMESTAMP is only a fallback
# for other writers), NULLable measurement columns (missing sensor =
# NULL), and the timestamp index as the only secondary index.
CREATE_SENSOR_READINGS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    reading_uuid CHAR(36) NULL,
    timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    temperature FLOAT NULL,
    temperature_raw FLOAT NULL,
    pressure FLOAT NULL,
    humidity FLOAT NULL,
    humidity_raw FLOAT NULL,
    light FLOAT NULL,
    oxidised FLOAT NULL,
    reduced FLOAT NULL,
    nh3 FLOAT NULL,
    pm1 FLOAT NULL,
    pm25 FLOAT NULL,
    pm10 FLOAT NULL,
    cpu_temp FLOAT NULL,
    compensation_factor FLOAT NULL,
    calibration_version VARCHAR(64) NULL,
    PRIMARY KEY (id),
    UNIQUE INDEX uq_sensor_readings_reading_uuid (reading_uuid),
    INDEX idx_sensor_readings_timestamp (timestamp)
) ENGINE=InnoDB
"""

# Daily stats: averages/extremes for every measurement plus per-field
# non-NULL counts, so a dead sensor is visible in the summary itself.
_DAILY_FIELDS = (
    "temperature", "temperature_raw", "pressure", "humidity", "light",
    "oxidised", "reduced", "nh3", "pm1", "pm25", "pm10", "cpu_temp",
)
CREATE_SENSOR_DAILY_STATS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sensor_daily_stats (
    date DATE NOT NULL,
    avg_temperature FLOAT NULL,
    min_temperature FLOAT NULL,
    max_temperature FLOAT NULL,
    avg_temperature_raw FLOAT NULL,
    min_temperature_raw FLOAT NULL,
    max_temperature_raw FLOAT NULL,
    avg_pressure FLOAT NULL,
    min_pressure FLOAT NULL,
    max_pressure FLOAT NULL,
    avg_humidity FLOAT NULL,
    min_humidity FLOAT NULL,
    max_humidity FLOAT NULL,
    avg_light FLOAT NULL,
    min_light FLOAT NULL,
    max_light FLOAT NULL,
    avg_oxidised FLOAT NULL,
    min_oxidised FLOAT NULL,
    max_oxidised FLOAT NULL,
    avg_reduced FLOAT NULL,
    min_reduced FLOAT NULL,
    max_reduced FLOAT NULL,
    avg_nh3 FLOAT NULL,
    min_nh3 FLOAT NULL,
    max_nh3 FLOAT NULL,
    avg_pm1 FLOAT NULL,
    min_pm1 FLOAT NULL,
    max_pm1 FLOAT NULL,
    avg_pm25 FLOAT NULL,
    min_pm25 FLOAT NULL,
    max_pm25 FLOAT NULL,
    avg_pm10 FLOAT NULL,
    min_pm10 FLOAT NULL,
    max_pm10 FLOAT NULL,
    avg_cpu_temp FLOAT NULL,
    min_cpu_temp FLOAT NULL,
    max_cpu_temp FLOAT NULL,
    count_temperature INT UNSIGNED NOT NULL DEFAULT 0,
    count_temperature_raw INT UNSIGNED NOT NULL DEFAULT 0,
    count_pressure INT UNSIGNED NOT NULL DEFAULT 0,
    count_humidity INT UNSIGNED NOT NULL DEFAULT 0,
    count_light INT UNSIGNED NOT NULL DEFAULT 0,
    count_oxidised INT UNSIGNED NOT NULL DEFAULT 0,
    count_reduced INT UNSIGNED NOT NULL DEFAULT 0,
    count_nh3 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm1 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm25 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm10 INT UNSIGNED NOT NULL DEFAULT 0,
    count_cpu_temp INT UNSIGNED NOT NULL DEFAULT 0,
    reading_count INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (date)
) ENGINE=InnoDB
"""

CREATE_SCHEMA_VERSION_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sensor_schema_version (
    id TINYINT UNSIGNED NOT NULL,
    version INT UNSIGNED NOT NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB
"""

# Columns added by schema v2; used by the migration runner for existing
# installs whose CREATE TABLE IF NOT EXISTS is a no-op.
_READINGS_V2_COLUMNS = {
    "reading_uuid": "CHAR(36) NULL",
    "temperature_raw": "FLOAT NULL",
    "humidity_raw": "FLOAT NULL",
    "compensation_factor": "FLOAT NULL",
    "calibration_version": "VARCHAR(64) NULL",
}
_DAILY_V2_COLUMNS = {}
for _field in _DAILY_FIELDS:
    for _prefix in ("avg", "min", "max"):
        _DAILY_V2_COLUMNS[f"{_prefix}_{_field}"] = "FLOAT NULL"
    _DAILY_V2_COLUMNS[f"count_{_field}"] = "INT UNSIGNED NOT NULL DEFAULT 0"

# Idempotent insert: reading_uuid is generated once per reading and kept
# in the persistent spool, so an ambiguous commit (server committed, reply
# lost) retries as a no-op duplicate instead of a second row. The
# ON DUPLICATE KEY UPDATE id=id form works on MariaDB and MySQL 8
# (unlike the deprecated VALUES() function).
INSERT_READING_SQL = """
INSERT INTO sensor_readings
(reading_uuid, timestamp, temperature, temperature_raw, pressure,
 humidity, humidity_raw, light, oxidised, reduced, nh3,
 pm1, pm25, pm10, cpu_temp, compensation_factor, calibration_version)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE id = id
"""

def _rollup_sql():
    columns = ["date"]
    selects = ["DATE(timestamp)"]
    for field_name in _DAILY_FIELDS:
        for prefix, func in (("avg", "AVG"), ("min", "MIN"), ("max", "MAX")):
            columns.append(f"{prefix}_{field_name}")
            selects.append(f"{func}({field_name})")
    for field_name in _DAILY_FIELDS:
        columns.append(f"count_{field_name}")
        selects.append(f"COUNT({field_name})")
    columns.append("reading_count")
    selects.append("COUNT(*)")
    # REPLACE recomputes the whole day row; no foreign keys reference it,
    # and it avoids MySQL's deprecated VALUES() upsert syntax.
    # Identifiers come only from the fixed _DAILY_FIELDS tuple above;
    # values stay bound parameters. nosec B608
    return (
        "REPLACE INTO sensor_daily_stats (" + ", ".join(columns) + ") "  # nosec B608
        "SELECT " + ", ".join(selects) + " FROM sensor_readings "
        "WHERE timestamp >= %s AND timestamp < %s GROUP BY DATE(timestamp)"
    )


ROLLUP_DAILY_STATS_SQL = _rollup_sql()


class DatabaseConfigError(ValueError):
    """Raised when database (or other) configuration is invalid."""


class SensorInitializationError(RuntimeError):
    """Raised when sensor initialization fails (fatal: do not retry-loop)."""


class DatabaseConnectionError(RuntimeError):
    """Raised when a database connection cannot be obtained."""


# ---------------------------------------------------------------------------
# Environment parsing. Invalid values fail clearly with ValueError naming
# the variable; blank values are treated as unset.
# ---------------------------------------------------------------------------
def _raw_env(*names):
    for name in names:
        value = os.getenv(name)
        if value is not None and value.strip() != "":
            return name, value
    return names[0], None


def _get_int_env(name, default, minimum=None, maximum=None, aliases=()):
    """Parse an integer env var, range-validated. Raises ValueError."""
    found_name, raw = _raw_env(name, *aliases)
    if raw is None:
        return default
    try:
        value = int(raw.strip(), 10)
    except ValueError:
        raise ValueError(
            f"Environment variable {found_name}={raw!r} is not a valid integer"
        ) from None
    _validate_range(found_name, value, minimum, maximum)
    return value


def _get_float_env(name, default, minimum=None, maximum=None, aliases=()):
    """Parse a float env var, range-validated. Raises ValueError."""
    found_name, raw = _raw_env(name, *aliases)
    if raw is None:
        return default
    try:
        value = float(raw.strip())
    except ValueError:
        raise ValueError(
            f"Environment variable {found_name}={raw!r} is not a valid number"
        ) from None
    if not math.isfinite(value):
        raise ValueError(
            f"Environment variable {found_name}={raw!r} must be finite"
        )
    _validate_range(found_name, value, minimum, maximum)
    return value


def _get_bool_env(name, default=False):
    """Parse a boolean env var. Unrecognised values raise ValueError."""
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(
        f"Environment variable {name}={raw!r} is not a recognised boolean "
        "(use true/false, yes/no, on/off or 1/0)"
    )


def _validate_range(name, value, minimum, maximum):
    if minimum is not None and value < minimum:
        raise ValueError(
            f"Environment variable {name}={value} is below the minimum {minimum}"
        )
    if maximum is not None and value > maximum:
        raise ValueError(
            f"Environment variable {name}={value} exceeds the maximum {maximum}"
        )


# Every variable load_config() reads; used as a cache fingerprint so the
# config is parsed once per distinct environment (tests that change the
# environment get a fresh parse, production parses exactly once).
_CONFIG_ENV_VARS = (
    "DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME",
    "CONNECTION_POOL_SIZE", "CONNECTION_POOL_NAME",
    "DB_CONNECTION_TIMEOUT_SECONDS", "DB_RETRY_ATTEMPTS", "DB_RETRY_DELAY",
    "READING_INTERVAL", "BATCH_SIZE", "BATCH_MAX_AGE_SECONDS",
    "MAX_BATCH_AGE_SECONDS", "MAX_QUEUED_READINGS",
    "PMS_TIMEOUT_SECONDS", "PMS_READING_INTERVAL_SECONDS",
    "PMS_READING_INTERVAL", "PMS_INTERVAL_SECONDS", "PMS_READ_INTERVAL",
    "SENSOR_RETRY_ATTEMPTS", "RETRY_DELAY_SECONDS",
    "TEMP_COMPENSATION_FACTOR", "TEMPERATURE_COMPENSATION_FACTOR",
    "CPU_TEMP_COMPENSATION_FACTOR", "CPU_TEMPERATURE_COMPENSATION_FACTOR",
    "CPU_TEMP_SMOOTHING_WINDOW",
    "RETENTION_DAYS", "USE_ASYNC", "ENABLE_PROMETHEUS", "PROMETHEUS_PORT",
    "PROMETHEUS_BIND_ADDRESS", "LOG_LEVEL", "LOG_FILE", "LOG_TO_FILE",
    "LOG_TO_CONSOLE", "LOG_MAX_BYTES", "LOG_BACKUP_COUNT",
    "SHUTDOWN_FLUSH_TIMEOUT_SECONDS", "ASYNC_EXECUTOR_WORKERS",
    "DB_STATEMENT_TIMEOUT_SECONDS", "SENSOR_READ_TIMEOUT_SECONDS",
    "DB_SSL_MODE", "DB_SSL_CA", "DB_SSL_CERT", "DB_SSL_KEY",
    "PROMETHEUS_ALLOW_NON_LOOPBACK", "SPOOL_ENABLED", "SPOOL_PATH",
    "SPOOL_DEAD_LETTER_MAX",
    "CALIBRATION_VERSION", "ALTITUDE_METRES",
)


@dataclass(frozen=True)
class Config:
    """Parsed, validated configuration. Built once by load_config()."""

    db_host: str = DEFAULT_DB_HOST
    db_port: int = DEFAULT_DB_PORT
    db_user: str = DEFAULT_DB_USER
    db_password: str = field(default="", repr=False)
    db_name: str = DEFAULT_DB_NAME
    connection_pool_size: int = DEFAULT_CONNECTION_POOL_SIZE
    connection_pool_name: str = DEFAULT_CONNECTION_POOL_NAME
    db_connection_timeout_seconds: int = DEFAULT_DB_CONNECTION_TIMEOUT_SECONDS
    db_retry_attempts: int = DEFAULT_DB_RETRY_ATTEMPTS
    db_retry_delay: float = float(DEFAULT_DB_RETRY_DELAY)
    reading_interval: int = DEFAULT_READING_INTERVAL
    batch_size: int = DEFAULT_BATCH_SIZE
    batch_max_age_seconds: int = DEFAULT_BATCH_MAX_AGE_SECONDS
    max_queued_readings: int = DEFAULT_MAX_QUEUED_READINGS
    pms_timeout_seconds: float = float(DEFAULT_PMS_TIMEOUT_SECONDS)
    # 0 = sample the PMS5003 on every reading.
    pms_reading_interval_seconds: int = 0
    sensor_retry_attempts: int = DEFAULT_SENSOR_RETRY_ATTEMPTS
    retry_delay_seconds: float = float(DEFAULT_RETRY_DELAY_SECONDS)
    # Deprecated fixed offset, degrees C subtracted from the BME280
    # temperature after CPU compensation. Prefer
    # cpu_temp_compensation_factor; do not normally use both.
    temp_compensation_factor: float = DEFAULT_TEMP_COMPENSATION_FACTOR
    # Divisor for CPU-temperature compensation (see defaults above).
    # 0 disables compensation.
    cpu_temp_compensation_factor: float = (
        DEFAULT_CPU_TEMP_COMPENSATION_FACTOR
    )
    cpu_temp_smoothing_window: int = DEFAULT_CPU_TEMP_SMOOTHING_WINDOW
    retention_days: int = DEFAULT_RETENTION_DAYS
    use_async: bool = False
    enable_prometheus: bool = False
    prometheus_port: int = DEFAULT_PROMETHEUS_PORT
    prometheus_bind_address: str = DEFAULT_PROMETHEUS_BIND_ADDRESS
    log_level: str = DEFAULT_LOG_LEVEL
    log_file: str = None
    log_to_file: bool = False
    log_to_console: bool = True
    log_max_bytes: int = DEFAULT_LOG_MAX_BYTES
    log_backup_count: int = DEFAULT_LOG_BACKUP_COUNT
    shutdown_flush_timeout_seconds: float = float(
        DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECONDS
    )
    async_executor_workers: int = DEFAULT_ASYNC_EXECUTOR_WORKERS
    db_statement_timeout_seconds: int = DEFAULT_DB_STATEMENT_TIMEOUT_SECONDS
    sensor_read_timeout_seconds: float = DEFAULT_SENSOR_READ_TIMEOUT_SECONDS
    db_ssl_mode: str = "disabled"
    db_ssl_ca: str = None
    db_ssl_cert: str = None
    db_ssl_key: str = None
    prometheus_allow_non_loopback: bool = False
    spool_enabled: bool = True
    spool_path: str = DEFAULT_SPOOL_PATH
    spool_dead_letter_max: int = DEFAULT_SPOOL_DEAD_LETTER_MAX
    calibration_version: str = None
    altitude_metres: float = None

    @property
    def db_config(self):
        """mysql-connector pool kwargs, including the honoured DB_PORT and
        CONNECTION_POOL_NAME. read/write timeouts bound every statement so
        a wedged server cannot hang the logger (or shutdown) forever."""
        config = {
            "host": self.db_host,
            "port": self.db_port,
            "user": self.db_user,
            "password": self.db_password,
            "database": self.db_name,
            "pool_name": self.connection_pool_name,
            "pool_size": self.connection_pool_size,
            "pool_reset_session": True,
            "connection_timeout": self.db_connection_timeout_seconds,
            "read_timeout": self.db_statement_timeout_seconds,
            "write_timeout": self.db_statement_timeout_seconds,
        }
        if self.db_ssl_mode != "disabled":
            config["ssl_disabled"] = False
            if self.db_ssl_ca:
                config["ssl_ca"] = self.db_ssl_ca
            if self.db_ssl_cert:
                config["ssl_cert"] = self.db_ssl_cert
            if self.db_ssl_key:
                config["ssl_key"] = self.db_ssl_key
            config["ssl_verify_cert"] = self.db_ssl_mode in (
                "verify_ca", "verify_identity",
            )
            config["ssl_verify_identity"] = (
                self.db_ssl_mode == "verify_identity"
            )
        else:
            config["ssl_disabled"] = True
        return config

_config_cache = {"fingerprint": None, "config": None}
_config_lock = threading.Lock()


def load_config(force_reload=False):
    """Parse and validate configuration from the environment.

    Cached: repeated calls with an unchanged environment return the same
    Config object. Raises ValueError (DatabaseConfigError for DB fields)
    on any invalid value; callers should treat that as fatal.

    Note: this does not load a ``.env`` file. ``main()`` calls
    ``load_dotenv()`` first; library/test callers control their own
    environment.
    """
    fingerprint = tuple(os.getenv(name) for name in _CONFIG_ENV_VARS)
    with _config_lock:
        if (
            not force_reload
            and _config_cache["config"] is not None
            and _config_cache["fingerprint"] == fingerprint
        ):
            return _config_cache["config"]
        config = _parse_config()
        _config_cache["fingerprint"] = fingerprint
        _config_cache["config"] = config
        return config


def _get_cpu_temp_compensation_factor():
    """Parse CPU_TEMP_COMPENSATION_FACTOR.

    Unset -> default 2.25. Blank or 0 -> disabled (0.0). Otherwise the
    factor must be between 0.5 and 20: smaller values would apply an
    implausibly large correction, larger ones do almost nothing, and
    both usually mean a typo. Invalid values raise ValueError naming
    the variable, consistent with the other config parsing.
    """
    for name in ("CPU_TEMP_COMPENSATION_FACTOR",
                 "CPU_TEMPERATURE_COMPENSATION_FACTOR"):
        raw = os.getenv(name)
        if raw is not None:
            if raw.strip() == "":
                return 0.0  # explicitly blank = disabled
            break
    else:
        return DEFAULT_CPU_TEMP_COMPENSATION_FACTOR
    try:
        value = float(raw.strip())
    except ValueError:
        raise ValueError(
            f"Environment variable {name}={raw!r} is not a valid number"
        ) from None
    if not math.isfinite(value):
        raise ValueError(
            f"Environment variable {name}={raw!r} must be finite"
        )
    if value == 0:
        return 0.0
    if not 0.5 <= value <= 20.0:
        raise ValueError(
            f"Environment variable {name}={value} is out of range: "
            "use 0 (or blank) to disable CPU temperature compensation, "
            "or a factor between 0.5 and 20 (default 2.25)"
        )
    return value


def _saturation_vapour_pressure_hpa(temperature_c):
    """Saturation vapour pressure over water (Magnus formula), hPa."""
    return 6.112 * math.exp(
        (17.67 * temperature_c) / (temperature_c + 243.5)
    )


def compensate_temperature(raw_temperature, cpu_temperature, factor):
    """BME280 temperature corrected for CPU/HAT self-heating.

    corrected = raw - (cpu - raw) / factor, as in Pimoroni's Enviro+
    examples. Caller guarantees finite inputs and factor > 0.
    """
    return raw_temperature - (cpu_temperature - raw_temperature) / factor


def correct_humidity(humidity_percent, raw_temperature,
                     corrected_temperature):
    """Re-express relative humidity at the corrected temperature.

    The BME280 measures RH at its (self-heated) raw temperature. The
    actual vapour pressure is unchanged, so RH at the corrected
    temperature is RH_raw * es(raw) / es(corrected) with es from the
    Magnus formula. Cooling the temperature raises RH. Result is
    clamped to 0-100.
    """
    corrected = humidity_percent * (
        _saturation_vapour_pressure_hpa(raw_temperature)
        / _saturation_vapour_pressure_hpa(corrected_temperature)
    )
    return max(0.0, min(100.0, corrected))


def dew_point_celsius(temperature_c, humidity_percent):
    """Dew point (Magnus formula), or None for unusable inputs."""
    if humidity_percent is None or humidity_percent <= 0:
        return None
    alpha = math.log(humidity_percent / 100.0) + (
        17.67 * temperature_c / (temperature_c + 243.5)
    )
    return 243.5 * alpha / (17.67 - alpha)


def absolute_humidity_g_m3(temperature_c, humidity_percent):
    """Absolute humidity in g/m3 from temperature and relative humidity."""
    if humidity_percent is None:
        return None
    vapour_pressure = (
        humidity_percent / 100.0
        * _saturation_vapour_pressure_hpa(temperature_c)
    )
    return 216.7 * vapour_pressure / (temperature_c + 273.15)


def sea_level_pressure_hpa(pressure_hpa, temperature_c, altitude_metres):
    """Pressure reduced to sea level; needs the station altitude."""
    if altitude_metres is None or pressure_hpa is None:
        return None
    return pressure_hpa * (
        1.0 - (0.0065 * altitude_metres)
        / (temperature_c + 0.0065 * altitude_metres + 273.15)
    ) ** -5.257


def _parse_spool_path():
    """SPOOL_PATH, anchored beside logger.py when relative.

    A relative path used to resolve against the caller's cwd, so a
    manual run from another directory silently used a different spool
    than the systemd service (WorkingDirectory=checkout) and replay
    missed readings. Relative now means "beside logger.py", matching
    .env loading; absolute paths are used as given.
    """
    raw = os.getenv("SPOOL_PATH", DEFAULT_SPOOL_PATH).strip() \
        or DEFAULT_SPOOL_PATH
    if os.path.isabs(raw):
        return raw
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), raw)


def _parse_calibration_version():
    """CALIBRATION_VERSION, at most 64 chars (the VARCHAR(64) column).

    Longer values used to reach the database and be rejected/truncated
    per insert; fail at startup naming the variable instead.
    """
    value = os.getenv("CALIBRATION_VERSION", "").strip() or None
    if value is not None and len(value) > 64:
        raise ValueError(
            f"Environment variable CALIBRATION_VERSION is "
            f"{len(value)} characters; the calibration_version column "
            "holds at most 64"
        )
    return value


def _parse_config():
    db_host = os.getenv("DB_HOST", DEFAULT_DB_HOST).strip()
    db_user = os.getenv("DB_USER", DEFAULT_DB_USER).strip()
    db_name = os.getenv("DB_NAME", DEFAULT_DB_NAME).strip()
    missing = [
        name for name, value in
        (("DB_HOST", db_host), ("DB_USER", db_user), ("DB_NAME", db_name))
        if not value
    ]
    if missing:
        raise DatabaseConfigError(
            "Missing required database configuration: " + ", ".join(missing)
        )
    db_password = os.getenv("DB_PASSWORD", "")
    if db_password.strip().lower() in PLACEHOLDER_DB_PASSWORDS:
        raise DatabaseConfigError(
            "DB_PASSWORD is still the placeholder value; set a real "
            "database password in .env (setup.sh does this for you)"
        )
    if not db_password:
        raise DatabaseConfigError(
            "DB_PASSWORD is empty; set a real database password in .env "
            "(setup.sh does this for you)"
        )
    db_ssl_mode = os.getenv("DB_SSL_MODE", "disabled").strip().lower() \
        or "disabled"
    if db_ssl_mode not in {
        "disabled", "preferred", "required", "verify_ca", "verify_identity",
    }:
        raise DatabaseConfigError(
            f"DB_SSL_MODE={db_ssl_mode!r} is not one of disabled, "
            "preferred, required, verify_ca, verify_identity"
        )
    db_ssl_ca = os.getenv("DB_SSL_CA", "").strip() or None
    if db_ssl_mode in ("verify_ca", "verify_identity") and not db_ssl_ca:
        raise DatabaseConfigError(
            f"DB_SSL_MODE={db_ssl_mode} requires DB_SSL_CA to be set"
        )
    if db_host not in ("localhost", "127.0.0.1", "::1") \
            and db_ssl_mode == "disabled":
        logger.warning(
            "DB_HOST=%s is not local and DB_SSL_MODE=disabled: database "
            "credentials and readings will cross the network in "
            "plaintext. Set DB_SSL_MODE=required (or verify_ca) with a "
            "TLS-enabled server.", db_host,
        )
    prometheus_bind = (
        os.getenv("PROMETHEUS_BIND_ADDRESS",
                  DEFAULT_PROMETHEUS_BIND_ADDRESS).strip()
        or DEFAULT_PROMETHEUS_BIND_ADDRESS
    )
    prometheus_allow_non_loopback = _get_bool_env(
        "PROMETHEUS_ALLOW_NON_LOOPBACK", False
    )
    try:
        bind_ip = ipaddress.ip_address(prometheus_bind)
    except ValueError:
        raise ValueError(
            f"PROMETHEUS_BIND_ADDRESS={prometheus_bind!r} is not an IP "
            "address (hostnames are not accepted)"
        ) from None
    if not bind_ip.is_loopback and not prometheus_allow_non_loopback:
        raise ValueError(
            f"PROMETHEUS_BIND_ADDRESS={prometheus_bind} is not loopback; "
            "the metrics endpoint has no authentication. Set "
            "PROMETHEUS_ALLOW_NON_LOOPBACK=true only if you deliberately "
            "want to expose it"
        )

    log_level = os.getenv("LOG_LEVEL", DEFAULT_LOG_LEVEL).strip().upper() \
        or DEFAULT_LOG_LEVEL
    if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ValueError(
            f"Environment variable LOG_LEVEL={log_level!r} is not a valid "
            "log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)"
        )

    log_file = os.getenv("LOG_FILE", "").strip() or None
    # Avoid duplicate file+journal logging by default: log to the file
    # only when LOG_FILE is set (or LOG_TO_FILE=true), and to the console
    # only when not logging to a file, unless explicitly configured.
    # .env.example sets LOG_FILE + LOG_TO_FILE/LOG_TO_CONSOLE explicitly;
    # the systemd unit turns file logging off (journal captures console).
    log_to_file = _get_bool_env("LOG_TO_FILE", default=log_file is not None)
    log_to_console = _get_bool_env("LOG_TO_CONSOLE", default=not log_to_file)
    if log_to_file and not log_file:
        log_file = "sensor_logger.log"

    batch_size = _get_int_env("BATCH_SIZE", DEFAULT_BATCH_SIZE, 1, 1000)
    # MAX_QUEUED_READINGS may legitimately be smaller than BATCH_SIZE:
    # the cap then bounds the queue and the age-based flush drains it.
    max_queued = _get_int_env(
        "MAX_QUEUED_READINGS", DEFAULT_MAX_QUEUED_READINGS, 0, 100000
    )

    return Config(
        db_host=db_host,
        db_port=_get_int_env("DB_PORT", DEFAULT_DB_PORT, 1, 65535),
        db_user=db_user,
        db_password=db_password,
        db_name=db_name,
        connection_pool_size=_get_int_env(
            "CONNECTION_POOL_SIZE", DEFAULT_CONNECTION_POOL_SIZE, 1, 5
        ),
        connection_pool_name=(
            os.getenv("CONNECTION_POOL_NAME", DEFAULT_CONNECTION_POOL_NAME).strip()
            or DEFAULT_CONNECTION_POOL_NAME
        ),
        db_connection_timeout_seconds=_get_int_env(
            "DB_CONNECTION_TIMEOUT_SECONDS",
            DEFAULT_DB_CONNECTION_TIMEOUT_SECONDS, 1, 60,
        ),
        db_retry_attempts=_get_int_env(
            "DB_RETRY_ATTEMPTS", DEFAULT_DB_RETRY_ATTEMPTS, 1, 20
        ),
        db_retry_delay=_get_float_env(
            "DB_RETRY_DELAY", float(DEFAULT_DB_RETRY_DELAY), 0, 300
        ),
        reading_interval=_get_int_env(
            "READING_INTERVAL", DEFAULT_READING_INTERVAL, 1, 86400
        ),
        batch_size=batch_size,
        batch_max_age_seconds=_get_int_env(
            "BATCH_MAX_AGE_SECONDS", DEFAULT_BATCH_MAX_AGE_SECONDS, 0, 86400,
            aliases=("MAX_BATCH_AGE_SECONDS",),
        ),
        max_queued_readings=max_queued,
        pms_timeout_seconds=_get_float_env(
            "PMS_TIMEOUT_SECONDS", float(DEFAULT_PMS_TIMEOUT_SECONDS), 0.1, 60
        ),
        pms_reading_interval_seconds=_get_int_env(
            "PMS_READING_INTERVAL_SECONDS", 0, 0, 86400,
            aliases=("PMS_READING_INTERVAL", "PMS_INTERVAL_SECONDS",
                     "PMS_READ_INTERVAL"),
        ),
        sensor_retry_attempts=_get_int_env(
            "SENSOR_RETRY_ATTEMPTS", DEFAULT_SENSOR_RETRY_ATTEMPTS, 1, 20
        ),
        retry_delay_seconds=_get_float_env(
            "RETRY_DELAY_SECONDS", float(DEFAULT_RETRY_DELAY_SECONDS), 0, 300
        ),
        temp_compensation_factor=_get_float_env(
            "TEMP_COMPENSATION_FACTOR", DEFAULT_TEMP_COMPENSATION_FACTOR,
            -20.0, 20.0, aliases=("TEMPERATURE_COMPENSATION_FACTOR",),
        ),
        cpu_temp_compensation_factor=_get_cpu_temp_compensation_factor(),
        cpu_temp_smoothing_window=_get_int_env(
            "CPU_TEMP_SMOOTHING_WINDOW",
            DEFAULT_CPU_TEMP_SMOOTHING_WINDOW, 1, 60,
        ),
        retention_days=_get_int_env(
            "RETENTION_DAYS", DEFAULT_RETENTION_DAYS, 0, 3650
        ),
        use_async=_get_bool_env("USE_ASYNC", False),
        enable_prometheus=_get_bool_env("ENABLE_PROMETHEUS", False),
        prometheus_port=_get_int_env(
            "PROMETHEUS_PORT", DEFAULT_PROMETHEUS_PORT, 1, 65535
        ),
        prometheus_bind_address=prometheus_bind,
        prometheus_allow_non_loopback=prometheus_allow_non_loopback,
        log_level=log_level,
        log_file=log_file,
        log_to_file=log_to_file,
        log_to_console=log_to_console,
        log_max_bytes=_get_int_env(
            "LOG_MAX_BYTES", DEFAULT_LOG_MAX_BYTES, 1024, 1073741824
        ),
        log_backup_count=_get_int_env(
            "LOG_BACKUP_COUNT", DEFAULT_LOG_BACKUP_COUNT, 0, 30
        ),
        shutdown_flush_timeout_seconds=_get_float_env(
            "SHUTDOWN_FLUSH_TIMEOUT_SECONDS",
            float(DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECONDS), 1, 29,
        ),
        async_executor_workers=_get_int_env(
            "ASYNC_EXECUTOR_WORKERS", DEFAULT_ASYNC_EXECUTOR_WORKERS, 1, 4
        ),
        db_statement_timeout_seconds=_get_int_env(
            "DB_STATEMENT_TIMEOUT_SECONDS",
            DEFAULT_DB_STATEMENT_TIMEOUT_SECONDS, 1, 600,
        ),
        sensor_read_timeout_seconds=_get_float_env(
            "SENSOR_READ_TIMEOUT_SECONDS",
            DEFAULT_SENSOR_READ_TIMEOUT_SECONDS, 0.1, 120,
        ),
        db_ssl_mode=db_ssl_mode,
        db_ssl_ca=db_ssl_ca,
        db_ssl_cert=os.getenv("DB_SSL_CERT", "").strip() or None,
        db_ssl_key=os.getenv("DB_SSL_KEY", "").strip() or None,
        spool_enabled=_get_bool_env("SPOOL_ENABLED", True),
        spool_path=_parse_spool_path(),
        spool_dead_letter_max=_get_int_env(
            "SPOOL_DEAD_LETTER_MAX", DEFAULT_SPOOL_DEAD_LETTER_MAX,
            1, 100000,
        ),
        calibration_version=_parse_calibration_version(),
        altitude_metres=(
            _get_float_env("ALTITUDE_METRES", 0.0, -500, 9000)
            if os.getenv("ALTITUDE_METRES", "").strip()
            else None
        ),
    )


def get_db_config(config=None):
    """Get and validate the database configuration dict (compat helper)."""
    return (config or load_config()).db_config


def _build_db_config(config=None):
    return get_db_config(config)


# ---------------------------------------------------------------------------
# Logging: explicit startup only; importing opens no files.
# ---------------------------------------------------------------------------
_logging_configured_for = None


def configure_logging(config=None):
    """Configure root logging from config. Idempotent per config.

    File and/or console per LOG_TO_FILE / LOG_TO_CONSOLE (see
    _parse_config for defaults). If the log file cannot be opened, fall
    back to console logging with an error rather than killing the logger.
    """
    global _logging_configured_for
    config = config or load_config()
    if _logging_configured_for == config:
        return
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "_sensor_logger_handler", False):
            root.removeHandler(handler)
            handler.close()
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    handlers = []
    if config.log_to_file and config.log_file:
        try:
            handlers.append(RotatingFileHandler(
                config.log_file,
                maxBytes=config.log_max_bytes,
                backupCount=config.log_backup_count,
            ))
        except OSError as exc:
            logging.getLogger(__name__).error(
                "Cannot open log file %s (%s); logging to console only",
                config.log_file, exc,
            )
    if config.log_to_console or not handlers:
        handlers.append(logging.StreamHandler())
    for handler in handlers:
        handler.setFormatter(formatter)
        handler._sensor_logger_handler = True
        root.addHandler(handler)
    root.setLevel(config.log_level)
    _logging_configured_for = config


# ---------------------------------------------------------------------------
# Prometheus metrics: registered lazily by init_metrics(), never at import.
# Counters are always registered/incremented consistently whether or not
# the HTTP server is enabled, so enabling the endpoint later does not
# reset semantics. SENSOR_READINGS_TOTAL increments once per reading
# attempt and SENSOR_READINGS_SUCCESS once per successful reading, so
# rate(success)/rate(total) is the success ratio.
# ---------------------------------------------------------------------------
class _NoOpMetric:
    """Stand-in used only if a metric name is already registered by
    another copy of this module (e.g. after a reload), where the existing
    collector cannot be retrieved through public APIs."""

    def inc(self, amount=1):
        pass

    def set(self, value):
        pass

    def info(self, labels):
        pass

    def labels(self, **kwargs):
        return self


_METRICS = None
_metrics_lock = threading.Lock()

_METRIC_DEFS = (
    ("SENSOR_READINGS_TOTAL", Counter, "sensor_readings_total",
     "Total number of sensor reading attempts"),
    ("SENSOR_READINGS_SUCCESS", Counter, "sensor_readings_success_total",
     "Total number of successful sensor readings"),
    ("SENSOR_READINGS_FAILED", Counter, "sensor_readings_failed_total",
     "Total number of failed sensor readings"),
    ("SENSOR_READINGS_DROPPED", Counter, "sensor_readings_dropped_total",
     "Readings dropped because the bounded queue was full"),
    ("DB_INSERTS_TOTAL", Counter, "db_inserts_total",
     "Total number of readings inserted into the database"),
    ("DB_INSERTS_FAILED", Counter, "db_inserts_failed_total",
     "Total number of readings in failed database insert attempts"),
    ("DB_CONNECTION_RETRIES", Counter, "db_connection_retries_total",
     "Total number of database connection retries"),
    ("APP_INFO", Info, "sensor_logger_info",
     "Sensor Logger Application Information"),
    ("HEALTH_CHECK", Gauge, "sensor_logger_health",
     "Application health status (1=healthy, 0=unhealthy)"),
    ("LAST_SUCCESS", Gauge, "sensor_last_success_timestamp_seconds",
     "Unix timestamp of the last successful sensor read or DB insert"),
    ("SENSOR_HEALTH", Gauge, "sensor_logger_sensor_health",
     "Sensor health (1=last read succeeded, 0=failed)"),
    ("DB_HEALTH", Gauge, "sensor_logger_db_health",
     "Database health (1=last insert succeeded, 0=failed/unknown)"),
    ("LAST_SENSOR_SUCCESS", Gauge,
     "sensor_last_sensor_success_timestamp_seconds",
     "Unix timestamp of the last successful sensor read"),
    ("LAST_DB_SUCCESS", Gauge, "sensor_last_db_success_timestamp_seconds",
     "Unix timestamp of the last successful database insert"),
    ("QUEUE_DEPTH", Gauge, "sensor_readings_queued",
     "Readings waiting to be inserted"),
    ("SPOOL_PENDING", Gauge, "sensor_spool_pending_readings",
     "Readings persisted in the on-disk spool"),
    ("DEAD_LETTERED", Counter, "sensor_readings_dead_lettered_total",
     "Readings parked as permanently rejected by the database"),
    ("SENSOR_TIMEOUTS", Counter, "sensor_read_timeouts_total",
     "Sensor reads abandoned after the read timeout"),
)

_GAUGE_DEFS = {
    "temperature": ("sensor_temperature_celsius",
                    "Temperature in °C (CPU-compensated)"),
    "temperature_raw": ("sensor_temperature_raw_celsius",
                        "Raw BME280 temperature in °C, before "
                        "CPU compensation"),
    "pressure": ("sensor_pressure_hpa", "Pressure in hPa"),
    "humidity": ("sensor_humidity_percent", "Relative humidity in %"),
    "light": ("sensor_light_lux", "Light level in lux"),
    "oxidised": ("sensor_gas_oxidising", "Oxidising gas resistance"),
    "reduced": ("sensor_gas_reducing", "Reducing gas resistance"),
    "nh3": ("sensor_gas_nh3", "NH3 gas resistance"),
    "pm1": ("sensor_pm1_ugm3", "PM1.0 concentration in µg/m³"),
    "pm25": ("sensor_pm25_ugm3", "PM2.5 concentration in µg/m³"),
    "pm10": ("sensor_pm10_ugm3", "PM10 concentration in µg/m³"),
    "cpu_temp": ("sensor_cpu_temperature_celsius", "CPU temperature in °C"),
    "dew_point": ("sensor_dew_point_celsius", "Dew point in °C (derived)"),
    "absolute_humidity": ("sensor_absolute_humidity_g_m3",
                          "Absolute humidity in g/m3 (derived)"),
    "sea_level_pressure": ("sensor_sea_level_pressure_hpa",
                           "Sea-level pressure in hPa (derived, needs "
                           "ALTITUDE_METRES)"),
}


def init_metrics():
    """Register Prometheus metrics once and return them as a dict.

    Duplicate registration (module reload) is handled with try/except
    ValueError and a no-op stand-in; no REGISTRY private internals.
    Health starts unhealthy (0) until the first successful read/insert.
    """
    global _METRICS
    with _metrics_lock:
        if _METRICS is not None:
            return _METRICS
        metrics = {}
        for attr, factory, name, documentation in _METRIC_DEFS:
            try:
                metrics[attr] = factory(name, documentation)
            except ValueError:
                logger.warning(
                    "Prometheus metric %s already registered; "
                    "this copy will not update it", name,
                )
                metrics[attr] = _NoOpMetric()
        gauges = {}
        for field_name, (name, documentation) in _GAUGE_DEFS.items():
            try:
                gauges[field_name] = Gauge(name, documentation)
            except ValueError:
                logger.warning(
                    "Prometheus metric %s already registered; "
                    "this copy will not update it", name,
                )
                gauges[field_name] = _NoOpMetric()
        metrics["SENSOR_VALUE_GAUGES"] = gauges
        try:
            metrics["SENSOR_LAST_SUCCESS"] = Gauge(
                "sensor_last_success_by_sensor_timestamp_seconds",
                "Unix timestamp of each sensor's last successful read",
                ["sensor"],
            )
        except ValueError:
            metrics["SENSOR_LAST_SUCCESS"] = _NoOpMetric()
        metrics["HEALTH_CHECK"].set(0)
        metrics["SENSOR_HEALTH"].set(0)
        metrics["DB_HEALTH"].set(0)
        metrics["APP_INFO"].info({"version": VERSION})
        _METRICS = metrics
        # Cache into module globals so `logger.HEALTH_CHECK` etc. work.
        globals().update(metrics)
        return _METRICS


def _metric(name):
    return init_metrics()[name]


# Lazy module-level names for backward compatibility (PEP 562). Accessing
# e.g. logger.HEALTH_CHECK or `from logger import READING_INTERVAL`
# triggers the explicit init on first use, not at import time.
_CONFIG_ATTRS = {
    "READING_INTERVAL": "reading_interval",
    "BATCH_SIZE": "batch_size",
    "LOG_LEVEL": "log_level",
    "LOG_MAX_BYTES": "log_max_bytes",
    "LOG_BACKUP_COUNT": "log_backup_count",
    "PMS_TIMEOUT_SECONDS": "pms_timeout_seconds",
    "SENSOR_RETRY_ATTEMPTS": "sensor_retry_attempts",
    "RETRY_DELAY_SECONDS": "retry_delay_seconds",
    "DB_RETRY_ATTEMPTS": "db_retry_attempts",
    "DB_RETRY_DELAY": "db_retry_delay",
    "CONNECTION_POOL_SIZE": "connection_pool_size",
    "CONNECTION_POOL_NAME": "connection_pool_name",
    "MAX_QUEUED_READINGS": "max_queued_readings",
    "BATCH_MAX_AGE_SECONDS": "batch_max_age_seconds",
    "RETENTION_DAYS": "retention_days",
    "PROMETHEUS_PORT": "prometheus_port",
    "USE_ASYNC": "use_async",
    "ENABLE_PROMETHEUS": "enable_prometheus",
    "TEMP_COMPENSATION_FACTOR": "temp_compensation_factor",
    "CPU_TEMP_COMPENSATION_FACTOR": "cpu_temp_compensation_factor",
    "CPU_TEMP_SMOOTHING_WINDOW": "cpu_temp_smoothing_window",
    "PMS_READING_INTERVAL_SECONDS": "pms_reading_interval_seconds",
}


def __getattr__(name):
    if name in {attr for attr, *_ in _METRIC_DEFS} or \
            name in ("SENSOR_VALUE_GAUGES", "SENSOR_LAST_SUCCESS"):
        return init_metrics()[name]
    if name in _CONFIG_ATTRS:
        return getattr(load_config(), _CONFIG_ATTRS[name])
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def is_port_available(port, host="127.0.0.1"):
    """Check if a port is available.

    Retained for backward compatibility only. The logger no longer probes
    ports before starting Prometheus (that races with other processes);
    it binds the configured port directly and disables metrics on OSError.
    """
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind((host, port))
            return True
    except OSError:
        return False


def find_available_port(start_port, max_attempts=10):
    """Find an available port starting from start_port (compat only)."""
    for offset in range(max_attempts):
        port = start_port + offset
        if is_port_available(port):
            return port
    return None


def _backoff_delay(base_delay, attempt):
    """Exponential backoff with jitter, capped. attempt is 0-based."""
    delay = min(base_delay * (2 ** attempt), MAX_BACKOFF_SECONDS)
    if delay > 0:
        # Jitter only spreads reconnect attempts; secrets avoids Bandit B311.
        delay += delay * 0.25 * (secrets.randbelow(1000) / 1000.0)
    return delay


def sd_notify(message):
    """Best-effort systemd sd_notify (READY/WATCHDOG). No-op off systemd."""
    address = os.getenv("NOTIFY_SOCKET")
    if not address:
        return False
    try:
        if address.startswith("@"):
            address = "\0" + address[1:]
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.connect(address)
            sock.sendall(message.encode("ascii"))
        return True
    except OSError:
        return False


class _DaemonExecutor:
    """Minimal thread pool with daemon worker threads.

    ThreadPoolExecutor workers are non-daemon and are joined by an
    atexit hook, so one wedged sensor/DB call in a worker blocked
    process exit forever (systemd then SIGKILLed after
    TimeoutStopSec, skipping the rest of shutdown). Daemon workers let
    the process exit once the main thread has finished its bounded
    shutdown flush; anything still wedged is abandoned, and the spool
    + idempotent inserts make that safe. Only the subset of the
    ThreadPoolExecutor API this module uses is implemented:
    submit()/shutdown(wait, cancel_futures), compatible with
    loop.run_in_executor().
    """

    def __init__(self, max_workers, thread_name_prefix="daemon-pool"):
        self._max_workers = max(1, int(max_workers))
        self._prefix = thread_name_prefix
        self._queue = queue.SimpleQueue()
        self._lock = threading.Lock()
        self._threads = []
        self._shutdown = False

    def submit(self, func, *args, **kwargs):
        future = Future()
        with self._lock:
            if self._shutdown:
                raise RuntimeError("executor is shut down")
            self._queue.put((future, func, args, kwargs))
            if len(self._threads) < self._max_workers:
                thread = threading.Thread(
                    target=self._worker,
                    name=f"{self._prefix}-{len(self._threads)}",
                    daemon=True,
                )
                thread.start()
                self._threads.append(thread)
        return future

    def _worker(self):
        while True:
            item = self._queue.get()
            if item is None:
                return
            future, func, args, kwargs = item
            if not future.set_running_or_notify_cancel():
                continue
            try:
                result = func(*args, **kwargs)
            except BaseException as exc:  # noqa: BLE001 - Future contract
                future.set_exception(exc)
            else:
                future.set_result(result)

    def shutdown(self, wait=True, cancel_futures=False):
        with self._lock:
            if self._shutdown:
                threads = list(self._threads)
            else:
                self._shutdown = True
                threads = list(self._threads)
                if cancel_futures:
                    while True:
                        try:
                            item = self._queue.get_nowait()
                        except queue.Empty:
                            break
                        if item is not None:
                            item[0].cancel()
                for _ in threads:
                    self._queue.put(None)
        if wait:
            for thread in threads:
                thread.join()


class EnviroSensorLogger:
    """Enviro+ sensor logger.

    ``use_async``/``enable_prometheus`` default to the config values
    (USE_ASYNC / ENABLE_PROMETHEUS) when not passed explicitly.
    Construction parses config and registers metrics, but opens no log
    file, database connection or sensor, and installs no signal handlers;
    that all happens in run().
    """

    def __init__(self, use_async=None, enable_prometheus=None, config=None):
        self.config = config or load_config()
        self.use_async = self.config.use_async if use_async is None else use_async
        self.enable_prometheus = (
            self.config.enable_prometheus
            if enable_prometheus is None else enable_prometheus
        )
        self.db_config = self.config.db_config
        self.db_pool = None
        # Kept for backward compatibility; the logger never holds an idle
        # pooled connection any more, so this is always None. Connections
        # are borrowed per operation and always returned via close().
        self.db_connection = None
        self.batch_data = deque()
        self.max_batch_size = self.config.batch_size
        self.max_queued_readings = self.config.max_queued_readings
        self.batch_max_age_seconds = self.config.batch_max_age_seconds
        self.reading_interval = self.config.reading_interval
        self.pms_reading_interval_seconds = (
            self.config.pms_reading_interval_seconds
        )
        self.temp_compensation_factor = self.config.temp_compensation_factor
        self.cpu_temp_compensation_factor = (
            self.config.cpu_temp_compensation_factor
        )
        self.cpu_temp_smoothing_window = (
            self.config.cpu_temp_smoothing_window
        )
        # Recent CPU temperatures for the compensation moving average.
        self._cpu_temp_history = deque(
            maxlen=self.cpu_temp_smoothing_window
        )
        self.running = False
        self.sensors_initialized = False
        self.async_loop = None
        self.dropped_readings_count = 0
        self.last_success_at = None
        self.last_sensor_success_at = None
        self.last_db_success_at = None
        self._sensor_healthy = False
        self._db_healthy = None  # None = not yet known
        self._spool = None
        self._spool_loaded = False
        self._spool_lock = threading.Lock()
        self._spool_closed = False
        self._spool_next_retry_monotonic = 0.0
        # UUIDs currently in batch_data, maintained incrementally so
        # the per-reading duplicate check is O(1), not a set rebuild
        # over the whole queue. _batch_identity detects external
        # replacement of batch_data (tests) and triggers one rebuild.
        self._queued_uuids = set()
        self._batch_identity = id(self.batch_data)
        # Watchdog/READY state (see _watchdog_eligible).
        self._ready_sent = False
        self._last_watchdog_notify = 0.0
        self._loop_heartbeat_monotonic = time.monotonic()
        self._last_reading_success_monotonic = None
        self._hung_sensor_groups = set()
        self._watchdog_activities = []  # [(label, deadline_monotonic)]
        self._watchdog_lock = threading.Lock()
        self._watchdog_thread = None
        self._watchdog_stop = threading.Event()
        self._shutdown_deadline_monotonic = None
        self._pms_skipped = False
        self._savepoint_counter = 0
        self._insert_lock = threading.Lock()
        self._db_operation_lock = threading.RLock()
        self._sensor_executor = None
        self._sensor_inflight = {}
        self._sensor_inflight_since = {}

        self._stop_event = threading.Event()
        self.stop_event = self._stop_event  # public alias
        self._batch_lock = threading.RLock()
        self._batch_enqueued_monotonic = None
        self._next_insert_retry_monotonic = 0.0
        self._consecutive_insert_failures = 0
        self._tables_created = False
        self._prometheus_started = False
        self._executor = None
        self._shutdown_done = False
        self._next_maintenance_monotonic = 0.0
        self._last_pms_attempt_monotonic = None
        # Per-sensor init state so a partial setup_sensors() failure does
        # not recreate sensors that already initialised on retry.
        self._sensor_state = {
            "bme280": False, "pms5003": False, "gas": False, "light": False,
        }
        self.bme280_sensor = None
        self.pms_sensor = None
        self.gas_sensor = None
        self.light_sensor = None

        metrics = init_metrics()
        metrics["APP_INFO"].info({
            "version": VERSION,
            "use_async": str(self.use_async),
            "enable_prometheus": str(self.enable_prometheus),
        })

    # -- health ---------------------------------------------------------
    def _update_overall_health(self):
        metrics = init_metrics()
        metrics["SENSOR_HEALTH"].set(1 if self._sensor_healthy else 0)
        metrics["DB_HEALTH"].set(1 if self._db_healthy else 0)
        # Overall health is unhealthy if either side is known-bad. A
        # database that has not been tried yet does not mask a working
        # sensor, but once inserts fail, sensor successes must not flip
        # health back to 1 during the outage.
        healthy = self._sensor_healthy and self._db_healthy is not False
        metrics["HEALTH_CHECK"].set(1 if healthy else 0)

    def _mark_sensor_success(self, partial=False):
        """Record a usable reading. ``partial`` (some expected sensor
        failed/timed out this cycle) still counts as a reading success
        for last-success purposes, but sensor/overall health go to 0
        so partial sensor death is visible instead of masked by the
        surviving sensors."""
        self._sensor_healthy = not partial
        self._last_reading_success_monotonic = time.monotonic()
        self.last_sensor_success_at = datetime.now(timezone.utc)
        self.last_success_at = self.last_sensor_success_at
        metrics = init_metrics()
        metrics["LAST_SENSOR_SUCCESS"].set(
            self.last_sensor_success_at.timestamp()
        )
        metrics["LAST_SUCCESS"].set(self.last_success_at.timestamp())
        self._update_overall_health()

    def _mark_sensor_unhealthy(self):
        self._sensor_healthy = False
        self._update_overall_health()

    def _mark_db_success(self):
        self._db_healthy = True
        self.last_db_success_at = datetime.now(timezone.utc)
        self.last_success_at = self.last_db_success_at
        metrics = init_metrics()
        metrics["LAST_DB_SUCCESS"].set(self.last_db_success_at.timestamp())
        metrics["LAST_SUCCESS"].set(self.last_success_at.timestamp())
        self._update_overall_health()

    def _mark_db_unhealthy(self):
        self._db_healthy = False
        self._update_overall_health()

    def _mark_success(self):
        """Backward-compatible: a fully successful cycle."""
        self._mark_sensor_success()
        self._mark_db_success()

    def _mark_unhealthy(self):
        self._sensor_healthy = False
        if self._db_healthy is None:
            self._db_healthy = False
        self._update_overall_health()

    # -- persistent spool -------------------------------------------------
    def _get_spool(self):
        """Open spool, retrying transient failures; None if unavailable.

        A failed open used to disable the spool for the whole run; now
        it retries at most once a minute. Once close() has closed the
        spool, this never resurrects it (a late async/log call after
        shutdown must not recreate the file); run() resets the flag.
        """
        if not self.config.spool_enabled:
            return None
        with self._spool_lock:
            if self._spool_closed:
                return None
            if self._spool is not None:
                return self._spool
            if time.monotonic() < self._spool_next_retry_monotonic:
                return None
            try:
                self._spool = ReadingSpool(
                    self.config.spool_path,
                    max_dead_letter=self.config.spool_dead_letter_max,
                )
            except (OSError, sqlite3.Error) as exc:
                logger.error(
                    "Cannot open reading spool %s (%s); continuing with "
                    "the in-memory queue only, retrying in 60s",
                    self.config.spool_path, exc,
                )
                self._spool_next_retry_monotonic = \
                    time.monotonic() + 60.0
                return None
            return self._spool

    def _load_spool(self):
        """Replay spooled readings into the queue (power-loss path).

        Only marked loaded after a successful read: a transient spool
        error is retried on the next cycle instead of silently
        skipping replay for the whole run. Overflow beyond the queue
        cap is pruned in the spool itself (oldest first, one commit)
        rather than loaded into memory and dropped row by row.
        """
        if self._spool_loaded or self._spool_closed:
            return
        spool = self._get_spool()
        if spool is None:
            return
        try:
            cap = self.max_queued_readings or 0
            if cap > 0:
                with self._batch_lock:
                    queued = len(self.batch_data)
                dropped = spool.prune_pending_keep_newest(
                    max(cap - queued, 0)
                )
                if dropped:
                    self.dropped_readings_count += dropped
                    init_metrics()["SENSOR_READINGS_DROPPED"].inc(dropped)
                    logger.warning(
                        "Reading spool held more than the queue cap "
                        "(%d); dropped %d oldest spooled reading(s)",
                        cap, dropped,
                    )
            pending = spool.pending()
        except sqlite3.Error as exc:
            logger.error(
                "Cannot read reading spool (%s); will retry next cycle",
                exc,
            )
            return
        self._spool_loaded = True
        if not pending:
            return
        with self._batch_lock:
            self._ensure_deque_locked()
            replayed = [
                r for r in pending
                if r.get("reading_uuid") not in self._queued_uuids
            ]
            # Oldest first, ahead of anything queued this run.
            self.batch_data.extendleft(reversed(replayed))
            self._queued_uuids.update(
                r.get("reading_uuid") for r in replayed
            )
            if replayed and self._batch_enqueued_monotonic is None:
                self._batch_enqueued_monotonic = time.monotonic()
            self._trim_queue_locked()
        logger.info(
            "Replayed %d spooled reading(s) from %s",
            len(replayed), self.config.spool_path,
        )
        self._update_queue_metrics()

    def _ensure_deque_locked(self):
        if not isinstance(self.batch_data, deque):
            self.batch_data = deque(self.batch_data)
        if id(self.batch_data) != self._batch_identity:
            # batch_data was replaced externally (tests/legacy callers):
            # rebuild the UUID index once for the new container.
            self._batch_identity = id(self.batch_data)
            self._queued_uuids = {
                r.get("reading_uuid") for r in self.batch_data
            }

    def _trim_queue_locked(self):
        cap = self.max_queued_readings or 0
        dropped_uuids = []
        while cap > 0 and len(self.batch_data) > cap:
            dropped = self.batch_data.popleft()
            self._queued_uuids.discard(dropped.get("reading_uuid"))
            if dropped.get("reading_uuid"):
                dropped_uuids.append(dropped["reading_uuid"])
            self.dropped_readings_count += 1
            init_metrics()["SENSOR_READINGS_DROPPED"].inc()
            logger.warning(
                "Reading queue full (max %d); dropped oldest reading "
                "from %s (%d dropped in total)",
                cap, dropped.get("timestamp"),
                self.dropped_readings_count,
            )
        if dropped_uuids:
            spool = self._get_spool()
            if spool is not None:
                try:
                    # One commit for the whole trim, not one per row.
                    spool.remove(dropped_uuids)
                except sqlite3.Error as exc:
                    logger.error(
                        "Cannot remove dropped readings from spool: %s",
                        exc,
                    )

    def _update_queue_metrics(self):
        metrics = init_metrics()
        metrics["QUEUE_DEPTH"].set(len(self.batch_data))
        spool = self._get_spool()
        # O(1) maintained count; no GROUP BY scan per reading.
        metrics["SPOOL_PENDING"].set(
            spool.pending_count() if spool is not None else 0
        )

    # -- shutdown -------------------------------------------------------
    def _handle_signal(self, signum=None, frame=None):
        """Signal handler: only set the stop event, nothing else.

        Flushing/closing from inside a signal handler (the old behaviour)
        is unsafe and could deadlock or re-enter the DB code. The main
        loops observe the event, await in-flight work, flush once within
        the shutdown budget and close the pool.
        """
        self._stop_event.set()

    # Backward-compatible alias name for the signal handler.
    handle_signal = _handle_signal

    def shutdown(self, signum=None, frame=None):
        """Graceful shutdown: flush once (bounded) and close the pool.

        This is the public/direct-call path, NOT the signal handler
        (see _handle_signal). It never raises KeyboardInterrupt.
        Idempotent via close().
        """
        self._stop_event.set()
        self.close()

    def _install_signal_handlers(self):
        if threading.current_thread() is not threading.main_thread():
            logger.debug("Not main thread; signal handlers not installed")
            return
        try:
            signal.signal(signal.SIGTERM, self._handle_signal)
            signal.signal(signal.SIGINT, self._handle_signal)
        except (ValueError, AttributeError, OSError):
            logger.debug("Unable to register process signal handlers")

    def _wait_interruptible(self, seconds):
        """Sleep up to `seconds`, waking promptly when stop is set.

        Chunked because a signal handler that does not raise does not
        reliably interrupt a long lock/Event wait (PEP 475 retries).
        Each chunk refreshes the loop heartbeat and offers a watchdog
        ping, so a long READING_INTERVAL wait never looks wedged.
        Returns True if the stop event is set.
        """
        deadline = time.monotonic() + max(seconds, 0.0)
        while True:
            self._touch_loop_heartbeat()
            self._notify_watchdog()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return self._stop_event.is_set()
            if self._stop_event.wait(min(remaining, 0.5)):
                return True

    # -- watchdog / READY -------------------------------------------------
    # systemd (WatchdogSec=180) restarts the logger if WATCHDOG=1 pings
    # stop. Pings must therefore prove progress, not merely that some
    # thread is alive:
    #   * READY=1 is sent only after sensor init + the first usable
    #     reading (see _maybe_send_ready); no pings before that, the
    #     start timeout governs startup.
    #   * A sensor group whose read is hung (future abandoned after its
    #     timeout, still in flight) blocks pings until it returns, so
    #     a wedged I2C/serial bus is restarted instead of pinging
    #     forever on the surviving sensors. A sensor that fails
    #     cleanly (exception/NULLs) does not block pings -- restarting
    #     cannot fix a dead sensor and would lose the surviving data
    #     to the start limit -- but it does set health to 0.
    #   * Otherwise pings require a usable reading within a window
    #     scaled by READING_INTERVAL (a long interval wait is healthy)
    #     plus either a fresh main-loop heartbeat (sync/async waits
    #     refresh it) or an unexpired bounded activity (maintenance,
    #     migration, DB work: refreshed between statements, each of
    #     which is itself bounded by the statement timeout). A wedged
    #     loop or an operation overrunning its bound stops pings.
    # A daemon pinger thread evaluates this every 10s so pings continue
    # while the main thread is inside a long maintenance/migration
    # statement, and stop when the criteria above fail.
    def _touch_loop_heartbeat(self):
        self._loop_heartbeat_monotonic = time.monotonic()

    @contextmanager
    def _watchdog_activity(self, label, budget_seconds):
        """Mark a bounded long operation as watchdog progress."""
        token = [label, time.monotonic() + max(budget_seconds, 0.0)]
        with self._watchdog_lock:
            self._watchdog_activities.append(token)
        try:
            yield token
        finally:
            with self._watchdog_lock:
                if token in self._watchdog_activities:
                    self._watchdog_activities.remove(token)

    def _refresh_watchdog_activity(self, budget_seconds):
        """Extend every active operation's deadline (progress made)."""
        deadline = time.monotonic() + max(budget_seconds, 0.0)
        with self._watchdog_lock:
            for token in self._watchdog_activities:
                token[1] = max(token[1], deadline)

    def _db_activity_budget(self, deadline=None):
        if deadline is not None:
            return max(deadline - time.monotonic(), 0.0) + 30.0
        return (
            float(self.config.db_statement_timeout_seconds)
            + float(self.config.db_connection_timeout_seconds) + 60.0
        )

    def _schema_activity_budget(self, deadline=None):
        # DDL (ALTER ... ADD UNIQUE INDEX on a large table) is not
        # reliably bounded by max_statement_time and can legitimately
        # run for minutes; give migration a long watchdog budget,
        # refreshed between statements, instead of false-killing it.
        # Shutdown-deadline migration stays capped by the deadline.
        if deadline is not None:
            return self._db_activity_budget(deadline)
        return max(self._db_activity_budget(), 900.0)

    def _watchdog_eligible(self, now=None):
        now = time.monotonic() if now is None else now
        if not self._ready_sent or self._stop_event.is_set():
            return False
        # Hung sensor groups block pings until their thread returns.
        for name in list(self._hung_sensor_groups):
            future = self._sensor_inflight.get(name)
            if future is None or future.done():
                self._hung_sensor_groups.discard(name)
            else:
                return False
        last_success = self._last_reading_success_monotonic
        if last_success is None:
            return False
        with self._watchdog_lock:
            active_labels = {
                label for label, deadline in self._watchdog_activities
                if deadline > now
            }
        if active_labels - {"sensor-read"}:
            # Bounded maintenance/migration/DB work in progress; the
            # reading-recency window does not apply while it runs.
            return True
        window = (
            float(self.reading_interval)
            + float(self.config.sensor_read_timeout_seconds)
            + float(self.config.pms_timeout_seconds)
            + 120.0
        )
        if now - last_success > window:
            # A sensor-read activity does not waive recency: if every
            # sensor keeps failing, pings must stop even though read
            # cycles keep starting.
            return False
        return (
            now - self._loop_heartbeat_monotonic
            <= WATCHDOG_HEARTBEAT_STALE_SECONDS
            or "sensor-read" in active_labels
        )

    def _notify_watchdog(self, force=False):
        now = time.monotonic()
        if not force and now - self._last_watchdog_notify \
                < WATCHDOG_PING_INTERVAL_SECONDS:
            return False
        if not self._watchdog_eligible(now):
            return False
        self._last_watchdog_notify = now
        return sd_notify("WATCHDOG=1")

    def _maybe_send_ready(self, sensor_data):
        """READY=1 after sensor init and the first usable reading."""
        if self._ready_sent or not sensor_data:
            return False
        self._ready_sent = True
        self._touch_loop_heartbeat()
        self._last_watchdog_notify = time.monotonic()
        logger.info("First reading taken; signalling READY to systemd")
        return sd_notify("READY=1\nWATCHDOG=1")

    def _start_watchdog_pinger(self):
        if not os.getenv("NOTIFY_SOCKET"):
            return  # not under systemd; nothing to ping
        if self._watchdog_thread is not None \
                and self._watchdog_thread.is_alive():
            return
        self._watchdog_stop.clear()
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_pinger,
            name="watchdog-pinger",
            daemon=True,
        )
        self._watchdog_thread.start()

    def _watchdog_pinger(self):
        while not self._watchdog_stop.wait(10.0):
            self._notify_watchdog()

    def _stop_watchdog_pinger(self):
        self._watchdog_stop.set()
        thread, self._watchdog_thread = self._watchdog_thread, None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=1.0)

    def close(self):
        """Flush once (bounded) and close the pool. Idempotent."""
        if self._shutdown_done:
            return
        self._shutdown_done = True
        self._stop_event.set()
        self.running = False
        try:
            if self.batch_data:
                logger.info("Flushing remaining data...")
                if not self._flush_for_shutdown():
                    logger.error(
                        "Shutdown flush did not complete within %.0fs; "
                        "%d reading(s) not stored (spool retains them)",
                        self.config.shutdown_flush_timeout_seconds,
                        len(self.batch_data),
                    )
        finally:
            self._stop_watchdog_pinger()
            self.close_database_connections()
            # Daemon workers: shutdown never joins a wedged thread, and
            # process exit is not blocked by one either.
            if self._executor is not None:
                self._executor.shutdown(wait=False, cancel_futures=True)
                self._executor = None
            if self._sensor_executor is not None:
                self._sensor_executor.shutdown(
                    wait=False, cancel_futures=True
                )
                self._sensor_executor = None
            with self._spool_lock:
                self._spool_closed = True
                spool, self._spool = self._spool, None
            if spool is not None:
                spool.close()
            self._spool_loaded = False
            self._mark_unhealthy()
            logger.info("Database connection closed")

    def _flush_for_shutdown(self):
        """Retry the final flush within one shared shutdown deadline.

        The deadline is set on first use and reused by later callers
        (async shutdown then run()'s close()), so the total flush time
        stays inside SHUTDOWN_FLUSH_TIMEOUT_SECONDS instead of each
        caller granting itself a fresh budget past systemd's stop
        timeout. The deadline is enforced inside the DB work itself
        (setup retries, statement timeout cap, insert splitting).
        """
        now = time.monotonic()
        if self._shutdown_deadline_monotonic is None:
            self._shutdown_deadline_monotonic = (
                now + self.config.shutdown_flush_timeout_seconds
            )
        deadline = self._shutdown_deadline_monotonic
        attempt = 0
        while self.batch_data:
            if time.monotonic() >= deadline:
                return False
            if self._insert_batch(force=True, deadline=deadline):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            delay = min(
                _backoff_delay(self.config.db_retry_delay, attempt),
                remaining,
            )
            attempt += 1
            # Plain sleep: the stop event is already set by definition.
            time.sleep(min(delay, 0.5) if delay else 0.05)
        return True

    def close_database_connections(self):
        """Close the connection pool, if any. Idempotent.

        If a database operation is still in flight (async shutdown
        timeout), the pool is left alone rather than closed under it;
        process exit / systemd reaps it, and the spool keeps the data.
        """
        if not self._db_operation_lock.acquire(blocking=False):
            logger.warning(
                "Database operation still in flight; not closing the "
                "pool under it"
            )
            return
        try:
            self._close_pool_locked()
        finally:
            self._db_operation_lock.release()

    def _close_pool_locked(self):
        pool, self.db_pool = self.db_pool, None
        self.db_connection = None
        self._tables_created = False
        if pool is None:
            return
        try:
            pool.close()
        except AttributeError:
            # Older mysql-connector pools have no close(); dropping the
            # reference lets connections be garbage-collected.
            logger.debug("Connection pool has no close(); releasing it")
        except Error as exc:
            logger.error("Error closing database connections: %s", exc)

    # -- sensors --------------------------------------------------------
    def setup_sensors(self):
        """Initialize Enviro+ sensors, per sensor.

        A missing library is fatal (SensorInitializationError) and is not
        retried. A hardware/constructor failure is retried up to
        SENSOR_RETRY_ATTEMPTS with RETRY_DELAY_SECONDS between attempts,
        then raised as SensorInitializationError. Sensors that already
        initialised (or were injected, e.g. by tests) are never recreated.
        """
        if self.sensors_initialized:
            return
        # Adopt pre-injected sensor objects.
        if self.bme280_sensor is not None:
            self._sensor_state["bme280"] = True
        if self.pms_sensor is not None:
            self._sensor_state["pms5003"] = True
        if self.gas_sensor is not None:
            self._sensor_state["gas"] = True
        if self.light_sensor is not None:
            self._sensor_state["light"] = True

        initializers = (
            ("bme280", self._init_bme280),
            ("pms5003", self._init_pms5003),
            ("gas", self._init_enviroplus),
            ("light", self._init_enviroplus),
        )
        for name, initializer in initializers:
            if self._sensor_state[name]:
                continue
            self._init_sensor_with_retries(name, initializer)

        self.sensors_initialized = True
        logger.info("All sensors initialized successfully")

    def _init_sensor_with_retries(self, name, initializer):
        attempts = self.config.sensor_retry_attempts
        for attempt in range(attempts):
            try:
                initializer()
                return
            except SensorInitializationError:
                raise  # missing library: fatal, retrying cannot help
            except Exception as exc:
                if attempt + 1 >= attempts:
                    self._mark_unhealthy()
                    raise SensorInitializationError(
                        f"Failed to initialize {name} sensor after "
                        f"{attempts} attempt(s): {exc}"
                    ) from exc
                logger.warning(
                    "Initializing %s failed (attempt %d/%d): %s; retrying",
                    name, attempt + 1, attempts, exc,
                )
                if self._wait_interruptible(self.config.retry_delay_seconds):
                    raise SensorInitializationError(
                        f"Sensor initialization interrupted during shutdown"
                    ) from exc

    def _init_bme280(self):
        try:
            import bme280
        except ImportError as exc:
            raise SensorInitializationError(
                "bme280 library not installed; install requirements.txt"
            ) from exc
        sensor_class = getattr(bme280, "BME280", None)
        if sensor_class is None:
            raise SensorInitializationError("bme280 library has no BME280 class")
        self.bme280_sensor = sensor_class()
        self._sensor_state["bme280"] = True

    def _init_pms5003(self):
        module = None
        for module_name in ("pms5003", "pimoroni_pms5003"):
            try:
                module = __import__(module_name)
                break
            except ImportError:
                continue
        if module is None:
            raise SensorInitializationError(
                "PMS5003 library not installed; install requirements.txt"
            )
        sensor_class = getattr(module, "PMS5003", None)
        if sensor_class is None:
            raise SensorInitializationError(
                "PMS5003 library has no PMS5003 class"
            )
        self.pms_sensor = sensor_class()
        self._sensor_state["pms5003"] = True

    def _init_enviroplus(self):
        if self._sensor_state["gas"] and self._sensor_state["light"]:
            return
        try:
            from enviroplus import gas, light
        except ImportError as exc:
            raise SensorInitializationError(
                "enviroplus library not installed; install requirements.txt"
            ) from exc
        self.gas_sensor = gas
        self.light_sensor = light
        self._sensor_state["gas"] = True
        self._sensor_state["light"] = True

    def get_cpu_temperature(self):
        """Raspberry Pi CPU temperature in °C, or None on failure."""
        try:
            with open("/sys/class/thermal/thermal_zone0/temp",
                      encoding="ascii") as handle:
                return float(handle.read().strip()) / 1000.0
        except (OSError, ValueError) as exc:
            logger.warning("CPU temperature read error: %s", exc)
            return None

    def validate_sensor_data(self, data):
        """Return a cleaned copy of `data`, or None if nothing is usable.

        Never mutates the input. Missing/None fields stay None (stored as
        SQL NULL). NaN, infinite, non-numeric and out-of-range values are
        rejected as None for that field and logged; they are never clamped
        to a fabricated boundary value. Returns None when every
        measurement field is None/invalid.
        """
        if not data:
            logger.warning("No sensor data to validate")
            return None
        cleaned = dict(data)
        usable = False
        for field_name in MEASUREMENT_FIELDS:
            if field_name not in cleaned:
                cleaned[field_name] = None
                continue
            value = cleaned[field_name]
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                logger.warning("Invalid %s: %r is not numeric",
                               field_name, value)
                cleaned[field_name] = None
                continue
            value = float(value)
            if not math.isfinite(value):
                logger.warning("Invalid %s: %r is not finite",
                               field_name, value)
                cleaned[field_name] = None
                continue
            minimum, maximum = SENSOR_RANGES[field_name]
            if not minimum <= value <= maximum:
                logger.warning(
                    "%s out of range: %s (expected %s-%s); recording NULL",
                    field_name, value, minimum, maximum,
                )
                cleaned[field_name] = None
                continue
            cleaned[field_name] = value
            usable = True
        if not usable:
            return None
        return cleaned

    def _sensor_pool(self):
        if self._sensor_executor is None:
            # Three groups (I2C, PMS5003, CPU); daemon threads so a
            # wedged read cannot block process exit.
            self._sensor_executor = _DaemonExecutor(
                max_workers=3, thread_name_prefix="sensor-read",
            )
        return self._sensor_executor

    def _submit_sensor_read(self, name, func):
        """Submit a sensor read; None if a previous read is still hung.

        A wedged I2C/serial read cannot be killed in Python, so it is
        abandoned in its daemon thread and that group is skipped until
        the thread returns -- reads never pile up behind a hung bus.
        The group is recorded as hung, which blocks watchdog pings so
        systemd restarts a truly wedged process.
        """
        inflight = self._sensor_inflight.get(name)
        if inflight is not None and not inflight.done():
            logger.warning(
                "%s read still in flight from a previous cycle; "
                "skipping this cycle", name,
            )
            self._hung_sensor_groups.add(name)
            return None
        future = self._sensor_pool().submit(func)
        self._sensor_inflight[name] = future
        self._sensor_inflight_since[name] = time.monotonic()
        self._hung_sensor_groups.discard(name)
        return future

    # Expected fields per sensor, for partial-death health/outcomes.
    _SENSOR_FIELDS = {
        "bme280": ("temperature", "pressure", "humidity"),
        "light": ("light",),
        "gas": ("oxidised", "reduced", "nh3"),
        "pms5003": ("pm1", "pm25", "pm10"),
    }

    def _sensor_outcome(self, name, values):
        """True if every expected field is a valid measurement."""
        return all(
            self._is_valid_measurement(field_name, values.get(field_name))
            for field_name in self._SENSOR_FIELDS[name]
        )

    def _read_i2c_group(self):
        """BME280 + light + gas, serialised on the shared I2C bus.

        These three share one bus (and the Enviro+ gas/light share a
        chip); reading them concurrently from separate threads raced
        bus transactions against each other. They now run sequentially
        in one thread, each still failure-isolated. The PMS5003
        (serial) and CPU temperature (sysfs) have no bus in common
        with them and still run in parallel.
        """
        values = {}
        outcomes = {}
        for name, reader in (
            ("bme280", self._read_bme280),
            ("light", self._read_light),
            ("gas", self._read_gas),
        ):
            result = reader()
            values.update(result)
            outcomes[name] = self._sensor_outcome(name, result)
        values["_outcomes"] = outcomes
        return values

    def _read_pms_group(self):
        values = self._read_pms()
        # Skipped-by-interval is intentional, not a failure.
        values["_outcomes"] = {
            "pms5003": None if self._pms_skipped
            else self._sensor_outcome("pms5003", values)
        }
        return values

    def read_sensors(self):
        """Read all sensors once. Returns a reading dict or None.

        The I2C group (BME280/light/gas, serialised), PMS5003 and CPU
        temperature run concurrently, each bounded by its timeout
        measured from submission: a hung group yields NULLs for its
        fields instead of hanging the logger, and is recorded as hung
        for the watchdog. The dict carries a timezone-aware UTC
        'timestamp', a stable 'reading_uuid' for idempotent inserts,
        and provenance (temperature_raw, humidity_raw,
        compensation_factor, calibration_version) so history can be
        reprocessed after the compensation factor is calibrated.
        """
        budget = (
            float(self.config.sensor_read_timeout_seconds)
            + float(self.config.pms_timeout_seconds) + 60.0
        )
        with self._watchdog_activity("sensor-read", budget):
            return self._read_sensors_once()

    def _read_sensors_once(self):
        metrics = init_metrics()
        metrics["SENSOR_READINGS_TOTAL"].inc()
        timestamp = datetime.now(timezone.utc)
        try:
            if not self.sensors_initialized:
                self.setup_sensors()
        except SensorInitializationError:
            metrics["SENSOR_READINGS_FAILED"].inc()
            self._mark_sensor_unhealthy()
            raise

        groups = (
            ("i2c", self._read_i2c_group,
             self.config.sensor_read_timeout_seconds),
            ("pms5003", self._read_pms_group,
             max(self.config.pms_timeout_seconds,
                 self.config.sensor_read_timeout_seconds)),
            ("cpu_temp", lambda: {"cpu_temp": self._read_cpu_temp()},
             self.config.sensor_read_timeout_seconds),
        )
        futures = {
            name: (self._submit_sensor_read(name, func), timeout)
            for name, func, timeout in groups
        }
        raw = {field_name: None for field_name in MEASUREMENT_FIELDS}
        outcomes = {}
        for name, (future, timeout) in futures.items():
            if future is None:
                # Previous read still hung; group fields stay NULL and
                # the watchdog stays blocked (see _submit_sensor_read).
                if name == "i2c":
                    outcomes.update(
                        {sensor: False
                         for sensor in ("bme280", "light", "gas")}
                    )
                elif name in self._SENSOR_FIELDS:
                    outcomes[name] = False
                continue
            # Timeout from submission, not from when we get here:
            # parallel groups share one wall-clock budget.
            submitted = self._sensor_inflight_since.get(
                name, time.monotonic()
            )
            remaining = timeout - (time.monotonic() - submitted)
            try:
                values = future.result(timeout=max(remaining, 0.0))
            except TimeoutError:
                metrics["SENSOR_TIMEOUTS"].inc()
                self._hung_sensor_groups.add(name)
                logger.warning(
                    "%s read timed out after %.1fs; recording NULLs",
                    name, timeout,
                )
                if name == "i2c":
                    outcomes.update(
                        {sensor: False
                         for sensor in ("bme280", "light", "gas")}
                    )
                elif name in self._SENSOR_FIELDS:
                    outcomes[name] = False
                continue
            except Exception as exc:  # _read_* normally isolate errors
                logger.warning("%s read error: %s", name, exc)
                if name == "i2c":
                    outcomes.update(
                        {sensor: False
                         for sensor in ("bme280", "light", "gas")}
                    )
                elif name in self._SENSOR_FIELDS:
                    outcomes[name] = False
                continue
            self._hung_sensor_groups.discard(name)
            group_outcomes = values.pop("_outcomes", {})
            outcomes.update(group_outcomes)
            raw.update(values)
            for sensor, ok in group_outcomes.items():
                if ok:
                    metrics["SENSOR_LAST_SUCCESS"].labels(
                        sensor=sensor
                    ).set(timestamp.timestamp())
            if name == "cpu_temp" and values.get("cpu_temp") is not None:
                metrics["SENSOR_LAST_SUCCESS"].labels(
                    sensor="cpu_temp"
                ).set(timestamp.timestamp())

        humidity_raw = raw.get("humidity")
        raw_temperature = self._apply_temperature_compensation(raw)

        cleaned = self.validate_sensor_data(raw)
        if cleaned is None:
            logger.error("All sensor readings failed; recording nothing")
            metrics["SENSOR_READINGS_FAILED"].inc()
            self._mark_sensor_unhealthy()
            # Gauges must not keep showing plausible frozen values.
            for gauge in metrics["SENSOR_VALUE_GAUGES"].values():
                gauge.set(float("nan"))
            return None

        cleaned["timestamp"] = timestamp
        cleaned["reading_uuid"] = str(uuid.uuid4())
        cleaned["temperature_raw"] = (
            raw_temperature
            if self._is_valid_measurement("temperature", raw_temperature)
            else None
        )
        cleaned["humidity_raw"] = (
            float(humidity_raw)
            if self._is_valid_measurement("humidity", humidity_raw)
            else None
        )
        cleaned["compensation_factor"] = (
            float(self.cpu_temp_compensation_factor)
            if self.cpu_temp_compensation_factor else None
        )
        cleaned["calibration_version"] = self.config.calibration_version
        gauges = metrics["SENSOR_VALUE_GAUGES"]
        for field_name in MEASUREMENT_FIELDS:
            value = cleaned.get(field_name)
            # NaN, not a frozen last value, when a sensor is down.
            gauges[field_name].set(
                value if value is not None else float("nan")
            )
        gauges["temperature_raw"].set(
            cleaned["temperature_raw"]
            if cleaned["temperature_raw"] is not None else float("nan")
        )
        temperature = cleaned.get("temperature")
        humidity = cleaned.get("humidity")
        derived = {
            "dew_point": (
                dew_point_celsius(temperature, humidity)
                if temperature is not None and humidity is not None
                else None
            ),
            "absolute_humidity": (
                absolute_humidity_g_m3(temperature, humidity)
                if temperature is not None and humidity is not None
                else None
            ),
            "sea_level_pressure": (
                sea_level_pressure_hpa(
                    cleaned.get("pressure"), temperature,
                    self.config.altitude_metres,
                )
                if temperature is not None else None
            ),
        }
        cleaned.update(derived)
        for name, value in derived.items():
            gauges[name].set(value if value is not None else float("nan"))
        metrics["SENSOR_READINGS_SUCCESS"].inc()
        # Partial sensor death: reading kept, health 0 (see
        # _mark_sensor_success). PMS skipped by interval (None) and
        # CPU temperature do not count against sensor health.
        partial = any(ok is False for ok in outcomes.values())
        if partial:
            failed = sorted(
                sensor for sensor, ok in outcomes.items() if ok is False
            )
            logger.warning(
                "Partial sensor failure (%s); health set unhealthy",
                ", ".join(failed),
            )
        self._mark_sensor_success(partial=partial)
        return cleaned

    def _smoothed_cpu_temperature(self, cpu_temperature):
        """Moving average of recent CPU temperatures, or None.

        Only finite, in-range CPU readings enter the history. If this
        cycle's CPU read failed, returns None (the caller then stores
        the raw temperature uncompensated rather than compensating
        against a stale CPU temperature), but the history is kept for
        the next successful read.
        """
        if not self._is_valid_measurement("cpu_temp", cpu_temperature):
            return None
        self._cpu_temp_history.append(float(cpu_temperature))
        return sum(self._cpu_temp_history) / len(self._cpu_temp_history)

    @staticmethod
    def _is_valid_measurement(field_name, value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        value = float(value)
        minimum, maximum = SENSOR_RANGES[field_name]
        return math.isfinite(value) and minimum <= value <= maximum

    def _apply_temperature_compensation(self, raw):
        """Compensate raw temperature/humidity in place; return raw temp.

        corrected = raw - (smoothed_cpu - raw) / factor, then the
        deprecated fixed TEMP_COMPENSATION_FACTOR offset if set.
        Humidity is re-expressed at the corrected temperature (Magnus).
        Applied before validation/storage/metrics so every consumer
        sees the same values. Returns the valid raw temperature (for
        the raw gauge), or None if the raw temperature is not a valid
        measurement (validation below then records NULL; an invalid
        raw value is never "compensated" into range). If compensation
        is enabled but the CPU temperature is unavailable, the raw
        values are left uncompensated (never fabricated).
        """
        raw_temperature = raw.get("temperature")
        if not self._is_valid_measurement("temperature", raw_temperature):
            return None
        raw_temperature = float(raw_temperature)
        corrected = raw_temperature

        factor = self.cpu_temp_compensation_factor
        if factor:
            smoothed_cpu = self._smoothed_cpu_temperature(
                raw.get("cpu_temp")
            )
            if smoothed_cpu is None:
                logger.debug(
                    "CPU temperature unavailable; storing raw BME280 "
                    "temperature %.2f °C uncompensated", raw_temperature,
                )
            else:
                corrected = compensate_temperature(
                    raw_temperature, smoothed_cpu, factor
                )
        if self.temp_compensation_factor:
            corrected -= self.temp_compensation_factor

        if corrected != raw_temperature:
            humidity = raw.get("humidity")
            if self._is_valid_measurement("humidity", humidity):
                raw["humidity"] = correct_humidity(
                    float(humidity), raw_temperature, corrected
                )
            raw["temperature"] = corrected
            logger.debug(
                "Temperature compensation: raw %.2f °C -> %.2f °C "
                "(factor %s, offset %s)",
                raw_temperature, corrected, factor,
                self.temp_compensation_factor,
            )
        return raw_temperature

    def _read_bme280(self):
        try:
            # One compensated sample cycle where the library supports it,
            # instead of three separate bus transactions.
            update = getattr(self.bme280_sensor, "update_sensor", None)
            if callable(update):
                update()
            return {
                "temperature": self.bme280_sensor.get_temperature(),
                "pressure": self.bme280_sensor.get_pressure(),
                "humidity": self.bme280_sensor.get_humidity(),
            }
        except Exception as exc:
            logger.warning("BME280 read error: %s; recording NULLs", exc)
            return {"temperature": None, "pressure": None, "humidity": None}

    def _read_light(self):
        try:
            return {"light": self.light_sensor.read()}
        except Exception as exc:
            logger.warning("Light sensor read error: %s; recording NULL", exc)
            return {"light": None}

    def _read_gas(self):
        try:
            readings = self.gas_sensor.read_all()
            return {
                "oxidised": readings.oxidising,
                "reduced": readings.reducing,
                "nh3": readings.nh3,
            }
        except Exception as exc:
            logger.warning("Gas sensor read error: %s; recording NULLs", exc)
            return {"oxidised": None, "reduced": None, "nh3": None}

    def _read_pms(self):
        """PMS5003 fields, or None on failure/skip (never fabricated 0.0).

        PMS_READING_INTERVAL_SECONDS (default 0 = every reading) can
        sample the PMS5003 less often to extend fan/laser life. On
        skipped cycles the PM fields are None, not stale reused values.
        Caveat: a PMS5003 needs warm-up after power-on for stable
        readings, so very long intervals trade accuracy for longevity.
        The read is bounded by PMS_TIMEOUT_SECONDS: via the sensor's
        own timeout where the library supports it, and always by the
        caller's thread timeout in read_sensors().
        """
        empty = {"pm1": None, "pm25": None, "pm10": None}
        self._pms_skipped = False
        interval = self.pms_reading_interval_seconds or 0
        now = time.monotonic()
        if (
            interval > 0
            and self._last_pms_attempt_monotonic is not None
            and now - self._last_pms_attempt_monotonic < interval
        ):
            self._pms_skipped = True
            return empty
        self._last_pms_attempt_monotonic = now
        try:
            set_timeout = getattr(self.pms_sensor, "set_timeout", None)
            if callable(set_timeout):
                set_timeout(self.config.pms_timeout_seconds)
            pm_data = self.pms_sensor.read()
            return {
                "pm1": pm_data.pm_ug_per_m3(1),
                "pm25": pm_data.pm_ug_per_m3(2.5),
                "pm10": pm_data.pm_ug_per_m3(10),
            }
        except Exception as exc:
            logger.warning("PMS5003 read error: %s; recording NULLs", exc)
            return empty

    def _read_cpu_temp(self):
        try:
            return self.get_cpu_temperature()
        except Exception as exc:
            logger.warning("CPU temperature read error: %s", exc)
            return None

    # -- database -------------------------------------------------------
    @staticmethod
    def _check_deadline(deadline, what):
        if deadline is not None and time.monotonic() >= deadline:
            raise DatabaseConnectionError(
                f"{what} aborted: shutdown deadline exceeded"
            )

    def setup_database(self, deadline=None, interruptible=None):
        """Create the connection pool (closing any old pool first) and
        ensure the schema exists.

        Retries up to DB_RETRY_ATTEMPTS total attempts with exponential
        backoff + jitter based on DB_RETRY_DELAY. `deadline`
        (monotonic, shutdown flush) is enforced inside the work, not
        just between attempts: it is checked before every attempt,
        caps the pool connection/read/write timeouts and the session
        statement timeout, and caps the backoff sleep. Without a
        caller deadline an internal 60s budget bounds the retry loop
        (watchdog activity is refreshed between migration statements,
        with a long budget for DDL). Raises DatabaseConnectionError
        after the final attempt.
        """
        attempts = self.config.db_retry_attempts
        explicit_deadline = deadline
        if interruptible is None:
            # A caller-supplied deadline means shutdown flush, where the
            # stop event is already set and must not abort the attempt.
            interruptible = deadline is None
        if deadline is None:
            deadline = time.monotonic() + 60.0
        with self._watchdog_activity(
            "database-setup", self._db_activity_budget(explicit_deadline)
        ):
            return self._setup_database_attempts(
                attempts, deadline, explicit_deadline, interruptible
            )

    def _setup_database_attempts(
            self, attempts, deadline, explicit_deadline, interruptible):
        last_error = None
        for attempt in range(attempts):
            if time.monotonic() >= deadline:
                last_error = DatabaseConnectionError(
                    "database setup deadline exceeded"
                )
                break
            try:
                self.close_database_connections()
                db_config = self.db_config
                if explicit_deadline is not None:
                    # Cap connector timeouts at the remaining shutdown
                    # budget so one attempt cannot overrun it. This
                    # pool is closed at the end of shutdown.
                    remaining = max(
                        explicit_deadline - time.monotonic(), 0.0
                    )
                    cap = max(1, int(remaining))
                    db_config = dict(db_config)
                    db_config["connection_timeout"] = min(
                        db_config["connection_timeout"], cap
                    )
                    db_config["read_timeout"] = min(
                        db_config["read_timeout"], cap
                    )
                    db_config["write_timeout"] = min(
                        db_config["write_timeout"], cap
                    )
                self.db_pool = pooling.MySQLConnectionPool(**db_config)
                self.create_table_if_not_exists(
                    deadline=explicit_deadline
                )
                logger.info("Connected to MySQL database")
                return
            except (Error, DatabaseConnectionError) as exc:
                last_error = exc
                self.close_database_connections()
                init_metrics()["DB_CONNECTION_RETRIES"].inc()
                logger.error(
                    "Database connection error (attempt %d/%d): %s",
                    attempt + 1, attempts, exc,
                )
                if attempt + 1 >= attempts:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                delay = min(
                    _backoff_delay(self.config.db_retry_delay, attempt),
                    remaining,
                )
                logger.info("Retrying database connection in %.1f seconds",
                            delay)
                if interruptible:
                    if self._wait_interruptible(delay):
                        break
                else:
                    time.sleep(delay)
                self._refresh_watchdog_activity(
                    self._db_activity_budget(explicit_deadline)
                )
        self._mark_unhealthy()
        raise DatabaseConnectionError(
            f"Failed to connect to database after {attempts} attempt(s): "
            f"{last_error}"
        )

    def get_db_connection(self, deadline=None):
        """Borrow a connection from the pool. Never recursive.

        Creates the pool if needed (bounded by `deadline` when given).
        If borrowing fails, the pool is invalidated (closed) and
        DatabaseConnectionError is raised so the caller can apply its
        backoff policy instead of recursing. Callers must close() the
        connection to return it to the pool.
        """
        self._check_deadline(deadline, "database connection")
        if self.db_pool is None:
            self.setup_database(deadline=deadline)
        self._check_deadline(deadline, "database connection")
        try:
            return self.db_pool.get_connection()
        except Error as exc:
            logger.error("Error getting connection from pool: %s", exc)
            self.close_database_connections()
            raise DatabaseConnectionError(
                f"Could not borrow a pooled connection: {exc}"
            ) from exc

    def _set_statement_timeout(self, cursor, deadline=None):
        """Bound server-side statement time where supported (MariaDB).

        Capped at the remaining shutdown budget when `deadline` is
        given, so a statement cannot outlive the flush deadline.
        MySQL has no max_statement_time; the connector read/write
        timeouts (also capped for shutdown pools) bound those servers.
        """
        timeout = float(self.config.db_statement_timeout_seconds)
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DatabaseConnectionError(
                    "statement aborted: shutdown deadline exceeded"
                )
            timeout = min(timeout, remaining)
        try:
            cursor.execute(
                "SET SESSION max_statement_time = %s", (timeout,),
            )
        except Error:
            pass
        return timeout

    @staticmethod
    def _cap_connection_timeouts(conn, deadline):
        """Cap connector read/write timeouts at the shutdown budget.

        The pool's timeouts are fixed at creation (statement timeout,
        default 30s > the 20s shutdown budget); on MySQL, which has no
        max_statement_time, they are the only bound. The connection
        properties are settable per borrowed connection; the pool is
        closed at the end of shutdown, so nothing needs restoring.
        """
        if deadline is None:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise DatabaseConnectionError(
                "database work aborted: shutdown deadline exceeded"
            )
        cap = max(1, int(remaining))
        for attribute in ("read_timeout", "write_timeout"):
            try:
                current = getattr(conn, attribute)
                if isinstance(current, (int, float)) and current > cap:
                    setattr(conn, attribute, cap)
            except (AttributeError, Error, ValueError):
                pass

    @staticmethod
    def _table_columns(cursor, table):
        cursor.execute(
            "SELECT COLUMN_NAME, IS_NULLABLE FROM "
            "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
            "AND TABLE_NAME = %s",
            (table,),
        )
        rows = cursor.fetchall() or []
        return {
            str(row[0]): str(row[1]).upper()
            for row in rows if row and row[0]
        }

    def create_table_if_not_exists(self, deadline=None):
        """Create/migrate the schema to SCHEMA_VERSION.

        CREATE TABLE IF NOT EXISTS never alters an existing table, so
        existing installs are migrated explicitly: missing columns are
        added, measurement columns are made NULLable, the
        reading_uuid unique index is verified (uniqueness and column)
        or corrected, and the schema version is recorded. The runtime
        user deliberately has no CREATE/ALTER privilege: if a table is
        missing or migration is needed but not permitted, this raises
        a clear DatabaseConnectionError telling the operator to import
        connectDB.sql as admin, instead of carrying on and failing
        every insert forever. Watchdog activity is refreshed between
        statements so a long migration is not false-killed.
        """
        if self._tables_created and self.db_pool is not None:
            return
        conn = None
        cursor = None
        try:
            conn = self.get_db_connection(deadline=deadline)
            self._cap_connection_timeouts(conn, deadline)
            cursor = conn.cursor()
            self._set_statement_timeout(cursor, deadline=deadline)
            for statement in (
                CREATE_SENSOR_READINGS_TABLE_SQL,
                CREATE_SENSOR_DAILY_STATS_TABLE_SQL,
                CREATE_SCHEMA_VERSION_TABLE_SQL,
            ):
                self._check_deadline(deadline, "schema creation")
                self._refresh_watchdog_activity(
                    self._schema_activity_budget(deadline)
                )
                try:
                    cursor.execute(statement)
                except Error as exc:
                    if getattr(exc, "errno", None) not in (1142, 1143, 1227):
                        raise
                    logger.warning(
                        "No CREATE privilege (%s); verifying the "
                        "existing schema instead", exc,
                    )
            self._migrate_schema(cursor, deadline=deadline)
            self._check_deadline(deadline, "schema creation")
            conn.commit()
            self._tables_created = True
        except DatabaseConnectionError:
            raise
        except Error as exc:
            logger.error("Error creating/migrating tables: %s", exc)
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def _migrate_schema(self, cursor, deadline=None):
        readings = self._table_columns(cursor, "sensor_readings")
        daily = self._table_columns(cursor, "sensor_daily_stats")
        missing_tables = [
            table for table, columns in (
                ("sensor_readings", readings),
                ("sensor_daily_stats", daily),
            ) if not columns
        ]
        if missing_tables:
            # Both tables missing is the real no-CREATE-privilege case
            # (fresh database, connectDB.sql never imported): fail
            # clearly here instead of silently succeeding and then
            # failing every insert forever.
            raise DatabaseConnectionError(
                "Required table(s) "
                + ", ".join(missing_tables)
                + " missing and the runtime user cannot create them; "
                "import connectDB.sql as a database admin"
            )
        missing_base = [
            f"sensor_readings.{column}"
            for column in ("id", "timestamp") if column not in readings
        ] + [
            "sensor_daily_stats.date" if "date" not in daily else None
        ]
        missing_base = [item for item in missing_base if item]
        if missing_base:
            raise DatabaseConnectionError(
                "Required column(s) "
                + ", ".join(missing_base)
                + " missing; the schema cannot be migrated safely, "
                "import connectDB.sql as a database admin"
            )

        # One multi-spec ALTER per table instead of one statement (and
        # one table rebuild) per column.
        readings_specs = []
        for column, definition in _READINGS_V2_COLUMNS.items():
            if column not in readings:
                readings_specs.append(
                    f"ADD COLUMN {column} {definition}"
                )
        for column in MEASUREMENT_FIELDS:
            if column not in readings:
                readings_specs.append(f"ADD COLUMN {column} FLOAT NULL")
            elif readings.get(column) == "NO":
                readings_specs.append(f"MODIFY {column} FLOAT NULL")

        # Verify the named index really is UNIQUE on reading_uuid
        # alone; an index that merely exists (non-unique, or on the
        # wrong column) does not make inserts idempotent.
        cursor.execute(
            "SELECT NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX FROM "
            "information_schema.STATISTICS WHERE "
            "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = "
            "'sensor_readings' AND INDEX_NAME = "
            "'uq_sensor_readings_reading_uuid' ORDER BY SEQ_IN_INDEX"
        )
        index_rows = cursor.fetchall() or []
        index_ok = (
            len(index_rows) == 1
            and int(index_rows[0][0]) == 0
            and str(index_rows[0][1]) == "reading_uuid"
        )
        if not index_ok:
            if index_rows:
                readings_specs.append(
                    "DROP INDEX uq_sensor_readings_reading_uuid"
                )
            readings_specs.append(
                "ADD UNIQUE INDEX uq_sensor_readings_reading_uuid "
                "(reading_uuid)"
            )

        daily_specs = []
        if "reading_count" not in daily:
            daily_specs.append(
                "ADD COLUMN reading_count "
                "INT UNSIGNED NOT NULL DEFAULT 0"
            )
        for column, definition in _DAILY_V2_COLUMNS.items():
            if column not in daily:
                daily_specs.append(f"ADD COLUMN {column} {definition}")

        statements = []
        if readings_specs:
            statements.append(
                "ALTER TABLE sensor_readings "
                + ", ".join(readings_specs)
            )
        if daily_specs:
            statements.append(
                "ALTER TABLE sensor_daily_stats "
                + ", ".join(daily_specs)
            )
        for statement in statements:
            self._check_deadline(deadline, "schema migration")
            self._refresh_watchdog_activity(
                self._schema_activity_budget(deadline)
            )
            try:
                cursor.execute(statement)
            except Error as exc:
                if getattr(exc, "errno", None) in (1142, 1143, 1227):
                    raise DatabaseConnectionError(
                        "Schema migration to v%d is needed but the "
                        "runtime user has no ALTER privilege; import "
                        "connectDB.sql as a database admin (%s)"
                        % (SCHEMA_VERSION, exc)
                    ) from exc
                if getattr(exc, "errno", None) == 1062:
                    raise DatabaseConnectionError(
                        "Cannot add the reading_uuid unique index: "
                        "duplicate reading_uuid values already exist; "
                        "deduplicate sensor_readings, then import "
                        "connectDB.sql as a database admin (%s)" % exc
                    ) from exc
                raise
        if statements:
            logger.info(
                "Migrated schema to v%d (%d statement(s))",
                SCHEMA_VERSION, len(statements),
            )
        try:
            cursor.execute(
                "INSERT INTO sensor_schema_version (id, version) "
                "VALUES (1, %s) ON DUPLICATE KEY UPDATE "
                "version = GREATEST(version, %s)",
                (SCHEMA_VERSION, SCHEMA_VERSION),
            )
        except Error as exc:
            # Version table is bookkeeping; columns above are the truth.
            logger.warning("Cannot record schema version: %s", exc)

    @staticmethod
    def _insert_timestamp(reading):
        """UTC wall time for the DATETIME column.

        Aware timestamps are converted to UTC; naive ones are assumed to
        already be UTC (documented contract). Missing timestamps (legacy
        callers) fall back to now, UTC.
        """
        timestamp = reading.get("timestamp")
        if timestamp is None:
            return datetime.now(timezone.utc).replace(tzinfo=None)
        if timestamp.tzinfo is not None:
            return timestamp.astimezone(timezone.utc).replace(tzinfo=None)
        return timestamp

    def log_to_database(self, sensor_data):
        """Spool + queue a reading; flush when full or too old.

        The reading is persisted to the on-disk spool first (power-loss
        safe), then queued in a bounded deque. Beyond
        MAX_QUEUED_READINGS the oldest readings are dropped from both,
        logged and counted.
        """
        if not sensor_data:
            return False
        self._load_spool()
        reading = dict(sensor_data)
        reading.setdefault("reading_uuid", str(uuid.uuid4()))
        spool = self._get_spool()
        if spool is not None:
            try:
                spool.add(reading)
            except sqlite3.Error as exc:
                logger.error("Cannot spool reading: %s", exc)
        with self._batch_lock:
            self._ensure_deque_locked()
            if not self.batch_data:
                self._batch_enqueued_monotonic = time.monotonic()
            if reading["reading_uuid"] not in self._queued_uuids:
                self.batch_data.append(reading)
                self._queued_uuids.add(reading["reading_uuid"])
            self._trim_queue_locked()
            should_flush = len(self.batch_data) >= self.max_batch_size or \
                self._batch_is_stale()
        self._update_queue_metrics()
        if should_flush:
            return self._insert_batch()
        return True

    def _batch_is_stale(self):
        if not self.batch_data or not self.batch_max_age_seconds:
            return False
        if self._batch_enqueued_monotonic is None:
            return False
        age = time.monotonic() - self._batch_enqueued_monotonic
        return age >= self.batch_max_age_seconds

    def maybe_flush(self):
        """Flush if the batch reached its size or max age."""
        self._load_spool()
        with self._batch_lock:
            self._ensure_deque_locked()
            due = bool(self.batch_data) and (
                len(self.batch_data) >= self.max_batch_size
                or self._batch_is_stale()
            )
        if due:
            return self._insert_batch()
        return True

    def flush_batch(self):
        """Force one insert attempt for any queued readings."""
        self._load_spool()
        if self.batch_data:
            return self._insert_batch(force=True)
        return True

    # Errors that mean "this row can never be inserted" (bad data /
    # constraint), as opposed to transient connection/server failures.
    _POISON_ERRNOS = frozenset({
        1048, 1264, 1265, 1292, 1364, 1366, 1406, 1452, 1690,
    })

    @classmethod
    def _is_poison_error(cls, exc):
        return getattr(exc, "errno", None) in cls._POISON_ERRNOS

    def _reading_values(self, reading):
        return (
            reading.get("reading_uuid") or str(uuid.uuid4()),
            self._insert_timestamp(reading),
            reading.get("temperature"),
            reading.get("temperature_raw"),
            reading.get("pressure"),
            reading.get("humidity"),
            reading.get("humidity_raw"),
            reading.get("light"),
            reading.get("oxidised"),
            reading.get("reduced"),
            reading.get("nh3"),
            reading.get("pm1"),
            reading.get("pm25"),
            reading.get("pm10"),
            reading.get("cpu_temp"),
            reading.get("compensation_factor"),
            reading.get("calibration_version"),
        )

    def _insert_snapshot(self, conn, cursor, snapshot, deadline=None):
        """Insert a snapshot, splitting around poison rows.

        Returns (inserted, dead_lettered) reading lists. Transient
        errors raise; permanently rejected single rows are returned as
        dead-lettered so one bad row cannot block the whole queue.

        The whole snapshot is one transaction with one commit:
        splitting uses SAVEPOINTs (rolled back per poison chunk)
        instead of committing every successful chunk, so a poison row
        in a large backlog costs statements, not a commit/fsync per
        chunk. If the shutdown deadline passes mid-split the
        transaction is rolled back and DatabaseConnectionError raised;
        nothing is half-recorded and the spool retains every reading
        (retries are idempotent by reading_uuid regardless).
        """
        if not snapshot:
            return [], []
        self._check_deadline(deadline, "database insert")
        try:
            cursor.executemany(
                INSERT_READING_SQL,
                [self._reading_values(r) for r in snapshot],
            )
        except Error as exc:
            self._rollback_quietly(conn)
            if not self._is_poison_error(exc):
                raise
            if len(snapshot) == 1:
                logger.error(
                    "Reading %s permanently rejected (%s); "
                    "dead-lettering it",
                    snapshot[0].get("reading_uuid"), exc,
                )
                return [], list(snapshot)
            midpoint = len(snapshot) // 2
            try:
                inserted_a, dead_a = self._insert_chunk_savepoint(
                    conn, cursor, snapshot[:midpoint], deadline
                )
                inserted_b, dead_b = self._insert_chunk_savepoint(
                    conn, cursor, snapshot[midpoint:], deadline
                )
                inserted = inserted_a + inserted_b
                dead = dead_a + dead_b
            except BaseException:
                self._rollback_quietly(conn)
                raise
            try:
                self._check_deadline(deadline, "database insert")
                conn.commit()
            except BaseException:
                self._rollback_quietly(conn)
                raise
            return inserted, dead
        try:
            self._check_deadline(deadline, "database insert")
            conn.commit()
        except BaseException:
            self._rollback_quietly(conn)
            raise
        return list(snapshot), []

    @staticmethod
    def _rollback_quietly(conn):
        try:
            if conn.is_connected():
                conn.rollback()
        except Error:
            pass

    def _insert_chunk_savepoint(self, conn, cursor, chunk, deadline):
        """Insert a chunk under a savepoint, splitting poison rows."""
        self._check_deadline(deadline, "database insert")
        self._refresh_watchdog_activity(
            self._db_activity_budget(deadline)
        )
        self._savepoint_counter += 1
        savepoint = f"sp_poison_{self._savepoint_counter}"
        cursor.execute(f"SAVEPOINT {savepoint}")  # nosec B608
        try:
            cursor.executemany(
                INSERT_READING_SQL,
                [self._reading_values(r) for r in chunk],
            )
        except Error as exc:
            cursor.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")  # nosec B608
            cursor.execute(f"RELEASE SAVEPOINT {savepoint}")  # nosec B608
            if not self._is_poison_error(exc):
                raise
            if len(chunk) == 1:
                logger.error(
                    "Reading %s permanently rejected (%s); "
                    "dead-lettering it",
                    chunk[0].get("reading_uuid"), exc,
                )
                return [], list(chunk)
            midpoint = len(chunk) // 2
            inserted_a, dead_a = self._insert_chunk_savepoint(
                conn, cursor, chunk[:midpoint], deadline
            )
            inserted_b, dead_b = self._insert_chunk_savepoint(
                conn, cursor, chunk[midpoint:], deadline
            )
            return inserted_a + inserted_b, dead_a + dead_b
        cursor.execute(f"RELEASE SAVEPOINT {savepoint}")  # nosec B608
        return list(chunk), []

    def _insert_batch(self, force=False, deadline=None):
        """Insert queued readings; keep them (spooled) on transient error.

        The batch lock is held only to snapshot/remove readings, never
        across database I/O. One insert runs at a time.
        """
        if not self._insert_lock.acquire(blocking=False):
            return False
        try:
            return self._insert_batch_locked(force=force, deadline=deadline)
        finally:
            self._insert_lock.release()

    def _insert_batch_locked(self, force=False, deadline=None):
        with self._batch_lock:
            self._ensure_deque_locked()
            if not self.batch_data:
                return True
            if not force and \
                    time.monotonic() < self._next_insert_retry_monotonic:
                logger.debug(
                    "DB insert deferred until retry backoff expires "
                    "(%d reading(s) queued)", len(self.batch_data),
                )
                return False
            snapshot = list(self.batch_data)
        if deadline is not None and time.monotonic() >= deadline:
            return False

        conn = None
        cursor = None
        try:
            with self._watchdog_activity(
                "database-insert", self._db_activity_budget(deadline)
            ), self._db_operation_lock:
                conn = self.get_db_connection(deadline=deadline)
                self._cap_connection_timeouts(conn, deadline)
                cursor = conn.cursor()
                self._set_statement_timeout(cursor, deadline=deadline)
                inserted, dead = self._insert_snapshot(
                    conn, cursor, snapshot, deadline=deadline
                )
        except (Error, DatabaseConnectionError) as exc:
            logger.error("Batch database error: %s", exc)
            init_metrics()["DB_INSERTS_FAILED"].inc(len(snapshot))
            self._mark_db_unhealthy()
            self._consecutive_insert_failures += 1
            delay = _backoff_delay(
                self.config.db_retry_delay,
                self._consecutive_insert_failures - 1,
            )
            self._next_insert_retry_monotonic = time.monotonic() + delay
            logger.warning(
                "Keeping %d queued reading(s); next DB retry in %.1fs",
                len(self.batch_data), delay,
            )
            return False
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

        done_uuids = {
            r.get("reading_uuid") for r in inserted + dead
        }
        spool = self._get_spool()
        if spool is not None:
            try:
                spool.remove(
                    [r.get("reading_uuid") for r in inserted]
                )
                if dead:
                    # One commit for all dead-lettered rows.
                    spool.dead_letter_many(
                        [r.get("reading_uuid") for r in dead],
                        "permanently rejected by database",
                    )
            except sqlite3.Error as exc:
                logger.error("Cannot update reading spool: %s", exc)
        with self._batch_lock:
            self._ensure_deque_locked()
            self.batch_data = deque(
                r for r in self.batch_data
                if r.get("reading_uuid") not in done_uuids
            )
            self._batch_identity = id(self.batch_data)
            self._queued_uuids -= done_uuids
            if not self.batch_data:
                self._batch_enqueued_monotonic = None
        self._consecutive_insert_failures = 0
        self._next_insert_retry_monotonic = 0.0
        metrics = init_metrics()
        metrics["DB_INSERTS_TOTAL"].inc(len(inserted))
        if dead:
            metrics["DEAD_LETTERED"].inc(len(dead))
        self._mark_db_success()
        self._update_queue_metrics()
        logger.debug(
            "Logged %d readings (%d dead-lettered)",
            len(inserted), len(dead),
        )
        return True

    # -- maintenance: daily rollup + retention --------------------------
    def rollup_daily_stats(self, target_date=None):
        """Roll up one UTC day (default: yesterday). Idempotent."""
        if target_date is None:
            target_date = datetime.now(timezone.utc).date() - timedelta(days=1)
        start = datetime.combine(target_date, dt_time.min)
        end = start + timedelta(days=1)
        return self._execute_maintenance(
            ROLLUP_DAILY_STATS_SQL, (start, end), "daily rollup"
        )

    def rollup_missing_daily_stats(self, limit=366):
        """Backfill every completed day that has readings but no summary.

        Returns (days_rolled_up, complete). Retention must not prune
        until this reports complete, otherwise a Pi that was off for a
        weekend would lose those days' raw rows un-summarised.

        Range-based instead of scanning every reading: MIN/MAX
        timestamp (index endpoints) bound the candidate days, one
        range query fetches existing summary dates, and each missing
        day is probed with an indexed timestamp-range EXISTS. With
        summaries up to date this touches no reading rows at all,
        however large sensor_readings grows.
        """
        today = datetime.now(timezone.utc).date()
        today_start = datetime.combine(today, dt_time.min)
        rows = self._query_maintenance(
            "SELECT MIN(timestamp), MAX(timestamp) FROM sensor_readings "
            "WHERE timestamp < %s",
            (today_start,),
            "rollup backfill range",
        )
        if not rows or rows[0][0] is None or rows[0][1] is None:
            return 0, True
        first_day = rows[0][0]
        last_day = rows[0][1]
        if isinstance(first_day, datetime):
            first_day = first_day.date()
        if isinstance(last_day, datetime):
            last_day = last_day.date()
        if not isinstance(first_day, date) \
                or not isinstance(last_day, date) \
                or last_day < first_day:
            return 0, True
        last_day = min(last_day, today - timedelta(days=1))
        summary_rows = self._query_maintenance(
            "SELECT date FROM sensor_daily_stats "
            "WHERE date >= %s AND date <= %s",
            (first_day, last_day),
            "rollup backfill summaries",
        )
        summarised = set()
        for row in summary_rows or []:
            value = row[0]
            if isinstance(value, datetime):
                value = value.date()
            if isinstance(value, date):
                summarised.add(value)
        days = []
        day = first_day
        while day <= last_day and len(days) <= limit:
            if day not in summarised:
                self._refresh_watchdog_activity(
                    self._db_activity_budget()
                )
                start = datetime.combine(day, dt_time.min)
                exists = self._query_maintenance(
                    "SELECT 1 FROM sensor_readings "
                    "WHERE timestamp >= %s AND timestamp < %s LIMIT 1",
                    (start, start + timedelta(days=1)),
                    "rollup backfill day probe",
                )
                if exists:
                    days.append(day)
            day += timedelta(days=1)
        complete = len(days) <= limit and day > last_day
        for rollup_day in days[:limit]:
            self._refresh_watchdog_activity(self._db_activity_budget())
            self.rollup_daily_stats(rollup_day)
        if days:
            logger.info(
                "Daily rollup backfilled %d day(s)%s",
                min(len(days), limit),
                "" if complete else " (more remain)",
            )
        return min(len(days), limit), complete

    def cleanup_old_data(self):
        """Delete raw readings older than RETENTION_DAYS, in batches.

        Callers must backfill the daily rollup first (see
        maybe_run_maintenance); this method only prunes.
        """
        retention = self.config.retention_days
        if retention <= 0:
            return 0
        cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - \
            timedelta(days=retention)
        total_deleted = 0
        for _ in range(100):
            self._refresh_watchdog_activity(self._db_activity_budget())
            deleted = self._execute_maintenance(
                "DELETE FROM sensor_readings WHERE timestamp < %s LIMIT 1000",
                (cutoff,), "retention cleanup",
            )
            total_deleted += deleted
            if deleted < 1000:
                break
        if total_deleted:
            logger.info(
                "Retention cleanup deleted %d reading(s) older than %d days",
                total_deleted, retention,
            )
        return total_deleted

    def _query_maintenance(self, sql, params, description):
        conn = None
        cursor = None
        try:
            with self._watchdog_activity(
                "maintenance", self._db_activity_budget()
            ), self._db_operation_lock:
                conn = self.get_db_connection()
                cursor = conn.cursor()
                self._set_statement_timeout(cursor)
                cursor.execute(sql, params)
                return cursor.fetchall()
        except (Error, DatabaseConnectionError) as exc:
            raise DatabaseConnectionError(
                f"{description} failed: {exc}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def _execute_maintenance(self, sql, params, description):
        conn = None
        cursor = None
        try:
            with self._watchdog_activity(
                "maintenance", self._db_activity_budget()
            ), self._db_operation_lock:
                conn = self.get_db_connection()
                cursor = conn.cursor()
                self._set_statement_timeout(cursor)
                cursor.execute(sql, params)
                rowcount = cursor.rowcount if isinstance(
                    cursor.rowcount, int
                ) and cursor.rowcount > 0 else 0
                conn.commit()
                return rowcount
        except (Error, DatabaseConnectionError) as exc:
            if conn is not None:
                try:
                    if conn.is_connected():
                        conn.rollback()
                except Error:
                    pass
            raise DatabaseConnectionError(
                f"{description} failed: {exc}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def maybe_run_maintenance(self):
        """Backfill rollups, then prune. At most daily; hourly on failure."""
        now = time.monotonic()
        if now < self._next_maintenance_monotonic:
            return False
        if self.db_pool is None:
            self._next_maintenance_monotonic = now + 60.0
            return False
        if now < self._next_insert_retry_monotonic:
            self._next_maintenance_monotonic = now + MAINTENANCE_RETRY_SECONDS
            return False
        try:
            # Activity refreshed between statements/days inside, so a
            # long backfill keeps watchdog pings flowing; a single
            # statement overrunning its timeout budget stops them.
            with self._watchdog_activity(
                "maintenance", self._db_activity_budget()
            ):
                _, complete = self.rollup_missing_daily_stats()
                if complete:
                    self.cleanup_old_data()
            if not complete:
                logger.warning(
                    "Rollup backfill incomplete; skipping retention "
                    "pruning so un-summarised rows are not deleted"
                )
        except Exception as exc:
            logger.warning("Daily maintenance failed: %s", exc)
            self._next_maintenance_monotonic = now + MAINTENANCE_RETRY_SECONDS
            return False
        self._next_maintenance_monotonic = now + MAINTENANCE_INTERVAL_SECONDS
        return True

    # -- async wrappers ---------------------------------------------------
    def _get_executor(self):
        if self._executor is None:
            self._executor = _DaemonExecutor(
                max_workers=self.config.async_executor_workers,
                thread_name_prefix="sensor-logger",
            )
        return self._executor

    async def _run_in_executor(self, func, *args):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._get_executor(), func, *args)

    async def read_sensors_async(self):
        """Async read_sensors: blocking sensor I/O in the bounded executor."""
        return await self._run_in_executor(self.read_sensors)

    async def log_to_database_async(self, sensor_data):
        """Async log_to_database: blocking DB I/O in the bounded executor."""
        return await self._run_in_executor(self.log_to_database, sensor_data)

    async def flush_batch_async(self):
        """Async flush_batch, awaited by the caller."""
        return await self._run_in_executor(self.flush_batch)

    # -- main loops -------------------------------------------------------
    def _start_prometheus(self):
        if not self.enable_prometheus or self._prometheus_started:
            return
        port = self.config.prometheus_port
        try:
            # Bind the configured port directly: probing first races with
            # other processes and silently moving ports breaks scrapers.
            start_http_server(port, addr=self.config.prometheus_bind_address)
        except OSError as exc:
            logger.error(
                "Cannot start Prometheus metrics server on %s:%d (%s); "
                "continuing without metrics endpoint",
                self.config.prometheus_bind_address, port, exc,
            )
            self.enable_prometheus = False
            return
        self._prometheus_started = True
        logger.info("Starting Prometheus metrics server on port %d", port)

    def run(self):
        """Run the logger until stopped. Fatal config/sensor errors
        propagate; database outages are handled by queue + backoff."""
        configure_logging(self.config)
        init_metrics()
        self._install_signal_handlers()
        self._stop_event.clear()
        self._shutdown_done = False
        self._shutdown_deadline_monotonic = None
        self._ready_sent = False
        self._spool_closed = False
        self._touch_loop_heartbeat()
        logger.info(
            "Starting %ssensor logger (version %s)...",
            "async " if self.use_async else "", VERSION,
        )
        logger.info("Reading interval: %s seconds", self.reading_interval)
        logger.info(
            "Connection pooling: enabled with %s connections",
            self.config.connection_pool_size,
        )
        self._start_prometheus()
        self._load_spool()
        self.running = True
        # No READY yet: it is sent by the loop after sensor init and
        # the first usable reading. The pinger only pings after that.
        self._start_watchdog_pinger()
        try:
            if self.use_async:
                self._run_async()
            else:
                self._run_sync()
        except KeyboardInterrupt:
            logger.info("Stopping sensor logger...")
        finally:
            self.running = False
            # Flush once (bounded) and close once; no-op if the async
            # loop already did its shutdown flush.
            self.close()

    def _run_sync(self):
        """Synchronous main loop with monotonic deadline scheduling.

        Deadlines are computed from a monotonic clock so wall-clock
        changes and per-cycle work do not drift the cadence; if a cycle
        overruns, the next deadline is rebased instead of bursting to
        catch up.
        """
        interval = max(float(self.reading_interval), 0.0)
        deadline = time.monotonic()
        while not self._stop_event.is_set():
            self._touch_loop_heartbeat()
            self._notify_watchdog()
            try:
                sensor_data = self.read_sensors()
                self._maybe_send_ready(sensor_data)
                if sensor_data:
                    self.log_to_database(sensor_data)
                self.maybe_flush()
                self.maybe_run_maintenance()
            except (SensorInitializationError, DatabaseConfigError):
                raise  # fatal: exit clearly, do not retry-loop
            except KeyboardInterrupt:
                break
            except Exception as exc:
                logger.error("Unexpected error: %s", exc)
                self._mark_unhealthy()
            deadline += interval
            now = time.monotonic()
            if deadline <= now:
                deadline = now + interval if interval else now
            if self._wait_interruptible(deadline - now):
                break
        logger.info("Sensor logger stopped")

    def _run_async(self):
        """Asynchronous main loop (asyncio.run owns the event loop)."""
        try:
            asyncio.run(self._async_main())
        except KeyboardInterrupt:
            logger.info("Stopping async sensor logger...")

    async def _async_main(self):
        interval = max(float(self.reading_interval), 0.0)
        deadline = time.monotonic()
        cancelled = False
        try:
            while not self._stop_event.is_set():
                self._touch_loop_heartbeat()
                self._notify_watchdog()
                try:
                    sensor_data = await self.read_sensors_async()
                    self._maybe_send_ready(sensor_data)
                    if sensor_data:
                        await self.log_to_database_async(sensor_data)
                    await self._run_in_executor(self.maybe_flush)
                    await self._run_in_executor(self.maybe_run_maintenance)
                except (SensorInitializationError, DatabaseConfigError):
                    raise  # fatal: exit clearly, do not retry-loop
                except asyncio.CancelledError:
                    cancelled = True
                    raise
                except Exception as exc:
                    logger.error("Unexpected async error: %s", exc)
                    self._mark_unhealthy()
                deadline += interval
                now = time.monotonic()
                if deadline <= now:
                    deadline = now + interval if interval else now
                # Chunked sleep so the stop event is noticed promptly
                # and the heartbeat/watchdog stay fresh through a long
                # READING_INTERVAL (the pinger thread also covers the
                # executor-bound parts of the cycle).
                while not self._stop_event.is_set():
                    self._touch_loop_heartbeat()
                    self._notify_watchdog()
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    await asyncio.sleep(min(remaining, 0.5))
        except asyncio.CancelledError:
            cancelled = True
            self._stop_event.set()
            raise
        finally:
            # Awaited, bounded shutdown flush even when cancelled: shield
            # it from the cancellation and cap it with wait_for. The
            # executor thread itself is bounded by the DB timeouts and
            # the flush deadline inside _flush_for_shutdown.
            if self.batch_data:
                logger.info("Flushing remaining data...")
                try:
                    flushed = await asyncio.wait_for(
                        asyncio.shield(
                            self._run_in_executor(self._flush_for_shutdown)
                        ),
                        # Shared deadline with run()'s close(): total
                        # flush stays inside the shutdown budget.
                        timeout=self.config.shutdown_flush_timeout_seconds,
                    )
                    if not flushed:
                        logger.error(
                            "Shutdown flush incomplete; %d reading(s) "
                            "not stored", len(self.batch_data),
                        )
                except (asyncio.TimeoutError, TimeoutError):
                    logger.error(
                        "Shutdown flush timed out; %d reading(s) may "
                        "not be stored", len(self.batch_data),
                    )
            # If the shielded flush timed out its thread may still be
            # using the pool/executor: do not close either under it and
            # do not claim shutdown is done. run()'s close() then
            # finishes up without a fresh flush budget (the shared
            # deadline has passed; daemon workers cannot block exit);
            # the spool keeps any remainder.
            lock_acquired = self._db_operation_lock.acquire(
                blocking=False
            )
            flush_timed_out = bool(self.batch_data) and not lock_acquired
            if flush_timed_out:
                logger.error(
                    "Async shutdown flush still in flight; leaving "
                    "pool and executor open for close() to finish"
                )
            else:
                if lock_acquired:
                    self._db_operation_lock.release()
                self.close_database_connections()
                if self._executor is not None:
                    self._executor.shutdown(
                        wait=False, cancel_futures=True
                    )
                    self._executor = None
                # _shutdown_done deliberately left False: run()'s
                # close() still has to stop the watchdog pinger and
                # close the spool (batch is empty, so no re-flush).
            self.running = False
            self._mark_unhealthy()
            if cancelled:
                logger.info("Async sensor logger cancelled and shut down")


def create_async_logger():
    """Factory: logger configured from the environment (USE_ASYNC etc.)."""
    return EnviroSensorLogger(config=load_config())


# Clearer alias; create_async_logger is kept for backward compatibility.
create_logger = create_async_logger


def _load_env_file():
    """Load .env from beside logger.py (not the caller's cwd).

    ENV_FILE overrides the path. Under systemd, EnvironmentFile
    (/etc/sensor-logger.env) is already in the process environment and
    wins because load_dotenv does not override; if a checkout .env also
    exists and differs, warn about the drift instead of silently
    running different config than the operator just edited.
    """
    script_dir = os.path.dirname(os.path.abspath(__file__))
    env_path = os.getenv("ENV_FILE") or os.path.join(script_dir, ".env")
    if os.path.exists(env_path):
        load_dotenv(env_path)
    system_env = "/etc/sensor-logger.env"
    try:
        if os.path.exists(system_env) and os.path.exists(env_path) \
                and os.path.abspath(env_path) != system_env:
            with open(system_env, "rb") as handle:
                system_bytes = handle.read()
            with open(env_path, "rb") as handle:
                local_bytes = handle.read()
            # setup.sh rewrites the two logging switches in the system
            # copy, so compare with those lines removed.
            def _normalised(data):
                return b"\n".join(
                    line for line in data.splitlines()
                    if not line.startswith(
                        (b"LOG_TO_FILE", b"LOG_TO_CONSOLE")
                    )
                )
            if _normalised(system_bytes) != _normalised(local_bytes):
                logger.warning(
                    "%s differs from %s; the systemd service uses the "
                    "former. Re-run setup.sh or copy .env over it "
                    "(mode 600) after editing configuration.",
                    system_env, env_path,
                )
    except OSError:
        pass
    return env_path


def main():
    """Entry point. Returns 0 on graceful stop, 1 on fatal errors."""
    env_path = _load_env_file()
    try:
        config = load_config()
    except ValueError as exc:
        # Logging is not configured yet; make sure the error is visible.
        logging.basicConfig(level=logging.INFO)
        logger.critical("Invalid configuration: %s", exc)
        return 1
    configure_logging(config)
    init_metrics()
    if not os.path.exists(env_path):
        logger.warning(
            ".env file not found at %s. Using environment variables "
            "or defaults.", env_path,
        )
    try:
        sensor_logger = EnviroSensorLogger(config=config)
        sensor_logger.run()
    except KeyboardInterrupt:
        return 0
    except (SensorInitializationError, DatabaseConfigError,
            DatabaseConnectionError, ValueError) as exc:
        logger.critical("Fatal error: %s", exc)
        init_metrics()["HEALTH_CHECK"].set(0)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
