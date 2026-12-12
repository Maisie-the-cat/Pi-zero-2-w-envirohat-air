#!/usr/bin/env python3
"""
Enviro+ Air HAT Data Logger for Raspberry Pi Zero W.

Logs sensor data to MySQL continuously, with optional async execution,
connection pooling, batching and Prometheus metrics.

Design notes (version 1.2.0)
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
  ``ThreadPoolExecutor``; the event loop only schedules. Shutdown sets a
  stop event from the signal handler and nothing else; loops notice it,
  await in-flight work, flush once within a bounded budget
  (``SHUTDOWN_FLUSH_TIMEOUT_SECONDS``, default 20s, < systemd's 30s
  default stop timeout) and close the pool exactly once.
"""

import asyncio
import logging
import math
import os
import secrets
import signal
import socket
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, time as dt_time, timedelta, timezone
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv
from mysql.connector import Error, pooling
from prometheus_client import Counter, Gauge, Info, start_http_server

VERSION = "1.2.0"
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
DEFAULT_CONNECTION_POOL_SIZE = 2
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
    timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    temperature FLOAT NULL,
    pressure FLOAT NULL,
    humidity FLOAT NULL,
    light FLOAT NULL,
    oxidised FLOAT NULL,
    reduced FLOAT NULL,
    nh3 FLOAT NULL,
    pm1 FLOAT NULL,
    pm25 FLOAT NULL,
    pm10 FLOAT NULL,
    cpu_temp FLOAT NULL,
    PRIMARY KEY (id),
    INDEX idx_sensor_readings_timestamp (timestamp)
) ENGINE=InnoDB
"""

CREATE_SENSOR_DAILY_STATS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS sensor_daily_stats (
    date DATE NOT NULL,
    avg_temperature FLOAT NULL,
    min_temperature FLOAT NULL,
    max_temperature FLOAT NULL,
    avg_humidity FLOAT NULL,
    min_humidity FLOAT NULL,
    max_humidity FLOAT NULL,
    avg_pressure FLOAT NULL,
    min_pressure FLOAT NULL,
    max_pressure FLOAT NULL,
    avg_pm25 FLOAT NULL,
    max_pm25 FLOAT NULL,
    reading_count INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (date)
) ENGINE=InnoDB
"""

INSERT_READING_SQL = """
INSERT INTO sensor_readings
(timestamp, temperature, pressure, humidity, light, oxidised, reduced, nh3,
 pm1, pm25, pm10, cpu_temp)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

# Daily rollup for one UTC calendar day. AVG/MIN/MAX ignore NULLs, so a
# day with a dead sensor still summarises the sensors that worked.
ROLLUP_DAILY_STATS_SQL = """
INSERT INTO sensor_daily_stats
(date, avg_temperature, min_temperature, max_temperature,
 avg_humidity, min_humidity, max_humidity,
 avg_pressure, min_pressure, max_pressure,
 avg_pm25, max_pm25, reading_count)
SELECT DATE(timestamp),
       AVG(temperature), MIN(temperature), MAX(temperature),
       AVG(humidity), MIN(humidity), MAX(humidity),
       AVG(pressure), MIN(pressure), MAX(pressure),
       AVG(pm25), MAX(pm25), COUNT(*)
FROM sensor_readings
WHERE timestamp >= %s AND timestamp < %s
GROUP BY DATE(timestamp)
ON DUPLICATE KEY UPDATE
    avg_temperature = VALUES(avg_temperature),
    min_temperature = VALUES(min_temperature),
    max_temperature = VALUES(max_temperature),
    avg_humidity = VALUES(avg_humidity),
    min_humidity = VALUES(min_humidity),
    max_humidity = VALUES(max_humidity),
    avg_pressure = VALUES(avg_pressure),
    min_pressure = VALUES(min_pressure),
    max_pressure = VALUES(max_pressure),
    avg_pm25 = VALUES(avg_pm25),
    max_pm25 = VALUES(max_pm25),
    reading_count = VALUES(reading_count)
"""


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

    @property
    def db_config(self):
        """mysql-connector pool kwargs, including the honoured DB_PORT and
        CONNECTION_POOL_NAME."""
        return {
            "host": self.db_host,
            "port": self.db_port,
            "user": self.db_user,
            "password": self.db_password,
            "database": self.db_name,
            "pool_name": self.connection_pool_name,
            "pool_size": self.connection_pool_size,
            "pool_reset_session": True,
            "connection_timeout": self.db_connection_timeout_seconds,
        }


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
        db_password=os.getenv("DB_PASSWORD", ""),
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
        prometheus_bind_address=(
            os.getenv("PROMETHEUS_BIND_ADDRESS",
                      DEFAULT_PROMETHEUS_BIND_ADDRESS).strip()
            or DEFAULT_PROMETHEUS_BIND_ADDRESS
        ),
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
        metrics["HEALTH_CHECK"].set(0)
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
            name == "SENSOR_VALUE_GAUGES":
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
        self.batch_data = []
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
    def _mark_success(self):
        self.last_success_at = datetime.now(timezone.utc)
        metrics = init_metrics()
        metrics["HEALTH_CHECK"].set(1)
        metrics["LAST_SUCCESS"].set(self.last_success_at.timestamp())

    def _mark_unhealthy(self):
        init_metrics()["HEALTH_CHECK"].set(0)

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
        Returns True if the stop event is set.
        """
        deadline = time.monotonic() + max(seconds, 0.0)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return self._stop_event.is_set()
            if self._stop_event.wait(min(remaining, 0.5)):
                return True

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
                        "%d reading(s) not stored",
                        self.config.shutdown_flush_timeout_seconds,
                        len(self.batch_data),
                    )
        finally:
            self.close_database_connections()
            if self._executor is not None:
                self._executor.shutdown(wait=False, cancel_futures=True)
                self._executor = None
            self._mark_unhealthy()
            logger.info("Database connection closed")

    def _flush_for_shutdown(self):
        """Retry the final flush within the shutdown time budget only."""
        deadline = time.monotonic() + \
            self.config.shutdown_flush_timeout_seconds
        attempt = 0
        while self.batch_data:
            if self._insert_batch(force=True, deadline=deadline):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            delay = min(
                _backoff_delay(self.config.db_retry_delay, attempt), remaining
            )
            attempt += 1
            # Plain sleep: the stop event is already set by definition.
            time.sleep(min(delay, 0.5) if delay else 0.05)
        return True

    def close_database_connections(self):
        """Close the connection pool, if any. Idempotent."""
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

    def read_sensors(self):
        """Read all sensors once. Returns a reading dict or None.

        The dict carries a timezone-aware UTC 'timestamp' captured at the
        start of the reading. Per-sensor failures are isolated: that
        sensor's fields are None and the rest are still recorded. If all
        fields fail, returns None. SensorInitializationError propagates
        (fatal), it is not converted into an endless retry.
        """
        metrics = init_metrics()
        metrics["SENSOR_READINGS_TOTAL"].inc()
        timestamp = datetime.now(timezone.utc)
        try:
            if not self.sensors_initialized:
                self.setup_sensors()
        except SensorInitializationError:
            metrics["SENSOR_READINGS_FAILED"].inc()
            self._mark_unhealthy()
            raise

        raw = {field_name: None for field_name in MEASUREMENT_FIELDS}
        raw.update(self._read_bme280())
        raw.update(self._read_light())
        raw.update(self._read_gas())
        raw.update(self._read_pms())
        raw["cpu_temp"] = self._read_cpu_temp()

        raw_temperature = self._apply_temperature_compensation(raw)

        cleaned = self.validate_sensor_data(raw)
        if cleaned is None:
            logger.error("All sensor readings failed; recording nothing")
            metrics["SENSOR_READINGS_FAILED"].inc()
            self._mark_unhealthy()
            return None

        cleaned["timestamp"] = timestamp
        gauges = metrics["SENSOR_VALUE_GAUGES"]
        for field_name in MEASUREMENT_FIELDS:
            value = cleaned.get(field_name)
            if value is not None:
                gauges[field_name].set(value)
        if raw_temperature is not None:
            gauges["temperature_raw"].set(raw_temperature)
        metrics["SENSOR_READINGS_SUCCESS"].inc()
        self._mark_success()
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
        The read itself is bounded by PMS_TIMEOUT_SECONDS via the
        sensor's own timeout where the library supports it.
        """
        empty = {"pm1": None, "pm25": None, "pm10": None}
        interval = self.pms_reading_interval_seconds or 0
        now = time.monotonic()
        if (
            interval > 0
            and self._last_pms_attempt_monotonic is not None
            and now - self._last_pms_attempt_monotonic < interval
        ):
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
    def setup_database(self, deadline=None, interruptible=None):
        """Create the connection pool (closing any old pool first) and
        ensure the schema exists.

        One explicit strategy for sync and async alike: a small pool
        (CONNECTION_POOL_SIZE, default 2, max 5), connections borrowed
        per operation and always returned. No idle connection is held.
        Retries up to DB_RETRY_ATTEMPTS total attempts with exponential
        backoff + jitter based on DB_RETRY_DELAY, bounded by `deadline`
        (monotonic) when given. Raises DatabaseConnectionError after
        the final attempt.
        """
        attempts = self.config.db_retry_attempts
        if interruptible is None:
            # A caller-supplied deadline means shutdown flush, where the
            # stop event is already set and must not abort the attempt.
            interruptible = deadline is None
        if deadline is None:
            # Overall budget so a dead database cannot block the main
            # loop for minutes (attempts x connection timeout + backoff).
            deadline = time.monotonic() + 60.0
        last_error = None
        for attempt in range(attempts):
            try:
                self.close_database_connections()
                self.db_pool = pooling.MySQLConnectionPool(**self.db_config)
                self.create_table_if_not_exists()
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
                delay = _backoff_delay(self.config.db_retry_delay, attempt)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                delay = min(delay, remaining)
                logger.info("Retrying database connection in %.1f seconds",
                            delay)
                if interruptible:
                    if self._wait_interruptible(delay):
                        break
                else:
                    time.sleep(delay)
        self._mark_unhealthy()
        raise DatabaseConnectionError(
            f"Failed to connect to database after {attempts} attempt(s): "
            f"{last_error}"
        )

    def get_db_connection(self, deadline=None):
        """Borrow a connection from the pool. Never recursive.

        Creates the pool if needed. If borrowing fails, the pool is
        invalidated (closed) and DatabaseConnectionError is raised so
        the caller can apply its backoff policy instead of recursing.
        Callers must close() the connection to return it to the pool.
        """
        if self.db_pool is None:
            self.setup_database(deadline=deadline)
        try:
            return self.db_pool.get_connection()
        except Error as exc:
            logger.error("Error getting connection from pool: %s", exc)
            self.close_database_connections()
            raise DatabaseConnectionError(
                f"Could not borrow a pooled connection: {exc}"
            ) from exc

    def create_table_if_not_exists(self):
        """Create sensor_readings and sensor_daily_stats if needed.

        DDL matches connectDB.sql exactly (see the SQL constants).
        Cursor and connection are always closed, including on error.
        The runtime DB user deliberately has no CREATE privilege (schema
        is created by an admin importing connectDB.sql), so a permission
        error is logged and tolerated: if the tables really are missing,
        inserts will fail clearly with backoff instead.
        """
        if self._tables_created and self.db_pool is not None:
            return
        conn = None
        cursor = None
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            cursor.execute(CREATE_SENSOR_READINGS_TABLE_SQL)
            cursor.execute(CREATE_SENSOR_DAILY_STATS_TABLE_SQL)
            conn.commit()
            self._tables_created = True
        except Error as exc:
            if getattr(exc, "errno", None) in (1142, 1143, 1227):
                logger.warning(
                    "No CREATE privilege (%s); assuming schema was "
                    "created by an admin via connectDB.sql", exc,
                )
                self._tables_created = True
                return
            logger.error("Error creating tables: %s", exc)
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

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
        """Queue a reading; flush when the batch is full or too old.

        The queue is bounded by MAX_QUEUED_READINGS (0 = uncapped): when
        full, the oldest queued readings are dropped, logged and counted
        in sensor_readings_dropped_total. Returns the flush result when
        a flush was triggered, otherwise True (reading accepted).
        """
        if not sensor_data:
            return False
        with self._batch_lock:
            if not self.batch_data:
                self._batch_enqueued_monotonic = time.monotonic()
            self.batch_data.append(sensor_data)
            cap = self.max_queued_readings or 0
            while cap > 0 and len(self.batch_data) > cap:
                dropped = self.batch_data.pop(0)
                self.dropped_readings_count += 1
                init_metrics()["SENSOR_READINGS_DROPPED"].inc()
                logger.warning(
                    "Reading queue full (max %d); dropped oldest reading "
                    "from %s (%d dropped in total)",
                    cap, dropped.get("timestamp"),
                    self.dropped_readings_count,
                )
            should_flush = len(self.batch_data) >= self.max_batch_size or \
                self._batch_is_stale()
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
        """Flush if the batch reached its size or max age. Loop helper so
        a partial batch is not delayed indefinitely when reads fail."""
        with self._batch_lock:
            due = bool(self.batch_data) and (
                len(self.batch_data) >= self.max_batch_size
                or self._batch_is_stale()
            )
        if due:
            return self._insert_batch()
        return True

    def flush_batch(self):
        """Force one insert attempt for any queued readings."""
        if self.batch_data:
            return self._insert_batch(force=True)
        return True

    def _insert_batch(self, force=False, deadline=None):
        """Insert queued readings in one executemany.

        Failure policy: on error the batch is kept, health is marked
        unhealthy, and the next retry time is scheduled with exponential
        backoff + jitter (base DB_RETRY_DELAY, capped) so the whole batch
        is not retried every cycle. `force` (explicit/shutdown flush)
        bypasses the retry schedule but not the caller's deadline.
        """
        with self._batch_lock:
            if not self.batch_data:
                return True
            if not force and time.monotonic() < self._next_insert_retry_monotonic:
                logger.debug(
                    "DB insert deferred until retry backoff expires "
                    "(%d reading(s) queued)", len(self.batch_data),
                )
                return False
            snapshot = list(self.batch_data)

            conn = None
            cursor = None
            try:
                conn = self.get_db_connection(deadline=deadline)
                cursor = conn.cursor()
                values = [
                    tuple(
                        [self._insert_timestamp(reading)]
                        + [reading.get(name) for name in MEASUREMENT_FIELDS]
                    )
                    for reading in snapshot
                ]
                cursor.executemany(INSERT_READING_SQL, values)
                conn.commit()
            except (Error, DatabaseConnectionError) as exc:
                logger.error("Batch database error: %s", exc)
                init_metrics()["DB_INSERTS_FAILED"].inc(len(snapshot))
                self._mark_unhealthy()
                if conn is not None:
                    try:
                        if conn.is_connected():
                            conn.rollback()
                    except Error:
                        pass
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

            # Success: drop exactly the inserted prefix; readings queued
            # concurrently during the insert are retained.
            del self.batch_data[:len(snapshot)]
            if not self.batch_data:
                self._batch_enqueued_monotonic = None
            self._consecutive_insert_failures = 0
            self._next_insert_retry_monotonic = 0.0
            init_metrics()["DB_INSERTS_TOTAL"].inc(len(snapshot))
            self._mark_success()
            temperatures = [
                r["temperature"] for r in snapshot
                if isinstance(r.get("temperature"), (int, float))
            ]
            if temperatures:
                logger.debug(
                    "Logged %d readings. Avg Temp=%.1f°C",
                    len(snapshot), sum(temperatures) / len(temperatures),
                )
            else:
                logger.debug("Logged %d readings", len(snapshot))
            return True

    # -- maintenance: daily rollup + retention --------------------------
    def rollup_daily_stats(self, target_date=None):
        """Roll up one UTC day (default: yesterday) into
        sensor_daily_stats. Idempotent via ON DUPLICATE KEY UPDATE.
        Returns the number of summary rows written (0 or 1)."""
        if target_date is None:
            target_date = datetime.now(timezone.utc).date() - timedelta(days=1)
        start = datetime.combine(target_date, dt_time.min)
        end = start + timedelta(days=1)
        return self._execute_maintenance(
            ROLLUP_DAILY_STATS_SQL, (start, end), "daily rollup"
        )

    def cleanup_old_data(self):
        """Delete raw readings older than RETENTION_DAYS.

        RETENTION_DAYS=0 (default) keeps everything forever and this is
        a no-op. Deletes in bounded batches of 1000 rows to avoid a long
        table lock, at most 100 batches per call. Timestamps are UTC
        wall time, so the cutoff is computed in UTC here rather than
        relying on the database session timezone.
        Returns the number of rows deleted.
        """
        retention = self.config.retention_days
        if retention <= 0:
            return 0
        cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - \
            timedelta(days=retention)
        total_deleted = 0
        for _ in range(100):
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

    def _execute_maintenance(self, sql, params, description):
        conn = None
        cursor = None
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            cursor.execute(sql, params)
            rowcount = cursor.rowcount if isinstance(cursor.rowcount, int) \
                and cursor.rowcount > 0 else 0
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
        """Run rollup + retention at most once a day (hourly retry on
        failure). Never raises into the main loop."""
        now = time.monotonic()
        if now < self._next_maintenance_monotonic:
            return False
        if self.db_pool is None:
            # No insert has created the pool yet; maintenance must not
            # trigger a fresh connect-with-retries ahead of the data
            # path. Re-check shortly after the first insert.
            self._next_maintenance_monotonic = now + 60.0
            return False
        if now < self._next_insert_retry_monotonic:
            # Database is in insert backoff; don't pile on.
            self._next_maintenance_monotonic = now + MAINTENANCE_RETRY_SECONDS
            return False
        try:
            self.rollup_daily_stats()
            self.cleanup_old_data()
        except Exception as exc:
            logger.warning("Daily maintenance failed: %s", exc)
            self._next_maintenance_monotonic = now + MAINTENANCE_RETRY_SECONDS
            return False
        self._next_maintenance_monotonic = now + MAINTENANCE_INTERVAL_SECONDS
        return True

    # -- async wrappers ---------------------------------------------------
    def _get_executor(self):
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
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
        self.running = True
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
            try:
                sensor_data = self.read_sensors()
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
                try:
                    sensor_data = await self.read_sensors_async()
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
                # Chunked sleep so the stop event is noticed promptly.
                while not self._stop_event.is_set():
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
                        timeout=self.config.shutdown_flush_timeout_seconds + 5,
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
            self.close_database_connections()
            if self._executor is not None:
                self._executor.shutdown(wait=False, cancel_futures=True)
                self._executor = None
            self._shutdown_done = True
            self.running = False
            self._mark_unhealthy()
            if cancelled:
                logger.info("Async sensor logger cancelled and shut down")


def create_async_logger():
    """Factory: logger configured from the environment (USE_ASYNC etc.)."""
    return EnviroSensorLogger(config=load_config())


# Clearer alias; create_async_logger is kept for backward compatibility.
create_logger = create_async_logger


def main():
    """Entry point. Returns 0 on graceful stop, 1 on fatal errors."""
    load_dotenv()
    try:
        config = load_config()
    except ValueError as exc:
        # Logging is not configured yet; make sure the error is visible.
        logging.basicConfig(level=logging.INFO)
        logger.critical("Invalid configuration: %s", exc)
        return 1
    configure_logging(config)
    init_metrics()
    if not os.path.exists(".env"):
        logger.warning(
            ".env file not found. Using environment variables or defaults."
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
