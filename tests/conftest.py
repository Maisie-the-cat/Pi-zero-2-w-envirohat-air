#!/usr/bin/env python3
"""Shared test setup: no MySQL, no Raspberry Pi hardware, no network.

Hardware libraries are stubbed in ``sys.modules`` *before* ``logger`` is
imported, so the suite runs identically on a Pi and on a CI runner that has
none of the sensor packages installed. Tests that need the libraries to be
*absent* override these stubs explicitly (see
``test_missing_sensor_libraries_fail_safely``).
"""

import os
import sys
import types
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)


def _install_hardware_stubs():
    """Register inert stand-ins for the Enviro+ hardware libraries."""
    for name in ("bme280", "pms5003", "smbus2"):
        if name not in sys.modules:
            module = types.ModuleType(name)
            module.BME280 = MagicMock(name="BME280")
            module.PMS5003 = MagicMock(name="PMS5003")
            module.SMBus = MagicMock(name="SMBus")
            sys.modules[name] = module

    if "enviroplus" not in sys.modules:
        enviroplus = types.ModuleType("enviroplus")
        enviroplus.gas = MagicMock(name="enviroplus.gas")
        enviroplus.light = MagicMock(name="enviroplus.light")
        sys.modules["enviroplus"] = enviroplus
        for submodule in ("gas", "light"):
            child = types.ModuleType(f"enviroplus.{submodule}")
            sys.modules[f"enviroplus.{submodule}"] = child
            setattr(enviroplus, submodule, getattr(enviroplus, submodule))

    if "RPi" not in sys.modules:
        rpi = types.ModuleType("RPi")
        gpio = types.ModuleType("RPi.GPIO")
        rpi.GPIO = gpio
        sys.modules["RPi"] = rpi
        sys.modules["RPi.GPIO"] = gpio


_install_hardware_stubs()

# Every environment variable the logger reads. Cleared around each test so a
# developer's shell / .env cannot leak into the suite and change defaults.
LOGGER_ENV_VARS = (
    "DB_HOST", "DB_PORT", "DB_USER", "DB_PASSWORD", "DB_NAME",
    "READING_INTERVAL", "BATCH_SIZE", "BATCH_MAX_AGE_SECONDS",
    "MAX_BATCH_AGE_SECONDS", "MAX_QUEUED_READINGS",
    "CONNECTION_POOL_SIZE", "CONNECTION_POOL_NAME",
    "USE_ASYNC", "ENABLE_PROMETHEUS", "PROMETHEUS_PORT",
    "PROMETHEUS_BIND_ADDRESS",
    "LOG_LEVEL", "LOG_MAX_BYTES", "LOG_BACKUP_COUNT", "LOG_FILE",
    "PMS_TIMEOUT_SECONDS", "PMS_READING_INTERVAL", "PMS_INTERVAL_SECONDS",
    "PMS_READING_INTERVAL_SECONDS", "LOG_TO_FILE", "LOG_TO_CONSOLE",
    "PMS_READ_INTERVAL", "TEMPERATURE_COMPENSATION_FACTOR",
    "TEMP_COMPENSATION_FACTOR", "TEMPERATURE_OFFSET",
    "CPU_TEMP_COMPENSATION_FACTOR", "CPU_TEMPERATURE_COMPENSATION_FACTOR",
    "CPU_TEMP_SMOOTHING_WINDOW",
    "SENSOR_RETRY_ATTEMPTS", "RETRY_DELAY_SECONDS",
    "DB_RETRY_ATTEMPTS", "DB_RETRY_DELAY", "RETENTION_DAYS",
    "DB_CONNECTION_TIMEOUT_SECONDS", "SHUTDOWN_FLUSH_TIMEOUT_SECONDS",
    "ASYNC_EXECUTOR_WORKERS", "TEMPERATURE_COMPENSATION_FACTOR",
    "DB_STATEMENT_TIMEOUT_SECONDS", "SENSOR_READ_TIMEOUT_SECONDS",
    "DB_SSL_MODE", "DB_SSL_CA", "DB_SSL_CERT", "DB_SSL_KEY",
    "PROMETHEUS_ALLOW_NON_LOOPBACK", "SPOOL_ENABLED", "SPOOL_PATH",
    "CALIBRATION_VERSION", "ALTITUDE_METRES", "ENV_FILE",
    "SPOOL_DEAD_LETTER_MAX", "NOTIFY_SOCKET",
)


@pytest.fixture(autouse=True)
def clean_logger_env(monkeypatch, tmp_path):
    for name in LOGGER_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    # The logger rejects empty/placeholder passwords; tests use a
    # throwaway one and a per-test spool file.
    monkeypatch.setenv("DB_PASSWORD", "test-password-not-a-secret")
    monkeypatch.setenv("SPOOL_PATH", str(tmp_path / "spool.sqlite3"))
    yield


def make_reading(temperature=21.5, timestamp=None, **overrides):
    """A complete, in-range reading dict as read_sensors() should return."""
    reading = {
        "timestamp": timestamp
        if timestamp is not None
        else datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        "temperature": temperature,
        "pressure": 1013.25,
        "humidity": 48.0,
        "light": 120.0,
        "oxidised": 1000.0,
        "reduced": 1100.0,
        "nh3": 900.0,
        "pm1": 4.0,
        "pm25": 7.0,
        "pm10": 10.0,
        "cpu_temp": 42.0,
        "temperature_raw": temperature,
        "humidity_raw": 48.0,
        "compensation_factor": 2.25,
        "calibration_version": None,
    }
    reading.update(overrides)
    return reading


def metric_value(name, labels=None):
    """Read a Prometheus sample via the public collect() API.

    Never touch private attributes such as ``_value``; they are not part of
    prometheus-client's public interface and differ between versions.
    """
    from prometheus_client import REGISTRY

    labels = labels or {}
    total = 0.0
    found = False
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name == name and all(
                sample.labels.get(key) == value for key, value in labels.items()
            ):
                total += sample.value
                found = True
    return total if found else None


@pytest.fixture
def sensor_logger():
    from logger import EnviroSensorLogger

    return EnviroSensorLogger(use_async=False, enable_prometheus=False)


@pytest.fixture
def stubbed_sensors(sensor_logger):
    """Logger instance with deterministic fake sensors attached."""
    gas_readings = MagicMock()
    gas_readings.oxidising = 1000.0
    gas_readings.reducing = 1100.0
    gas_readings.nh3 = 900.0

    pm_data = MagicMock()
    pm_data.pm_ug_per_m3.side_effect = lambda size: {1: 4.0, 2.5: 7.0, 10: 10.0}[size]

    sensor_logger.bme280_sensor = MagicMock()
    sensor_logger.bme280_sensor.get_temperature.return_value = 21.5
    sensor_logger.bme280_sensor.get_pressure.return_value = 1013.25
    sensor_logger.bme280_sensor.get_humidity.return_value = 48.0
    sensor_logger.light_sensor = MagicMock()
    sensor_logger.light_sensor.read.return_value = 120.0
    sensor_logger.gas_sensor = MagicMock()
    sensor_logger.gas_sensor.read_all.return_value = gas_readings
    sensor_logger.pms_sensor = MagicMock()
    sensor_logger.pms_sensor.read.return_value = pm_data
    sensor_logger.get_cpu_temperature = MagicMock(return_value=42.0)
    sensor_logger.sensors_initialized = True
    return sensor_logger
