#!/usr/bin/env python3
"""Configuration, validation, and startup-behaviour tests.

No MySQL, hardware, or network: hardware imports are stubbed in conftest.py
and every socket/server interaction is mocked or bound to port 0.
"""

import math
import os
import subprocess
import sys
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conftest import make_reading, metric_value  # noqa: E402


class TestPrometheusBinding:
    """Metrics bind loopback only; a bind failure disables, never moves port."""

    def test_prometheus_server_binds_to_loopback_on_configured_port(self, monkeypatch):
        from logger import EnviroSensorLogger

        monkeypatch.setenv("PROMETHEUS_PORT", "18080")
        sensor_logger = EnviroSensorLogger(use_async=False, enable_prometheus=True)
        with patch("logger.start_http_server") as start_server:
            with patch.object(sensor_logger, "_run_sync", create=True):
                sensor_logger.run()

        start_server.assert_called_once_with(18080, addr="127.0.0.1")

    def test_prometheus_bind_failure_disables_metrics_without_port_change(self):
        from logger import EnviroSensorLogger

        sensor_logger = EnviroSensorLogger(use_async=False, enable_prometheus=True)
        with patch(
            "logger.start_http_server", side_effect=OSError("address in use")
        ) as start_server:
            with patch.object(sensor_logger, "_run_sync", create=True):
                sensor_logger.run()  # must not raise, must not retry elsewhere

        start_server.assert_called_once()
        assert start_server.call_args.args[0] == 8000
        assert sensor_logger.enable_prometheus is False

    def test_is_port_available_uses_loopback_and_real_bound_port(self):
        import logger as logger_module

        if not hasattr(logger_module, "is_port_available"):
            pytest.skip("is_port_available removed; bind failure is tested above")

        socket_instance = MagicMock()
        socket_instance.__enter__.return_value = socket_instance
        with patch.object(logger_module.socket, "socket", return_value=socket_instance):
            assert logger_module.is_port_available(8000)
        socket_instance.bind.assert_called_once_with(("127.0.0.1", 8000))

        # A port the OS just gave us (bind 0) is definitely in use while held;
        # never assume some fixed high port happens to be free on this host.
        import socket

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as held:
            held.bind(("127.0.0.1", 0))
            assert not logger_module.is_port_available(held.getsockname()[1])


class TestSensorValidation:
    """Bad values become None (SQL NULL); never clamped or faked.

    validate_sensor_data returns a cleaned copy (input untouched), or None
    when nothing in the reading is usable.
    """

    def test_valid_data_passes_unchanged(self, sensor_logger):
        data = make_reading()
        cleaned = sensor_logger.validate_sensor_data(data)
        assert cleaned["temperature"] == 21.5
        assert cleaned["timestamp"] == data["timestamp"]

    def test_out_of_range_becomes_none_not_clamped(self, sensor_logger):
        data = make_reading(temperature=-100.0, pressure=2000.0)
        cleaned = sensor_logger.validate_sensor_data(data)
        assert cleaned["temperature"] is None
        assert cleaned["pressure"] is None
        assert cleaned["humidity"] == 48.0  # in-range fields untouched
        assert data["temperature"] == -100.0  # input not mutated

    def test_none_and_missing_become_none(self, sensor_logger):
        data = make_reading(temperature=None)
        del data["pm25"]
        cleaned = sensor_logger.validate_sensor_data(data)
        assert cleaned["temperature"] is None
        assert cleaned["pm25"] is None

    @pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
    def test_nan_and_inf_are_rejected(self, sensor_logger, bad):
        cleaned = sensor_logger.validate_sensor_data(
            make_reading(temperature=bad, humidity=bad)
        )
        assert cleaned["temperature"] is None
        assert cleaned["humidity"] is None
        assert cleaned["pressure"] == 1013.25

    def test_empty_or_all_invalid_data_is_none(self, sensor_logger):
        assert sensor_logger.validate_sensor_data({}) is None
        assert sensor_logger.validate_sensor_data(None) is None
        assert sensor_logger.validate_sensor_data(
            make_reading(temperature=math.nan, pressure=None, humidity=None,
                         light=None, oxidised=None, reduced=None, nh3=None,
                         pm1=None, pm25=None, pm10=None, cpu_temp=None)
        ) is None


class TestHealthCheck:
    def test_health_gauge_readable_via_public_api(self, sensor_logger):
        from logger import HEALTH_CHECK

        HEALTH_CHECK.set(1)
        assert metric_value("sensor_logger_health") == 1

    def test_health_recovers_after_successful_read(self, stubbed_sensors):
        from logger import HEALTH_CHECK

        HEALTH_CHECK.set(0)
        assert stubbed_sensors.read_sensors() is not None
        assert metric_value("sensor_logger_health") == 1


class TestLoggerInitialization:
    @pytest.mark.parametrize("use_async", [False, True])
    @pytest.mark.parametrize("enable_prometheus", [False, True])
    def test_logger_creation(self, use_async, enable_prometheus):
        from logger import EnviroSensorLogger

        sensor_logger = EnviroSensorLogger(
            use_async=use_async, enable_prometheus=enable_prometheus
        )
        assert sensor_logger.use_async is use_async
        assert sensor_logger.enable_prometheus is enable_prometheus
        assert not sensor_logger.running

    def test_defaults(self, sensor_logger):
        """Documented 1.2.0 defaults: interval 60, pool 2, queue 1000."""
        assert sensor_logger.db_config["pool_size"] == 2
        assert sensor_logger.db_config["port"] == 3306
        max_queued = getattr(sensor_logger, "max_queued_readings", None)
        if max_queued is None:
            import logger as logger_module

            max_queued = getattr(logger_module, "MAX_QUEUED_READINGS", None)
        assert max_queued == 1000

    def test_missing_sensor_libraries_fail_safely(self, sensor_logger):
        """Absent libraries raise; nothing is pip-installed at runtime.

        Imports are forced absent via sys.modules regardless of what happens
        to be installed (or stubbed by conftest) on this host.
        """
        from logger import SensorInitializationError

        absent = {
            name: None
            for name in (
                "bme280", "pms5003", "pimoroni_pms5003",
                "enviroplus", "enviroplus.gas", "enviroplus.light", "smbus2",
            )
        }
        sensor_logger.sensors_initialized = False
        with patch.dict(sys.modules, absent):
            with patch.object(subprocess, "check_call") as pip_install:
                with pytest.raises((SensorInitializationError, ImportError)):
                    sensor_logger.setup_sensors()
        pip_install.assert_not_called()

    def test_importing_logger_creates_no_log_file(self, tmp_path):
        """Import must be side-effect light: no log file opened at import."""
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        env = dict(os.environ, PYTHONPATH=repo_root)
        result = subprocess.run(
            [sys.executable, "-c", "import logger"],
            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30,
        )
        assert result.returncode == 0, result.stderr
        assert not (tmp_path / "sensor_logger.log").exists()


class TestConfigValidation:
    """Invalid configuration raises ValueError instead of silently defaulting."""

    def test_db_port_is_honoured(self, monkeypatch):
        from logger import _build_db_config

        monkeypatch.setenv("DB_PORT", "3307")
        assert _build_db_config()["port"] == 3307

    @pytest.mark.parametrize(
        "name,value",
        [
            ("DB_PORT", "0"),
            ("DB_PORT", "65536"),
            ("DB_PORT", "not-a-port"),
            ("CONNECTION_POOL_SIZE", "0"),
            ("CONNECTION_POOL_SIZE", "-1"),
            ("CONNECTION_POOL_SIZE", "two"),
        ],
    )
    def test_invalid_db_config_raises(self, monkeypatch, name, value):
        from logger import _build_db_config

        monkeypatch.setenv(name, value)
        with pytest.raises(ValueError):
            _build_db_config()

    @pytest.mark.parametrize(
        "name,value",
        [
            ("READING_INTERVAL", "0"),
            ("READING_INTERVAL", "-5"),
            ("READING_INTERVAL", "sixty"),
            ("BATCH_SIZE", "0"),
            ("BATCH_SIZE", "-1"),
            ("MAX_QUEUED_READINGS", "-1"),
            ("BATCH_MAX_AGE_SECONDS", "-1"),
            ("RETENTION_DAYS", "-1"),
            ("PROMETHEUS_PORT", "0"),
            ("PROMETHEUS_PORT", "70000"),
        ],
    )
    def test_invalid_logger_config_raises(self, monkeypatch, name, value):
        """Construction (or the factory) must reject bad values loudly."""
        import logger as logger_module

        monkeypatch.setenv(name, value)
        with pytest.raises(ValueError):
            # Whichever entry point reads this variable, it must raise.
            try:
                logger_module.EnviroSensorLogger(
                    use_async=False, enable_prometheus=True
                )
            except ValueError:
                raise
            logger_module.create_async_logger()

    @pytest.mark.parametrize("value", ["ture", "flase", "maybe", "2", ""])
    def test_bool_typo_raises(self, monkeypatch, value):
        import logger as logger_module

        monkeypatch.setenv("USE_ASYNC", value)
        with pytest.raises(ValueError):
            logger_module._get_bool_env("USE_ASYNC", False)

    @pytest.mark.parametrize(
        "value,expected",
        [("true", True), ("TRUE", True), ("1", True), ("yes", True),
         ("on", True), ("false", False), ("0", False), ("no", False),
         ("off", False)],
    )
    def test_bool_parsing_valid_values(self, monkeypatch, value, expected):
        import logger as logger_module

        monkeypatch.setenv("USE_ASYNC", value)
        assert logger_module._get_bool_env("USE_ASYNC", not expected) is expected

    def test_bool_typo_in_factory_raises(self, monkeypatch):
        import logger as logger_module

        monkeypatch.setenv("USE_ASYNC", "ture")
        with pytest.raises(ValueError):
            logger_module.create_async_logger()
