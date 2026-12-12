#!/usr/bin/env python3
"""Tests for CPU-temperature compensation of the BME280.

corrected = raw - (smoothed_cpu - raw) / CPU_TEMP_COMPENSATION_FACTOR
(default 2.25, 0/blank disables), with relative humidity re-expressed
at the corrected temperature via the Magnus formula. All hardware and
database access is mocked.
"""

import math
import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conftest import metric_value  # noqa: E402


def make_logger(monkeypatch, **env):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    from logger import EnviroSensorLogger

    return EnviroSensorLogger(use_async=False, enable_prometheus=False)


def attach_sensors(sensor_logger, temperature=25.0, humidity=40.0,
                   cpu_temp=45.0):
    gas_readings = MagicMock()
    gas_readings.oxidising = 1000.0
    gas_readings.reducing = 1100.0
    gas_readings.nh3 = 900.0
    pm_data = MagicMock()
    pm_data.pm_ug_per_m3.side_effect = lambda size: {1: 4.0, 2.5: 7.0, 10: 10.0}[size]

    sensor_logger.bme280_sensor = MagicMock()
    sensor_logger.bme280_sensor.get_temperature.return_value = temperature
    sensor_logger.bme280_sensor.get_pressure.return_value = 1013.25
    sensor_logger.bme280_sensor.get_humidity.return_value = humidity
    sensor_logger.light_sensor = MagicMock()
    sensor_logger.light_sensor.read.return_value = 120.0
    sensor_logger.gas_sensor = MagicMock()
    sensor_logger.gas_sensor.read_all.return_value = gas_readings
    sensor_logger.pms_sensor = MagicMock()
    sensor_logger.pms_sensor.read.return_value = pm_data
    sensor_logger.get_cpu_temperature = MagicMock(return_value=cpu_temp)
    sensor_logger.sensors_initialized = True
    return sensor_logger


class TestCompensationFormula:
    def test_known_values(self):
        from logger import compensate_temperature

        # 25 - (45 - 25) / 2.25 = 16.111...
        assert compensate_temperature(25.0, 45.0, 2.25) == pytest.approx(
            16.1111, abs=1e-3
        )
        # CPU at raw temperature: no correction.
        assert compensate_temperature(25.0, 25.0, 2.25) == 25.0
        # Larger factor = smaller correction.
        assert compensate_temperature(25.0, 45.0, 4.0) == 20.0

    def test_humidity_correction_direction_and_clamp(self):
        from logger import correct_humidity

        # Cooling raises relative humidity.
        corrected = correct_humidity(40.0, 25.0, 16.1111)
        assert corrected > 40.0
        assert corrected == pytest.approx(68.5, abs=1.0)
        # Warming lowers it.
        assert correct_humidity(40.0, 16.1111, 25.0) < 40.0
        # Same temperature: unchanged.
        assert correct_humidity(40.0, 25.0, 25.0) == pytest.approx(40.0)
        # Clamped to 0-100, never above saturation.
        assert correct_humidity(95.0, 30.0, 0.0) == 100.0
        assert correct_humidity(0.0, 30.0, 0.0) == 0.0


class TestReadSensorsCompensation:
    def test_default_factor_compensates_temperature_and_humidity(
        self, monkeypatch
    ):
        sensor_logger = attach_sensors(make_logger(monkeypatch))
        data = sensor_logger.read_sensors()

        assert data["temperature"] == pytest.approx(16.1111, abs=1e-3)
        assert data["humidity"] > 40.0  # re-expressed at cooler temp
        assert data["cpu_temp"] == 45.0  # stored CPU temp is the raw read
        # Raw BME280 temperature is exposed as its own gauge.
        assert metric_value("sensor_temperature_raw_celsius") == 25.0
        assert metric_value("sensor_temperature_celsius") == pytest.approx(
            16.1111, abs=1e-3
        )

    def test_factor_zero_disables_compensation(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(monkeypatch, CPU_TEMP_COMPENSATION_FACTOR="0")
        )
        data = sensor_logger.read_sensors()

        assert data["temperature"] == 25.0
        assert data["humidity"] == 40.0

    def test_blank_factor_disables_compensation(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(monkeypatch, CPU_TEMP_COMPENSATION_FACTOR="")
        )
        assert sensor_logger.config.cpu_temp_compensation_factor == 0.0
        data = sensor_logger.read_sensors()

        assert data["temperature"] == 25.0
        assert data["humidity"] == 40.0

    def test_missing_cpu_temp_stores_raw_uncompensated(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(monkeypatch), cpu_temp=None
        )
        data = sensor_logger.read_sensors()

        assert data["temperature"] == 25.0
        assert data["humidity"] == 40.0
        assert data["cpu_temp"] is None

    def test_nan_cpu_temp_stores_raw_uncompensated(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(monkeypatch), cpu_temp=math.nan
        )
        data = sensor_logger.read_sensors()

        assert data["temperature"] == 25.0
        assert data["cpu_temp"] is None

    def test_invalid_raw_temperature_is_not_compensated_into_range(
        self, monkeypatch
    ):
        sensor_logger = attach_sensors(
            make_logger(monkeypatch), temperature=150.0
        )
        data = sensor_logger.read_sensors()

        assert data["temperature"] is None
        assert data["humidity"] == 40.0  # untouched

    def test_cpu_temperature_is_smoothed_over_window(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(
                monkeypatch,
                CPU_TEMP_COMPENSATION_FACTOR="2.0",
                CPU_TEMP_SMOOTHING_WINDOW="2",
            ),
            temperature=20.0,
            cpu_temp=40.0,
        )
        # First read: history [40], mean 40 -> 20 - 20/2 = 10.
        assert sensor_logger.read_sensors()["temperature"] == pytest.approx(10.0)
        # CPU spikes to 60: history [40, 60], mean 50 -> 20 - 30/2 = 5,
        # not the unsmoothed 20 - 40/2 = 0.
        sensor_logger.get_cpu_temperature.return_value = 60.0
        assert sensor_logger.read_sensors()["temperature"] == pytest.approx(5.0)
        # Window slides: history [60, 60], mean 60 -> 0.
        assert sensor_logger.read_sensors()["temperature"] == pytest.approx(0.0)

    def test_smoothing_window_one_disables_smoothing(self, monkeypatch):
        sensor_logger = attach_sensors(
            make_logger(
                monkeypatch,
                CPU_TEMP_COMPENSATION_FACTOR="2.0",
                CPU_TEMP_SMOOTHING_WINDOW="1",
            ),
            temperature=20.0,
            cpu_temp=40.0,
        )
        assert sensor_logger.read_sensors()["temperature"] == pytest.approx(10.0)
        sensor_logger.get_cpu_temperature.return_value = 60.0
        assert sensor_logger.read_sensors()["temperature"] == pytest.approx(0.0)

    def test_deprecated_fixed_offset_still_applies(self, monkeypatch):
        # CPU compensation disabled, legacy offset alone.
        sensor_logger = attach_sensors(
            make_logger(
                monkeypatch,
                CPU_TEMP_COMPENSATION_FACTOR="0",
                TEMP_COMPENSATION_FACTOR="1.5",
            )
        )
        data = sensor_logger.read_sensors()

        assert data["temperature"] == pytest.approx(23.5)
        assert data["humidity"] > 40.0


class TestCompensationConfig:
    def test_default_factor_and_window(self, monkeypatch):
        from logger import load_config

        config = load_config()
        assert config.cpu_temp_compensation_factor == 2.25
        assert config.cpu_temp_smoothing_window == 5

    @pytest.mark.parametrize("value", ["-1", "0.1", "21", "abc", "nan", "inf"])
    def test_invalid_factor_fails_naming_the_variable(
        self, monkeypatch, value
    ):
        monkeypatch.setenv("CPU_TEMP_COMPENSATION_FACTOR", value)
        from logger import load_config

        with pytest.raises(ValueError, match="CPU_TEMP_COMPENSATION_FACTOR"):
            load_config()

    @pytest.mark.parametrize("value", ["0", "-1", "61", "abc"])
    def test_invalid_smoothing_window_fails_naming_the_variable(
        self, monkeypatch, value
    ):
        monkeypatch.setenv("CPU_TEMP_SMOOTHING_WINDOW", value)
        from logger import load_config

        with pytest.raises(ValueError, match="CPU_TEMP_SMOOTHING_WINDOW"):
            load_config()
