#!/usr/bin/env python3
"""Regression tests for the 1.2.0 review fixes.

Covers per-reading UTC timestamps, the bounded outage queue, partial sensor
failure, health recovery, counters, and shutdown flushing. All hardware and
database access is mocked; nothing here needs a Pi, MySQL, or the network.
"""

import asyncio
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
from mysql.connector import Error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conftest import make_reading, metric_value  # noqa: E402


class TestReadSensors:
    def test_reading_has_per_reading_utc_timestamp(self, stubbed_sensors):
        before = datetime.now(timezone.utc)
        data = stubbed_sensors.read_sensors()
        after = datetime.now(timezone.utc)

        assert data is not None
        timestamp = data["timestamp"]
        assert isinstance(timestamp, datetime)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        assert before - timedelta(seconds=5) <= timestamp <= after + timedelta(seconds=5)
        # Raw 21.5 °C, CPU 42 °C, default factor 2.25:
        # 21.5 - (42 - 21.5) / 2.25 = 12.39 °C compensated.
        assert data["temperature"] == pytest.approx(12.3889, abs=1e-3)
        assert data["pm25"] == 7.0

    def test_pms_failure_yields_none_not_zero(self, stubbed_sensors):
        stubbed_sensors.pms_sensor.read.side_effect = TimeoutError("no frame")
        data = stubbed_sensors.read_sensors()

        assert data is not None  # other sensors still recorded
        assert data["pm1"] is None
        assert data["pm25"] is None
        assert data["pm10"] is None
        # Raw 21.5 °C, CPU 42 °C, default factor 2.25:
        # 21.5 - (42 - 21.5) / 2.25 = 12.39 °C compensated.
        assert data["temperature"] == pytest.approx(12.3889, abs=1e-3)

    def test_one_sensor_failure_does_not_lose_the_rest(self, stubbed_sensors):
        stubbed_sensors.light_sensor.read.side_effect = OSError("i2c error")
        data = stubbed_sensors.read_sensors()

        assert data is not None
        assert data["light"] is None
        # Raw 21.5 °C, CPU 42 °C, default factor 2.25:
        # 21.5 - (42 - 21.5) / 2.25 = 12.39 °C compensated.
        assert data["temperature"] == pytest.approx(12.3889, abs=1e-3)
        assert data["pm25"] == 7.0

    def test_nan_from_sensor_becomes_none(self, stubbed_sensors):
        stubbed_sensors.bme280_sensor.get_temperature.return_value = math.nan
        stubbed_sensors.bme280_sensor.get_humidity.return_value = math.inf
        data = stubbed_sensors.read_sensors()

        assert data is not None
        assert data["temperature"] is None
        assert data["humidity"] is None
        assert data["pressure"] == 1013.25

    def test_cpu_temperature_failure_is_none_not_zero(self, sensor_logger):
        with patch("builtins.open", side_effect=OSError("no thermal zone")):
            assert sensor_logger.get_cpu_temperature() is None

    def test_success_counter_increments_once_per_reading(self, stubbed_sensors):
        before = metric_value("sensor_readings_success_total") or 0
        assert stubbed_sensors.read_sensors() is not None
        after = metric_value("sensor_readings_success_total") or 0
        assert after - before == 1

    def test_last_success_gauge_updates(self, stubbed_sensors):
        assert stubbed_sensors.read_sensors() is not None
        value = metric_value("sensor_last_success_timestamp_seconds")
        assert value is not None, "sensor_last_success_timestamp_seconds missing"
        assert abs(value - time.time()) < 60

    def test_health_recovers_and_gauge_set_on_success(self, stubbed_sensors):
        from logger import HEALTH_CHECK

        HEALTH_CHECK.set(0)
        assert stubbed_sensors.read_sensors() is not None
        assert metric_value("sensor_logger_health") == 1


class TestBoundedQueue:
    def test_outage_queue_drops_oldest_beyond_cap(self, monkeypatch):
        """During a DB outage the queue is capped; oldest readings drop."""
        from logger import EnviroSensorLogger

        monkeypatch.setenv("MAX_QUEUED_READINGS", "3")
        monkeypatch.setenv("BATCH_SIZE", "1")  # every reading attempts insert
        sensor_logger = EnviroSensorLogger(use_async=False, enable_prometheus=False)

        connection = MagicMock()
        connection.is_connected.return_value = True
        connection.cursor.return_value.executemany.side_effect = Error("db down")

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            with patch.object(sensor_logger, "setup_database", create=True):
                with patch("logger.time.sleep", create=True):
                    for index in range(5):
                        sensor_logger.log_to_database(
                            make_reading(temperature=20.0 + index)
                        )

        queued = list(sensor_logger.batch_data)
        assert len(queued) == 3
        assert [reading["temperature"] for reading in queued] == [22.0, 23.0, 24.0]

    def test_queue_cap_also_bounds_unflushed_batch(self, monkeypatch):
        from logger import EnviroSensorLogger

        monkeypatch.setenv("MAX_QUEUED_READINGS", "3")
        monkeypatch.setenv("BATCH_SIZE", "100")  # nothing flushes by size
        sensor_logger = EnviroSensorLogger(use_async=False, enable_prometheus=False)

        for index in range(5):
            sensor_logger.log_to_database(make_reading(temperature=20.0 + index))

        queued = list(sensor_logger.batch_data)
        assert len(queued) <= 3
        assert queued[-1]["temperature"] == 24.0


class TestShutdownFlush:
    def test_sync_shutdown_flushes_pending_batch(self, sensor_logger):
        connection = MagicMock()
        cursor = connection.cursor.return_value
        sensor_logger.batch_data = [make_reading(), make_reading(22.0)]
        sensor_logger.running = True

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            try:
                sensor_logger.shutdown()
            except KeyboardInterrupt:
                pytest.fail("shutdown() with no signal must not raise")

        cursor.executemany.assert_called_once()
        _, values = cursor.executemany.call_args.args
        assert len(values) == 2
        assert list(sensor_logger.batch_data) == []
        assert not sensor_logger.running

    def test_signal_handler_only_sets_stop_state(self, sensor_logger):
        """A signal must not do DB I/O in handler context; run() flushes."""
        import signal as signal_module

        sensor_logger.batch_data = [make_reading()]
        sensor_logger.running = True
        handler = getattr(sensor_logger, "_handle_signal", None) or getattr(
            sensor_logger, "handle_signal", None
        )
        if handler is None:
            pytest.skip("no dedicated signal handler exposed; see run() flush test")
        with patch.object(sensor_logger, "_insert_batch") as insert:
            handler(signal_module.SIGTERM, None)
        insert.assert_not_called()
        stop_event = getattr(sensor_logger, "stop_event", None)
        assert (stop_event is not None and stop_event.is_set()) or not sensor_logger.running

    def test_async_flush_batch(self, sensor_logger):
        connection = MagicMock()
        sensor_logger.batch_data = [make_reading()]
        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            result = asyncio.run(sensor_logger.flush_batch_async())
        assert result is True
        assert list(sensor_logger.batch_data) == []
