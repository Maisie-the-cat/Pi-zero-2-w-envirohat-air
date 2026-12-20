#!/usr/bin/env python3
"""Reliability regressions: timeouts, health split, spool, idempotency,
poison rows, rollup backfill, config hardening, derived values."""

import math
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from mysql.connector import Error

from conftest import make_reading, metric_value


def _poison_error():
    err = Error("Data too long for column")
    err.errno = 1406
    return err


class TestConfigHardening:
    def test_placeholder_password_rejected(self, monkeypatch):
        import logger as m
        monkeypatch.setenv("DB_PASSWORD", "CHANGE_ME")
        with pytest.raises(ValueError, match="placeholder"):
            m.load_config(force_reload=True)

    def test_empty_password_rejected(self, monkeypatch):
        import logger as m
        monkeypatch.setenv("DB_PASSWORD", "")
        with pytest.raises(ValueError, match="empty"):
            m.load_config(force_reload=True)

    def test_non_loopback_prometheus_rejected(self, monkeypatch):
        import logger as m
        monkeypatch.setenv("PROMETHEUS_BIND_ADDRESS", "0.0.0.0")  # nosec B104 - testing rejection
        with pytest.raises(ValueError, match="not loopback"):
            m.load_config(force_reload=True)
        monkeypatch.setenv("PROMETHEUS_ALLOW_NON_LOOPBACK", "true")
        assert m.load_config(force_reload=True).prometheus_bind_address \
            == "0.0.0.0"  # nosec B104

    def test_prometheus_hostname_rejected(self, monkeypatch):
        import logger as m
        monkeypatch.setenv("PROMETHEUS_BIND_ADDRESS", "localhost")
        with pytest.raises(ValueError, match="not an IP"):
            m.load_config(force_reload=True)

    def test_tls_config(self, monkeypatch):
        import logger as m
        monkeypatch.setenv("DB_SSL_MODE", "verify_ca")
        with pytest.raises(ValueError, match="DB_SSL_CA"):
            m.load_config(force_reload=True)
        monkeypatch.setenv("DB_SSL_CA", "/etc/ssl/ca.pem")
        cfg = m.load_config(force_reload=True)
        assert cfg.db_config["ssl_ca"] == "/etc/ssl/ca.pem"
        assert cfg.db_config["ssl_verify_cert"] is True
        assert cfg.db_config["ssl_disabled"] is False
        assert cfg.db_config["read_timeout"] == \
            cfg.db_statement_timeout_seconds

    def test_pool_default_one(self, sensor_logger):
        assert sensor_logger.config.connection_pool_size == 1


class TestHealthSplit:
    def test_sensor_success_does_not_mask_db_outage(self, stubbed_sensors):
        stubbed_sensors._mark_db_unhealthy()
        assert stubbed_sensors.read_sensors() is not None
        assert metric_value("sensor_logger_sensor_health") == 1
        assert metric_value("sensor_logger_db_health") == 0
        assert metric_value("sensor_logger_health") == 0
        stubbed_sensors._mark_db_success()
        assert metric_value("sensor_logger_health") == 1

    def test_dead_sensor_gauge_is_nan_not_frozen(self, stubbed_sensors):
        stubbed_sensors.read_sensors()
        assert metric_value("sensor_pm25_ugm3") == 7.0
        stubbed_sensors.pms_sensor.read.side_effect = RuntimeError("dead")
        stubbed_sensors.read_sensors()
        assert math.isnan(metric_value("sensor_pm25_ugm3"))


class TestSensorTimeout:
    def test_hung_pms_times_out_and_others_survive(
            self, stubbed_sensors, monkeypatch):
        import logger as m
        cfg = stubbed_sensors.config
        object.__setattr__(cfg, "sensor_read_timeout_seconds", 0.2)
        object.__setattr__(cfg, "pms_timeout_seconds", 0.2)

        def hang():
            time.sleep(2)
            raise RuntimeError("late")

        stubbed_sensors.pms_sensor.read.side_effect = hang
        start = time.monotonic()
        reading = stubbed_sensors.read_sensors()
        assert time.monotonic() - start < 1.5
        assert reading["pm25"] is None
        assert reading["temperature"] is not None
        assert m is not None


class TestSpoolAndIdempotency:
    def test_spool_replay_after_restart(self, sensor_logger, tmp_path):
        reading = make_reading()
        sensor_logger.max_batch_size = 100
        assert sensor_logger.log_to_database(reading) is True
        assert len(sensor_logger.batch_data) == 1

        from logger import EnviroSensorLogger
        restarted = EnviroSensorLogger(
            use_async=False, enable_prometheus=False,
            config=sensor_logger.config,
        )
        restarted._load_spool()
        assert len(restarted.batch_data) == 1
        assert restarted.batch_data[0]["temperature"] == 21.5
        assert restarted.batch_data[0]["reading_uuid"]

    def test_insert_uses_uuid_and_clears_spool(self, sensor_logger):
        sensor_logger.max_batch_size = 100
        sensor_logger.log_to_database(make_reading())
        connection = MagicMock()
        cursor = connection.cursor.return_value
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            assert sensor_logger.flush_batch() is True
        query, values = cursor.executemany.call_args.args
        assert "ON DUPLICATE KEY UPDATE id = id" in query
        assert values[0][0]  # reading_uuid bound first
        assert sensor_logger._get_spool().counts().get("pending", 0) == 0

    def test_poison_row_dead_lettered_others_insert(self, sensor_logger):
        good = make_reading()
        bad = make_reading(22.0)
        good["reading_uuid"] = "good-uuid"
        bad["reading_uuid"] = "bad-uuid"
        sensor_logger.batch_data = [good, bad]
        spool = sensor_logger._get_spool()
        spool.add(good)
        spool.add(bad)
        connection = MagicMock()
        cursor = connection.cursor.return_value
        connection.is_connected.return_value = True

        def executemany(sql, values):
            if any(v[0] == "bad-uuid" for v in values):
                raise _poison_error()

        cursor.executemany.side_effect = executemany
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            assert sensor_logger._insert_batch() is True
        assert list(sensor_logger.batch_data) == []
        counts = spool.counts()
        assert counts.get("dead_letter") == 1
        assert counts.get("pending", 0) == 0


class TestRollupBackfill:
    @staticmethod
    def _range_query(first_day, last_day):
        """_query_maintenance fake for the range-probing backfill."""
        def query(sql, params, description):
            if "MIN(timestamp)" in sql:
                return [(
                    datetime.combine(first_day, datetime.min.time()),
                    datetime.combine(last_day, datetime.min.time()),
                )]
            if "FROM sensor_daily_stats" in sql:
                return []  # no summaries yet
            return [(1,)]  # day probe: readings exist
        return query

    def test_backfill_then_prune_only_when_complete(self, sensor_logger):
        sensor_logger.db_pool = MagicMock()
        today = datetime.now(timezone.utc).date()
        with patch.object(
                sensor_logger, "_query_maintenance",
                side_effect=self._range_query(
                    today - timedelta(days=3),
                    today - timedelta(days=1),
                )), \
                patch.object(sensor_logger, "rollup_daily_stats") as roll, \
                patch.object(sensor_logger, "cleanup_old_data") as clean:
            assert sensor_logger.maybe_run_maintenance() is True
        assert roll.call_count == 3
        clean.assert_called_once_with()

    def test_incomplete_backfill_skips_pruning(self, sensor_logger):
        sensor_logger.db_pool = MagicMock()
        today = datetime.now(timezone.utc).date()
        with patch.object(
                sensor_logger, "_query_maintenance",
                side_effect=self._range_query(
                    today - timedelta(days=400),
                    today - timedelta(days=1),
                )), \
                patch.object(sensor_logger, "rollup_daily_stats") as roll, \
                patch.object(sensor_logger, "cleanup_old_data") as clean:
            sensor_logger.maybe_run_maintenance()
        assert roll.call_count == 366  # capped; more remain
        clean.assert_not_called()


class TestProvenanceAndDerived:
    def test_reading_carries_provenance(self, stubbed_sensors):
        reading = stubbed_sensors.read_sensors()
        assert reading["temperature_raw"] == 21.5
        assert reading["humidity_raw"] == 48.0
        assert reading["compensation_factor"] == 2.25
        assert reading["reading_uuid"]
        assert reading["dew_point"] is not None
        assert reading["absolute_humidity"] > 0

    def test_derived_helpers(self):
        from logger import (
            absolute_humidity_g_m3, dew_point_celsius,
            sea_level_pressure_hpa,
        )
        assert dew_point_celsius(20.0, 100.0) == pytest.approx(20.0, abs=0.1)
        assert dew_point_celsius(20.0, 0.0) is None
        assert absolute_humidity_g_m3(20.0, 100.0) == pytest.approx(
            17.3, abs=0.5)
        assert sea_level_pressure_hpa(1000.0, 15.0, None) is None
        assert sea_level_pressure_hpa(1000.0, 15.0, 100.0) > 1000.0


class TestSchemaMigration:
    def test_missing_columns_migrated(self, sensor_logger):
        connection = MagicMock()
        cursor = connection.cursor.return_value
        readings = {c: "YES" for c in (
            "id", "timestamp", "temperature", "pressure", "humidity",
            "light", "oxidised", "reduced", "nh3", "pm1", "pm25",
            "pm10", "cpu_temp")}
        readings["temperature"] = "NO"  # pre-1.2 NOT NULL drift
        daily = {"date": "NO", "reading_count": "NO"}

        def fetchall():
            sql = str(cursor.execute.call_args.args[0])
            if "STATISTICS" in sql:
                return []  # no unique index yet
            cols = readings if "sensor_readings" in str(
                cursor.execute.call_args.args[1]) else daily
            return [(k, v) for k, v in cols.items()]

        cursor.fetchall.side_effect = fetchall
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            sensor_logger.create_table_if_not_exists()
        statements = [str(c.args[0]) for c in cursor.execute.call_args_list]
        assert any("ADD COLUMN reading_uuid" in s for s in statements)
        assert any("MODIFY temperature FLOAT NULL" in s for s in statements)
        assert any("ADD UNIQUE INDEX" in s for s in statements)
        assert any("sensor_schema_version" in s for s in statements)
