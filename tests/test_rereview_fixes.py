#!/usr/bin/env python3
"""Regressions for the PR #29 re-review findings.

Watchdog/READY gating, I2C serialisation, daemon executors, partial
sensor health, shutdown-deadline enforcement, spool caps/retry/close
race, schema-migration verification, range-probed rollup, and config
validation. No hardware, MySQL, or network.
"""

import asyncio
import os
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from mysql.connector import Error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conftest import make_reading, metric_value  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _poison_error():
    err = Error("Data too long for column")
    err.errno = 1406
    return err


def _full_readings_columns():
    import logger as m

    columns = {"id": "NO", "timestamp": "NO"}
    columns.update({c: "YES" for c in m.MEASUREMENT_FIELDS})
    columns.update({c: "YES" for c in m._READINGS_V2_COLUMNS})
    return columns


def _full_daily_columns():
    import logger as m

    columns = {"date": "NO", "reading_count": "NO"}
    columns.update({c: "YES" for c in m._DAILY_V2_COLUMNS})
    return columns


def _migration_connection(readings, daily, index_rows):
    connection = MagicMock()
    cursor = connection.cursor.return_value

    def fetchall():
        sql = str(cursor.execute.call_args.args[0])
        if "STATISTICS" in sql:
            return index_rows
        cols = readings if "sensor_readings" in str(
            cursor.execute.call_args.args[1]) else daily
        return [(k, v) for k, v in cols.items()]

    cursor.fetchall.side_effect = fetchall
    return connection


def _statements(connection):
    cursor = connection.cursor.return_value
    return [str(c.args[0]) for c in cursor.execute.call_args_list]


class TestMigrationVerification:
    def test_both_tables_missing_fails_clearly(self, sensor_logger):
        # The real no-CREATE-privilege case: fresh DB, connectDB.sql
        # never imported. Must not silently succeed.
        connection = _migration_connection({}, {}, [])
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            with pytest.raises(Exception, match="sensor_readings"):
                sensor_logger.create_table_if_not_exists()

    def test_one_table_missing_fails_clearly(self, sensor_logger):
        connection = _migration_connection(
            _full_readings_columns(), {}, [(0, "reading_uuid", 1)])
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            with pytest.raises(Exception, match="sensor_daily_stats"):
                sensor_logger.create_table_if_not_exists()

    @pytest.mark.parametrize("index_rows", [
        [(1, "reading_uuid", 1)],   # exists but not unique
        [(0, "timestamp", 1)],      # unique but wrong column
        [(0, "reading_uuid", 1), (0, "timestamp", 2)],  # composite
    ])
    def test_bad_unique_index_corrected(self, sensor_logger, index_rows):
        connection = _migration_connection(
            _full_readings_columns(), _full_daily_columns(), index_rows)
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            sensor_logger.create_table_if_not_exists()
        alters = [s for s in _statements(connection)
                  if s.startswith("ALTER TABLE sensor_readings")]
        assert len(alters) == 1
        assert "DROP INDEX uq_sensor_readings_reading_uuid" in alters[0]
        assert "ADD UNIQUE INDEX uq_sensor_readings_reading_uuid" \
            in alters[0]

    def test_good_unique_index_left_alone(self, sensor_logger):
        connection = _migration_connection(
            _full_readings_columns(), _full_daily_columns(),
            [(0, "reading_uuid", 1)])
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            sensor_logger.create_table_if_not_exists()
        assert not [s for s in _statements(connection)
                    if s.startswith("ALTER")]

    def test_multi_add_single_alter_per_table(self, sensor_logger):
        readings = {"id": "NO", "timestamp": "NO", "temperature": "NO"}
        import logger as m
        readings.update({
            c: "YES" for c in m.MEASUREMENT_FIELDS if c != "temperature"
        })
        daily = {"date": "NO"}
        connection = _migration_connection(readings, daily, [])
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            sensor_logger.create_table_if_not_exists()
        alters = [s for s in _statements(connection)
                  if s.startswith("ALTER")]
        assert len(alters) == 2  # one per table, not one per column
        readings_alter = [s for s in alters if "sensor_readings" in s][0]
        assert readings_alter.count("ADD COLUMN") == \
            len(m._READINGS_V2_COLUMNS)
        assert "MODIFY temperature FLOAT NULL" in readings_alter
        daily_alter = [s for s in alters if "sensor_daily_stats" in s][0]
        assert daily_alter.count("ADD COLUMN") == \
            len(m._DAILY_V2_COLUMNS) + 1  # + reading_count


class TestConfigValidation:
    def test_calibration_version_length(self, monkeypatch):
        import logger as m

        monkeypatch.setenv("CALIBRATION_VERSION", "x" * 65)
        with pytest.raises(ValueError, match="CALIBRATION_VERSION"):
            m.load_config(force_reload=True)
        monkeypatch.setenv("CALIBRATION_VERSION", "x" * 64)
        assert m.load_config(force_reload=True).calibration_version \
            == "x" * 64

    def test_relative_spool_path_anchored_beside_logger(self, monkeypatch):
        import logger as m

        monkeypatch.setenv("SPOOL_PATH", "relative-spool.sqlite3")
        config = m.load_config(force_reload=True)
        assert config.spool_path == os.path.join(
            REPO, "relative-spool.sqlite3")
        assert not os.path.exists(config.spool_path)

    def test_spool_dead_letter_max_validated(self, monkeypatch):
        import logger as m

        monkeypatch.setenv("SPOOL_DEAD_LETTER_MAX", "7")
        assert m.load_config(force_reload=True).spool_dead_letter_max == 7
        monkeypatch.setenv("SPOOL_DEAD_LETTER_MAX", "0")
        with pytest.raises(ValueError, match="SPOOL_DEAD_LETTER_MAX"):
            m.load_config(force_reload=True)


class TestWatchdog:
    def _ready_logger(self, sensor_logger):
        sensor_logger._ready_sent = True
        sensor_logger._last_reading_success_monotonic = time.monotonic()
        sensor_logger._touch_loop_heartbeat()
        return sensor_logger

    def test_no_ping_before_ready(self, sensor_logger):
        sensor_logger._last_reading_success_monotonic = time.monotonic()
        with patch("logger.sd_notify", return_value=True) as notify:
            assert sensor_logger._notify_watchdog(force=True) is False
        notify.assert_not_called()

    def test_hung_sensor_blocks_ping_until_it_returns(self, sensor_logger):
        self._ready_logger(sensor_logger)
        future = Future()
        sensor_logger._sensor_inflight["i2c"] = future
        sensor_logger._hung_sensor_groups.add("i2c")
        with patch("logger.sd_notify", return_value=True) as notify:
            assert sensor_logger._notify_watchdog(force=True) is False
            notify.assert_not_called()
            future.set_result({})
            assert sensor_logger._notify_watchdog(force=True) is True
        notify.assert_called_once_with("WATCHDOG=1")

    def test_long_interval_wait_still_pings(self, sensor_logger):
        self._ready_logger(sensor_logger)
        sensor_logger.reading_interval = 86400
        sensor_logger._last_reading_success_monotonic = \
            time.monotonic() - 3600
        sensor_logger._touch_loop_heartbeat()
        assert sensor_logger._watchdog_eligible() is True

    def test_stale_heartbeat_blocks_unless_activity(self, sensor_logger):
        self._ready_logger(sensor_logger)
        sensor_logger._loop_heartbeat_monotonic = time.monotonic() - 3600
        assert sensor_logger._watchdog_eligible() is False
        with sensor_logger._watchdog_activity("maintenance", 600):
            assert sensor_logger._watchdog_eligible() is True
        sensor_logger._watchdog_activities.append(
            ["maintenance", time.monotonic() - 1])
        assert sensor_logger._watchdog_eligible() is False

    def test_no_recent_success_blocks_ping(self, sensor_logger):
        self._ready_logger(sensor_logger)
        sensor_logger.reading_interval = 60
        sensor_logger._last_reading_success_monotonic = \
            time.monotonic() - 3600
        sensor_logger._touch_loop_heartbeat()
        assert sensor_logger._watchdog_eligible() is False

    def test_ready_after_first_read_sync(self, sensor_logger):
        calls = []

        def read():
            calls.append("read")
            return make_reading()

        def log(_data):
            calls.append("log")
            sensor_logger._stop_event.set()
            return True

        sensor_logger.read_sensors = read
        sensor_logger.log_to_database = log
        sensor_logger.maybe_flush = lambda: True
        sensor_logger.maybe_run_maintenance = lambda: True
        with patch("logger.sd_notify", return_value=True) as notify:
            sensor_logger._run_sync()
        # READY only after the first read returned a reading.
        notify.assert_called_once_with("READY=1\nWATCHDOG=1")
        assert calls == ["read", "log"]

    def test_ready_not_sent_when_first_read_fails(self, sensor_logger):
        attempts = {"n": 0}

        def read():
            attempts["n"] += 1
            if attempts["n"] == 1:
                return None
            return make_reading()

        sensor_logger.read_sensors = read
        sensor_logger.log_to_database = (
            lambda _d: sensor_logger._stop_event.set() or True)
        sensor_logger.maybe_flush = lambda: True
        sensor_logger.maybe_run_maintenance = lambda: True
        sensor_logger.reading_interval = 0
        with patch("logger.sd_notify", return_value=True) as notify:
            sensor_logger._run_sync()
        assert attempts["n"] == 2
        notify.assert_called_once_with("READY=1\nWATCHDOG=1")

    def test_async_long_interval_heartbeat_and_ready(self, sensor_logger):
        sensor_logger.reading_interval = 3600
        sensor_logger.read_sensors_async = AsyncMock(
            return_value=make_reading())
        sensor_logger.log_to_database_async = AsyncMock(return_value=True)
        sensor_logger.maybe_flush = lambda: True
        sensor_logger.maybe_run_maintenance = lambda: True
        heartbeat_at_stop = {}

        def stop():
            heartbeat_at_stop["age"] = (
                time.monotonic()
                - sensor_logger._loop_heartbeat_monotonic)
            sensor_logger._stop_event.set()

        timer = threading.Timer(1.2, stop)
        with patch("logger.sd_notify", return_value=True) as notify:
            timer.start()
            try:
                asyncio.run(sensor_logger._async_main())
            finally:
                timer.cancel()
        notify.assert_called_once_with("READY=1\nWATCHDOG=1")
        # Heartbeat refreshed during the long async wait, not frozen
        # at cycle start.
        assert heartbeat_at_stop["age"] < 0.6


class TestI2cSerialisation:
    def test_i2c_serial_pms_parallel(self, stubbed_sensors):
        order = []
        pms_started = threading.Event()
        gas_readings = stubbed_sensors.gas_sensor.read_all.return_value
        pm_data = stubbed_sensors.pms_sensor.read.return_value

        def bme_temperature():
            order.append("bme280")
            # Deadlocks (until timeout) if PMS cannot run in parallel.
            assert pms_started.wait(timeout=5)
            return 21.5

        def pms_read():
            order.append("pms5003")
            pms_started.set()
            return pm_data

        stubbed_sensors.bme280_sensor.get_temperature.side_effect = \
            bme_temperature
        stubbed_sensors.light_sensor.read.side_effect = (
            lambda: order.append("light") or 120.0)
        stubbed_sensors.gas_sensor.read_all.side_effect = (
            lambda: order.append("gas") or gas_readings)
        stubbed_sensors.pms_sensor.read.side_effect = pms_read

        reading = stubbed_sensors.read_sensors()
        assert reading is not None
        assert reading["pm25"] == 7.0
        # I2C group strictly serial in order; PMS overlapped it.
        assert order.index("bme280") < order.index("light") \
            < order.index("gas")
        assert order.index("pms5003") < order.index("light")


class TestDaemonExecutor:
    def test_workers_are_daemon_and_shutdown_does_not_join(self):
        from logger import _DaemonExecutor

        executor = _DaemonExecutor(max_workers=1, thread_name_prefix="t")
        release = threading.Event()
        future = executor.submit(release.wait, 30)
        deadline = time.monotonic() + 5
        while not executor._threads and time.monotonic() < deadline:
            time.sleep(0.01)
        assert executor._threads[0].daemon is True
        start = time.monotonic()
        executor.shutdown(wait=False, cancel_futures=True)
        assert time.monotonic() - start < 1
        release.set()
        assert future.result(timeout=5) is True

    def test_wedged_worker_does_not_block_process_exit(self):
        code = (
            "import time\n"
            "from logger import _DaemonExecutor\n"
            "ex = _DaemonExecutor(max_workers=1)\n"
            "ex.submit(time.sleep, 30)\n"
            "ex.shutdown(wait=False, cancel_futures=True)\n"
            "print('exiting', flush=True)\n"
        )
        start = time.monotonic()
        result = subprocess.run(
            [sys.executable, "-c", code], cwd=REPO,
            capture_output=True, text=True, timeout=15,
        )
        assert result.returncode == 0, result.stderr
        assert "exiting" in result.stdout
        assert time.monotonic() - start < 10


class TestPartialHealth:
    def test_partial_sensor_death_sets_health_zero(self, stubbed_sensors):
        assert stubbed_sensors.read_sensors() is not None
        assert metric_value("sensor_logger_health") == 1
        stubbed_sensors.pms_sensor.read.side_effect = RuntimeError("dead")
        reading = stubbed_sensors.read_sensors()
        assert reading is not None  # surviving sensors still recorded
        assert reading["pm25"] is None
        assert metric_value("sensor_logger_sensor_health") == 0
        assert metric_value("sensor_logger_health") == 0
        stubbed_sensors.pms_sensor.read.side_effect = None
        assert stubbed_sensors.read_sensors() is not None
        assert metric_value("sensor_logger_health") == 1

    def test_pms_skipped_by_interval_is_not_partial(self, stubbed_sensors):
        stubbed_sensors.pms_reading_interval_seconds = 3600
        stubbed_sensors._last_pms_attempt_monotonic = time.monotonic()
        reading = stubbed_sensors.read_sensors()
        assert reading is not None
        assert reading["pm25"] is None
        assert metric_value("sensor_logger_sensor_health") == 1

    def test_hung_sensor_health_and_watchdog(self, stubbed_sensors):
        object.__setattr__(
            stubbed_sensors.config, "sensor_read_timeout_seconds", 0.2)
        object.__setattr__(stubbed_sensors.config, "pms_timeout_seconds", 0.2)
        release = threading.Event()
        pm_data = stubbed_sensors.pms_sensor.read.return_value

        def hang():
            release.wait(timeout=10)
            return pm_data

        stubbed_sensors.pms_sensor.read.side_effect = hang
        try:
            reading = stubbed_sensors.read_sensors()
            assert reading is not None
            assert reading["pm25"] is None
            assert metric_value("sensor_logger_sensor_health") == 0
            stubbed_sensors._ready_sent = True
            stubbed_sensors._touch_loop_heartbeat()
            with patch("logger.sd_notify", return_value=True) as notify:
                assert stubbed_sensors._notify_watchdog(force=True) is False
                notify.assert_not_called()
        finally:
            release.set()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            future = stubbed_sensors._sensor_inflight.get("pms5003")
            if future is not None and future.done():
                break
            time.sleep(0.01)
        with patch("logger.sd_notify", return_value=True):
            assert stubbed_sensors._notify_watchdog(force=True) is True


class TestShutdownDeadline:
    def test_statement_timeout_capped_by_deadline(self, sensor_logger):
        cursor = MagicMock()
        sensor_logger._set_statement_timeout(
            cursor, deadline=time.monotonic() + 2)
        timeout = cursor.execute.call_args.args[1][0]
        assert 0 < timeout <= 2
        with pytest.raises(Exception, match="deadline"):
            sensor_logger._set_statement_timeout(
                cursor, deadline=time.monotonic() - 1)

    def test_setup_database_past_deadline_never_connects(
            self, sensor_logger):
        with patch("logger.pooling.MySQLConnectionPool") as pool:
            with pytest.raises(Exception, match="deadline|Failed"):
                sensor_logger.setup_database(
                    deadline=time.monotonic() - 1)
        pool.assert_not_called()

    def test_insert_past_deadline_keeps_queue(self, sensor_logger):
        sensor_logger.batch_data = [make_reading()]
        assert sensor_logger._insert_batch(
            force=True, deadline=time.monotonic() - 1) is False
        assert len(sensor_logger.batch_data) == 1

    def test_deadline_mid_poison_split_rolls_back(self, sensor_logger):
        connection = MagicMock()
        connection.is_connected.return_value = True
        cursor = connection.cursor.return_value

        def executemany(sql, values):
            time.sleep(0.3)
            raise _poison_error()

        cursor.executemany.side_effect = executemany
        readings = [make_reading(), make_reading(22.0)]
        with pytest.raises(Exception, match="deadline"):
            sensor_logger._insert_snapshot(
                connection, cursor, readings,
                deadline=time.monotonic() + 0.1)
        connection.rollback.assert_called()
        connection.commit.assert_not_called()

    def test_poison_split_one_commit_with_savepoints(self, sensor_logger):
        readings = []
        for index in range(4):
            reading = make_reading(20.0 + index)
            reading["reading_uuid"] = f"uuid-{index}"
            readings.append(reading)
        sensor_logger.batch_data = list(readings)
        spool = sensor_logger._get_spool()
        for reading in readings:
            spool.add(reading)
        connection = MagicMock()
        connection.is_connected.return_value = True
        cursor = connection.cursor.return_value

        def executemany(sql, values):
            if any(v[0] == "uuid-2" for v in values):
                raise _poison_error()

        cursor.executemany.side_effect = executemany
        with patch.object(sensor_logger, "get_db_connection",
                          return_value=connection):
            assert sensor_logger._insert_batch() is True
        # One commit for the whole snapshot, not one per chunk.
        connection.commit.assert_called_once_with()
        statements = _statements(connection)
        assert any(s.startswith("SAVEPOINT") for s in statements)
        assert any(s.startswith("ROLLBACK TO SAVEPOINT")
                   for s in statements)
        assert list(sensor_logger.batch_data) == []
        counts = spool.counts()
        assert counts.get("dead_letter") == 1
        assert counts.get("pending", 0) == 0
        assert spool.pending_count() == 0


class TestSpoolFixes:
    def test_dead_letter_cap_prunes_oldest(self, tmp_path):
        from sensor_spool import ReadingSpool

        spool = ReadingSpool(
            str(tmp_path / "s.sqlite3"), max_dead_letter=2)
        for index in range(4):
            spool.add({"reading_uuid": f"u{index}"})
        spool.dead_letter_many(["u0", "u1", "u2", "u3"], "bad")
        assert spool.counts() == {"dead_letter": 2}
        assert spool.pending_count() == 0
        spool.close()

    def test_wal_and_synchronous_levels(self, tmp_path):
        from sensor_spool import ReadingSpool

        spool = ReadingSpool(str(tmp_path / "s.sqlite3"))
        assert spool._conn.execute(
            "PRAGMA journal_mode").fetchone()[0] == "wal"
        spool.add({"reading_uuid": "u1"})
        # FULL (2) for the durable add...
        assert spool._conn.execute(
            "PRAGMA synchronous").fetchone()[0] == 2
        spool.remove(["u1"])
        # ...NORMAL (1) for self-healing bookkeeping.
        assert spool._conn.execute(
            "PRAGMA synchronous").fetchone()[0] == 1
        spool.close()
        with pytest.raises(sqlite3.Error):
            spool.add({"reading_uuid": "u2"})

    def test_load_spool_retries_transient_error(self, sensor_logger):
        reading = make_reading()
        reading["reading_uuid"] = "replay-uuid"
        spool = sensor_logger._get_spool()
        spool.add(reading)
        real_pending = spool.pending
        attempts = {"n": 0}

        def flaky_pending(limit=None):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise sqlite3.OperationalError("transient")
            return real_pending(limit)

        with patch.object(spool, "pending", side_effect=flaky_pending):
            sensor_logger._load_spool()
            assert sensor_logger._spool_loaded is False
            assert len(sensor_logger.batch_data) == 0
            sensor_logger._load_spool()
        assert sensor_logger._spool_loaded is True
        assert len(sensor_logger.batch_data) == 1

    def test_close_does_not_resurrect_spool(self, sensor_logger):
        spool = sensor_logger._get_spool()
        assert spool is not None
        path = sensor_logger.config.spool_path
        sensor_logger.close()
        for suffix in ("", "-wal", "-shm"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
        assert sensor_logger._get_spool() is None
        assert not os.path.exists(path)

    def test_trim_removes_from_spool_in_one_call(self, sensor_logger):
        sensor_logger.max_queued_readings = 3
        spool = sensor_logger._get_spool()
        readings = []
        for index in range(5):
            reading = make_reading(20.0 + index)
            reading["reading_uuid"] = f"trim-{index}"
            readings.append(reading)
            spool.add(reading)
        from collections import deque
        sensor_logger.batch_data = deque(readings)
        with patch.object(spool, "remove", wraps=spool.remove) as remove:
            with sensor_logger._batch_lock:
                sensor_logger._ensure_deque_locked()
                sensor_logger._trim_queue_locked()
        remove.assert_called_once_with(["trim-0", "trim-1"])
        assert len(sensor_logger.batch_data) == 3
        assert spool.pending_count() == 3

    def test_duplicate_uuid_queued_once(self, sensor_logger):
        sensor_logger.max_batch_size = 100
        reading = make_reading()
        reading["reading_uuid"] = "dup-uuid"
        assert sensor_logger.log_to_database(reading) is True
        assert sensor_logger.log_to_database(dict(reading)) is True
        assert len(sensor_logger.batch_data) == 1


class TestRollupRangeProbe:
    def test_range_probe_no_full_scan(self, sensor_logger):
        today = datetime.now(timezone.utc).date()
        first = today - timedelta(days=10)
        last = today - timedelta(days=1)
        missing_with_data = today - timedelta(days=3)
        missing_without_data = today - timedelta(days=5)
        summarised = [
            (first + timedelta(days=n),) for n in range(10)
            if first + timedelta(days=n)
            not in (missing_with_data, missing_without_data)
        ]
        queries = []

        def query(sql, params, description):
            queries.append(sql)
            if "MIN(timestamp)" in sql:
                return [(
                    datetime.combine(first, datetime.min.time()),
                    datetime.combine(last, datetime.min.time()),
                )]
            if "FROM sensor_daily_stats" in sql:
                return summarised
            start = params[0].date()
            return [(1,)] if start == missing_with_data else []

        with patch.object(sensor_logger, "_query_maintenance",
                          side_effect=query), \
                patch.object(sensor_logger, "rollup_daily_stats") as roll:
            rolled, complete = sensor_logger.rollup_missing_daily_stats()
        assert (rolled, complete) == (1, True)
        roll.assert_called_once_with(missing_with_data)
        joined = " ".join(queries)
        assert "NOT IN" not in joined
        assert "DISTINCT DATE" not in joined
        assert "timestamp >= %s AND timestamp < %s" in joined

    def test_maintenance_runs_under_watchdog_activity(self, sensor_logger):
        sensor_logger.db_pool = MagicMock()
        seen = {}

        def rollup():
            seen["activities"] = list(sensor_logger._watchdog_activities)
            return 0, True

        with patch.object(sensor_logger, "rollup_missing_daily_stats",
                          side_effect=rollup), \
                patch.object(sensor_logger, "cleanup_old_data"):
            assert sensor_logger.maybe_run_maintenance() is True
        assert seen["activities"]
        assert seen["activities"][0][0] == "maintenance"


class TestWatchdogActivitySemantics:
    def test_sensor_read_activity_does_not_waive_recency(
            self, sensor_logger):
        sensor_logger._ready_sent = True
        sensor_logger.reading_interval = 60
        sensor_logger._last_reading_success_monotonic = \
            time.monotonic() - 3600
        sensor_logger._touch_loop_heartbeat()
        with sensor_logger._watchdog_activity("sensor-read", 600):
            assert sensor_logger._watchdog_eligible() is False

    def test_sensor_read_activity_waives_stale_heartbeat(
            self, sensor_logger):
        sensor_logger._ready_sent = True
        sensor_logger._last_reading_success_monotonic = time.monotonic()
        sensor_logger._loop_heartbeat_monotonic = time.monotonic() - 3600
        with sensor_logger._watchdog_activity("sensor-read", 600):
            assert sensor_logger._watchdog_eligible() is True

    def test_schema_activity_budget_long_for_ddl(self, sensor_logger):
        assert sensor_logger._schema_activity_budget() >= 900
        capped = sensor_logger._schema_activity_budget(
            deadline=time.monotonic() + 5)
        assert capped <= 35


class TestConnectionTimeoutCap:
    def test_existing_pool_timeouts_capped_for_shutdown(
            self, sensor_logger):
        connection = MagicMock()
        connection.read_timeout = 30
        connection.write_timeout = 30
        sensor_logger._cap_connection_timeouts(
            connection, time.monotonic() + 5)
        assert connection.read_timeout <= 5
        assert connection.write_timeout <= 5
