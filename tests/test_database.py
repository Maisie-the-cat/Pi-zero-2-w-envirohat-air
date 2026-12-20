#!/usr/bin/env python3
"""Database unit tests: mocked connection, no live MySQL required."""

import os
import re
import sys
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from mysql.connector import Error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from conftest import make_reading  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MEASUREMENT_COLUMNS = (
    "temperature", "pressure", "humidity", "light", "oxidised", "reduced",
    "nh3", "pm1", "pm25", "pm10", "cpu_temp",
)


def _sensor_readings_block(sql):
    """Extract the sensor_readings CREATE TABLE body from a SQL text."""
    match = re.search(
        r"CREATE TABLE IF NOT EXISTS sensor_readings\s*\((.*?)\)\s*(?:ENGINE|;|\"\"\")",
        sql, re.IGNORECASE | re.DOTALL,
    )
    assert match, "sensor_readings CREATE TABLE not found"
    return match.group(1)


def _assert_authoritative_schema(block, source):
    assert re.search(r"\bid\s+BIGINT\s+UNSIGNED\b", block, re.IGNORECASE), (
        f"{source}: id must be BIGINT UNSIGNED"
    )
    for column in MEASUREMENT_COLUMNS:
        line = re.search(rf"^\s*{column}\s+FLOAT\b(.*)$", block,
                         re.IGNORECASE | re.MULTILINE)
        assert line, f"{source}: {column} FLOAT column missing"
        assert "NOT NULL" not in line.group(1).upper(), (
            f"{source}: {column} must be nullable so partial readings store NULL"
        )
    indexes = re.findall(r"INDEX\s+\w+\s*\((\w+)\)", block, re.IGNORECASE)
    assert indexes == ["reading_uuid", "timestamp"], (
        f"{source}: expected uuid unique + timestamp indexes, got {indexes}"
    )
    assert "UNIQUE INDEX uq_sensor_readings_reading_uuid" in block


class TestSchemaConsistency:
    """logger.py DDL and connectDB.sql must describe the same table."""

    def test_logger_and_sql_file_schemas_agree(self):
        with open(os.path.join(REPO_ROOT, "logger.py")) as handle:
            logger_sql = handle.read()
        with open(os.path.join(REPO_ROOT, "connectDB.sql")) as handle:
            file_sql = handle.read()

        _assert_authoritative_schema(_sensor_readings_block(logger_sql), "logger.py")
        _assert_authoritative_schema(_sensor_readings_block(file_sql), "connectDB.sql")

    def test_daily_rollup_table_exists_in_sql_file(self):
        with open(os.path.join(REPO_ROOT, "connectDB.sql")) as handle:
            file_sql = handle.read()
        assert re.search(
            r"CREATE TABLE IF NOT EXISTS sensor_daily_stats", file_sql, re.IGNORECASE
        )

    def test_create_table_commits_and_closes_connection(self, sensor_logger):
        import logger as logger_module

        connection = MagicMock()
        cursor = connection.cursor.return_value
        sensor_logger.db_connection = None
        # A real server reports the full v2 schema; a mocked cursor
        # returning no columns now (correctly) looks like missing
        # tables and fails clearly, so report the real columns.
        readings = {
            column: "YES" for column in (
                "id", "timestamp", "reading_uuid", "temperature_raw",
                "humidity_raw", "compensation_factor",
                "calibration_version",
            ) + MEASUREMENT_COLUMNS
        }
        daily = {"date": "NO", "reading_count": "NO"}
        daily.update({
            column: "YES"
            for column in logger_module._DAILY_V2_COLUMNS
        })

        def fetchall():
            sql = str(cursor.execute.call_args.args[0])
            if "STATISTICS" in sql:
                return [(0, "reading_uuid", 1)]
            cols = readings if "sensor_readings" in str(
                cursor.execute.call_args.args[1]) else daily
            return [(k, v) for k, v in cols.items()]

        cursor.fetchall.side_effect = fetchall

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            sensor_logger.create_table_if_not_exists()

        statements = " ".join(
            str(call.args[0]) for call in cursor.execute.call_args_list
        )
        assert "CREATE TABLE IF NOT EXISTS sensor_readings" in statements
        connection.commit.assert_called()
        cursor.close.assert_called()


class TestDatabaseWrites:
    def test_insert_batch_parameterized_and_clears_batch(self, sensor_logger):
        connection = MagicMock()
        cursor = connection.cursor.return_value
        sensor_logger.batch_data = [make_reading(), make_reading(22.0)]

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            assert sensor_logger._insert_batch() is True

        query, values = cursor.executemany.call_args.args
        assert "INSERT INTO sensor_readings" in query
        assert query.count("%s") == 17
        assert "21.5" not in query  # values are bound, never interpolated
        assert len(values) == 2
        assert values[0][2] == 21.5
        assert values[1][2] == 22.0
        connection.commit.assert_called_once_with()
        assert list(sensor_logger.batch_data) == []

    def test_per_reading_timestamps_preserved_in_batch(self, sensor_logger):
        """Each row keeps the UTC time its reading was taken, not insert time."""
        connection = MagicMock()
        cursor = connection.cursor.return_value
        first = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        second = datetime(2026, 1, 1, 12, 1, 0, tzinfo=timezone.utc)
        sensor_logger.batch_data = [
            make_reading(timestamp=first),
            make_reading(22.0, timestamp=second),
        ]

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            assert sensor_logger._insert_batch() is True

        _, values = cursor.executemany.call_args.args
        inserted = [
            value[1].replace(tzinfo=None) if hasattr(value[1], "replace") else value[1]
            for value in values
        ]
        assert inserted == [first.replace(tzinfo=None), second.replace(tzinfo=None)]

    def test_none_measurements_insert_as_null(self, sensor_logger):
        connection = MagicMock()
        cursor = connection.cursor.return_value
        sensor_logger.batch_data = [make_reading(pm1=None, pm25=None, pm10=None)]

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            assert sensor_logger._insert_batch() is True

        _, values = cursor.executemany.call_args.args
        assert values[0][11:14] == (None, None, None)

    def test_insert_failure_keeps_batch_for_retry(self, sensor_logger):
        connection = MagicMock()
        connection.is_connected.return_value = True
        cursor = connection.cursor.return_value
        cursor.executemany.side_effect = Error("insert failed")
        reading = make_reading()
        sensor_logger.batch_data = [reading]

        with patch.object(sensor_logger, "get_db_connection", return_value=connection):
            with patch.object(sensor_logger, "setup_database", create=True):
                with patch("logger.time.sleep", create=True):
                    assert sensor_logger._insert_batch() is False

        connection.rollback.assert_called()
        assert list(sensor_logger.batch_data) == [reading]

    def test_log_to_database_flushes_at_batch_size(self, sensor_logger):
        sensor_logger.max_batch_size = 2
        with patch.object(sensor_logger, "_insert_batch", return_value=True) as insert:
            assert sensor_logger.log_to_database(make_reading()) is True
            insert.assert_not_called()
            assert sensor_logger.log_to_database(make_reading(22.0)) is True
            insert.assert_called_once_with()

    def test_flush_empty_batch_is_noop_success(self, sensor_logger):
        sensor_logger.batch_data = []
        assert sensor_logger.flush_batch() is True
