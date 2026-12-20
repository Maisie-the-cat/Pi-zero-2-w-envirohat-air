#!/usr/bin/env python3
"""Live MariaDB integration test (CI service container).

Skipped unless SENSOR_LOGGER_TEST_DB_* is set. CI imports connectDB.sql
as admin first, then runs this as the least-privilege runtime user:
insert (idempotent by reading_uuid), rollup backfill, retention prune.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datetime import datetime, timedelta, timezone

import pytest

pytestmark = pytest.mark.skipif(
    not os.getenv("SENSOR_LOGGER_TEST_DB_HOST"),
    reason="SENSOR_LOGGER_TEST_DB_* not set (no live MariaDB)",
)


def _config():
    from logger import Config
    return Config(
        db_host=os.environ["SENSOR_LOGGER_TEST_DB_HOST"],
        db_port=int(os.getenv("SENSOR_LOGGER_TEST_DB_PORT", "3306")),
        db_user=os.environ["SENSOR_LOGGER_TEST_DB_USER"],
        db_password=os.environ["SENSOR_LOGGER_TEST_DB_PASSWORD"],
        db_name=os.getenv("SENSOR_LOGGER_TEST_DB_NAME", "sensor_data"),
        spool_path=os.getenv(
            "SENSOR_LOGGER_TEST_SPOOL", "/tmp/sensor-test-spool.sqlite3"),  # nosec B108
        retention_days=1,
    )


def test_live_insert_rollup_and_prune():
    from logger import EnviroSensorLogger
    from conftest import make_reading

    logger = EnviroSensorLogger(
        use_async=False, enable_prometheus=False, config=_config())
    logger.setup_database()

    old = datetime.now(timezone.utc) - timedelta(days=3)
    reading = make_reading(timestamp=old)
    reading["reading_uuid"] = "integration-test-uuid-0001"
    logger.max_batch_size = 1
    assert logger.log_to_database(reading) is True
    # Ambiguous-commit retry: same uuid must not duplicate the row.
    assert logger.log_to_database(dict(reading)) is True

    conn = logger.get_db_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT COUNT(*) FROM sensor_readings WHERE reading_uuid=%s",
            (reading["reading_uuid"],))
        assert cursor.fetchone()[0] == 1
        cursor.close()
    finally:
        conn.close()

    rolled, complete = logger.rollup_missing_daily_stats()
    assert complete and rolled >= 1
    deleted = logger.cleanup_old_data()
    assert deleted >= 1
    logger.close()
