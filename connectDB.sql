-- MySQL/MariaDB schema for the Enviro+ Air HAT Sensor Logger (version 1.2.0)
--
-- This file is the authoritative schema. logger.py must match it, not the
-- other way round.
--
-- TIMEZONE: all timestamps are stored in UTC. `timestamp` is a DATETIME
-- (which carries no timezone), so the convention is by agreement: the
-- logger writes explicit UTC timestamps, and readers (Grafana) must be
-- configured to interpret the column as UTC and convert for display.
-- The DEFAULT CURRENT_TIMESTAMP below is only a fallback for rows inserted
-- without a timestamp; it uses the database session timezone, so set the
-- server/session timezone to UTC (e.g. default-time-zone='+00:00') if you
-- rely on it. Do not mix local-time and UTC rows in this table.
--
-- HOW TO IMPORT (manual install):
--   mysql -u root -p < connectDB.sql
-- Import as a database administrator: creating the database, tables and
-- the rollup procedure needs CREATE / CREATE ROUTINE privileges. The
-- logger's runtime user deliberately does NOT have those (see the
-- commented user/grants section at the bottom). setup.sh does the same
-- thing: it creates the user and imports this file as admin, then leaves
-- the runtime user with SELECT, INSERT, UPDATE, DELETE only.
--
-- This file is idempotent: re-running it does not drop or duplicate data.
-- Note CREATE TABLE IF NOT EXISTS does not alter an existing table; if you
-- are upgrading a pre-1.2.0 install whose measurement columns are NOT NULL,
-- run the commented migration at the bottom once, as admin.
--
-- INDEXES: the logger appends readings and Grafana primarily queries recent
-- rows ordered by timestamp. Keep the write path light: timestamp is the
-- only index on the hot sensor_readings table. Add measurement-specific
-- indexes only if EXPLAIN shows a real dashboard query needs one.

CREATE DATABASE IF NOT EXISTS sensor_data
    CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE sensor_data;

-- One row per reading. Measurement columns are NULLable on purpose: a
-- failed/absent sensor (e.g. PMS5003 not sampled this interval, or a gas
-- sensor that errored) must record NULL ("no data"), never a fake 0.0
-- that would poison averages. Only the timestamp is always known.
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
) ENGINE=InnoDB;

-- One row per UTC calendar day, filled by the rollup procedure below.
-- The primary key already indexes date; no duplicate date index is needed.
-- AVG/MIN/MAX ignore NULLs, so a day with some missing sensors still
-- summarises the readings that exist; reading_count counts all rows.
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
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------------
-- Daily rollup
-- ---------------------------------------------------------------------------
-- CALL rollup_sensor_daily_stats(NULL);          -- yesterday (UTC)
-- CALL rollup_sensor_daily_stats('2026-12-11');  -- a specific UTC date
--
-- Safe to re-run for the same date: the row is recomputed and replaced.
-- Schedule it once a day, after midnight UTC, e.g. from cron:
--   15 0 * * * mysql --defaults-extra-file=~/.my.cnf sensor_data \
--       -e "CALL rollup_sensor_daily_stats(NULL);"
-- (The runtime user's UPDATE/INSERT privileges are enough to CALL it if
-- the procedure is created by an admin with the default SQL SECURITY
-- DEFINER; alternatively run it as admin from cron.)
-- Or enable the optional EVENT at the bottom of this file.
DROP PROCEDURE IF EXISTS rollup_sensor_daily_stats;
DELIMITER $$
CREATE PROCEDURE rollup_sensor_daily_stats(IN p_date DATE)
BEGIN
    DECLARE v_date DATE;
    SET v_date = COALESCE(p_date, DATE_SUB(UTC_DATE(), INTERVAL 1 DAY));

    INSERT INTO sensor_daily_stats (
        date,
        avg_temperature, min_temperature, max_temperature,
        avg_humidity, min_humidity, max_humidity,
        avg_pressure, min_pressure, max_pressure,
        avg_pm25, max_pm25,
        reading_count
    )
    SELECT
        v_date,
        AVG(temperature), MIN(temperature), MAX(temperature),
        AVG(humidity), MIN(humidity), MAX(humidity),
        AVG(pressure), MIN(pressure), MAX(pressure),
        AVG(pm25), MAX(pm25),
        COUNT(*)
    FROM sensor_readings
    WHERE timestamp >= v_date
      AND timestamp < DATE_ADD(v_date, INTERVAL 1 DAY)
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
        reading_count = VALUES(reading_count);
END$$
DELIMITER ;

-- ---------------------------------------------------------------------------
-- Retention / downsampling
-- ---------------------------------------------------------------------------
-- Default policy: keep raw readings forever (RETENTION_DAYS=0 in .env).
-- At a 60-second interval that is ~1,440 rows/day (~525k rows/year), which
-- MariaDB on a Pi handles comfortably; the timestamp index keeps recent-row
-- queries fast regardless of table size.
--
-- If you set RETENTION_DAYS=N (>0) the logger deletes raw rows older than
-- N days. Make sure the daily rollup above runs first, so long-term history
-- survives in sensor_daily_stats (one small row per day) after the raw
-- rows are pruned. The equivalent manual statement is:
--
--   DELETE FROM sensor_readings
--   WHERE timestamp < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 365 DAY);
--
-- Run large deletes in batches (add LIMIT 10000 and repeat) to avoid a long
-- lock / huge undo log on the Pi. After a very large prune, an occasional
-- OPTIMIZE TABLE sensor_readings; reclaims the space (it rebuilds the
-- table, so run it while the logger is stopped).

-- Optional: let MariaDB run the rollup itself. Requires the event scheduler
-- (SET GLOBAL event_scheduler = ON; and event_scheduler=ON in my.cnf).
-- Uncomment to enable:
--
-- CREATE EVENT IF NOT EXISTS rollup_sensor_daily_stats_daily
--     ON SCHEDULE EVERY 1 DAY
--     STARTS (TIMESTAMP(UTC_DATE() + INTERVAL 1 DAY) + INTERVAL 15 MINUTE)
--     DO CALL rollup_sensor_daily_stats(NULL);

-- ---------------------------------------------------------------------------
-- Database user and privileges (MANUAL INSTALL ONLY -- commented out)
-- ---------------------------------------------------------------------------
-- setup.sh creates this user for you with a password you type; do not put a
-- real password in this file. For a manual install, uncomment, replace
-- CHANGE_ME, and run as admin. The runtime user needs only:
--   SELECT  (Grafana / reads / rollup source)
--   INSERT  (logger writes, rollup writes)
--   UPDATE  (rollup ON DUPLICATE KEY UPDATE)
--   DELETE  (retention pruning, RETENTION_DAYS)
-- CREATE / INDEX / ALTER are setup-time privileges only: this file is
-- imported as admin, so the runtime user never needs them. If an older
-- install granted them, revoke with:
--   REVOKE CREATE, INDEX, ALTER ON sensor_data.* FROM 'sensor_user'@'localhost';
--
-- CREATE USER IF NOT EXISTS 'sensor_user'@'localhost'
--     IDENTIFIED BY 'CHANGE_ME';
-- GRANT SELECT, INSERT, UPDATE, DELETE
--     ON sensor_data.* TO 'sensor_user'@'localhost';
-- FLUSH PRIVILEGES;

-- ---------------------------------------------------------------------------
-- Migration for pre-1.2.0 installs (run once, as admin, if needed)
-- ---------------------------------------------------------------------------
-- Older schemas declared the measurement columns NOT NULL, which forced the
-- logger to store fake 0.0 values for missing sensors. To align an existing
-- table with the authoritative schema above, uncomment and run:
--
-- ALTER TABLE sensor_readings
--     MODIFY temperature FLOAT NULL,
--     MODIFY pressure FLOAT NULL,
--     MODIFY humidity FLOAT NULL,
--     MODIFY light FLOAT NULL,
--     MODIFY oxidised FLOAT NULL,
--     MODIFY reduced FLOAT NULL,
--     MODIFY nh3 FLOAT NULL,
--     MODIFY pm1 FLOAT NULL,
--     MODIFY pm25 FLOAT NULL,
--     MODIFY pm10 FLOAT NULL,
--     MODIFY cpu_temp FLOAT NULL;
