-- MySQL/MariaDB schema for the Enviro+ Air HAT Sensor Logger (version 1.3.0, schema v2)
--
-- This file is the authoritative schema. logger.py must match it, not the
-- other way round.
--
-- TIMEZONE: all timestamps are stored in UTC. `timestamp` is a DATETIME
-- (which carries no timezone), so the convention is by agreement: the
-- logger writes explicit UTC timestamps, and readers (Grafana) must be
-- configured to interpret the column as UTC and convert for display.
--
-- HOW TO IMPORT (manual install / upgrade):
--   mysql -u root -p < connectDB.sql
-- Import as a database administrator. Re-running it on an existing v1
-- install migrates it: the ALTER statements below add the v2 columns and
-- index if missing (guarded so re-runs are harmless on MariaDB; on MySQL 8
-- the information_schema checks in logger.py perform the same migration
-- when the runtime user has ALTER, otherwise import this file as admin).
-- The runtime user deliberately has only SELECT, INSERT, UPDATE, DELETE
-- (see the commented grants at the bottom); if migration is needed but
-- not permitted the logger now fails clearly instead of inserting into a
-- drifted schema forever.
--
-- IDEMPOTENCY: reading_uuid is generated once per reading, persisted in
-- the logger's on-disk spool, and unique-indexed here. A retry after an
-- ambiguous commit is a no-op duplicate, not a second row.
-- PROVENANCE: temperature_raw/humidity_raw plus compensation_factor and
-- calibration_version are stored per row so history can be reprocessed
-- after the BME280 compensation factor is calibrated.

CREATE DATABASE IF NOT EXISTS sensor_data
    CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE sensor_data;

CREATE TABLE IF NOT EXISTS sensor_readings (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    reading_uuid CHAR(36) NULL,
    timestamp DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    temperature FLOAT NULL,
    temperature_raw FLOAT NULL,
    pressure FLOAT NULL,
    humidity FLOAT NULL,
    humidity_raw FLOAT NULL,
    light FLOAT NULL,
    oxidised FLOAT NULL,
    reduced FLOAT NULL,
    nh3 FLOAT NULL,
    pm1 FLOAT NULL,
    pm25 FLOAT NULL,
    pm10 FLOAT NULL,
    cpu_temp FLOAT NULL,
    compensation_factor FLOAT NULL,
    calibration_version VARCHAR(64) NULL,
    PRIMARY KEY (id),
    UNIQUE INDEX uq_sensor_readings_reading_uuid (reading_uuid),
    INDEX idx_sensor_readings_timestamp (timestamp)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sensor_daily_stats (
    date DATE NOT NULL,
    avg_temperature FLOAT NULL,
    min_temperature FLOAT NULL,
    max_temperature FLOAT NULL,
    avg_temperature_raw FLOAT NULL,
    min_temperature_raw FLOAT NULL,
    max_temperature_raw FLOAT NULL,
    avg_pressure FLOAT NULL,
    min_pressure FLOAT NULL,
    max_pressure FLOAT NULL,
    avg_humidity FLOAT NULL,
    min_humidity FLOAT NULL,
    max_humidity FLOAT NULL,
    avg_light FLOAT NULL,
    min_light FLOAT NULL,
    max_light FLOAT NULL,
    avg_oxidised FLOAT NULL,
    min_oxidised FLOAT NULL,
    max_oxidised FLOAT NULL,
    avg_reduced FLOAT NULL,
    min_reduced FLOAT NULL,
    max_reduced FLOAT NULL,
    avg_nh3 FLOAT NULL,
    min_nh3 FLOAT NULL,
    max_nh3 FLOAT NULL,
    avg_pm1 FLOAT NULL,
    min_pm1 FLOAT NULL,
    max_pm1 FLOAT NULL,
    avg_pm25 FLOAT NULL,
    min_pm25 FLOAT NULL,
    max_pm25 FLOAT NULL,
    avg_pm10 FLOAT NULL,
    min_pm10 FLOAT NULL,
    max_pm10 FLOAT NULL,
    avg_cpu_temp FLOAT NULL,
    min_cpu_temp FLOAT NULL,
    max_cpu_temp FLOAT NULL,
    count_temperature INT UNSIGNED NOT NULL DEFAULT 0,
    count_temperature_raw INT UNSIGNED NOT NULL DEFAULT 0,
    count_pressure INT UNSIGNED NOT NULL DEFAULT 0,
    count_humidity INT UNSIGNED NOT NULL DEFAULT 0,
    count_light INT UNSIGNED NOT NULL DEFAULT 0,
    count_oxidised INT UNSIGNED NOT NULL DEFAULT 0,
    count_reduced INT UNSIGNED NOT NULL DEFAULT 0,
    count_nh3 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm1 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm25 INT UNSIGNED NOT NULL DEFAULT 0,
    count_pm10 INT UNSIGNED NOT NULL DEFAULT 0,
    count_cpu_temp INT UNSIGNED NOT NULL DEFAULT 0,
    reading_count INT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (date)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sensor_schema_version (
    id TINYINT UNSIGNED NOT NULL,
    version INT UNSIGNED NOT NULL,
    PRIMARY KEY (id)
) ENGINE=InnoDB;

INSERT INTO sensor_schema_version (id, version) VALUES (1, 2)
ON DUPLICATE KEY UPDATE version = GREATEST(version, 2);

-- ---------------------------------------------------------------------------
-- Migration for existing v1 installs (MariaDB syntax; harmless if the
-- columns/index already exist). MySQL 8 does not support ADD COLUMN IF NOT
-- EXISTS: on MySQL 8, either let logger.py migrate (needs ALTER for one
-- run) or add the missing columns from the CREATE TABLE above by hand.
-- ---------------------------------------------------------------------------
ALTER TABLE sensor_readings
    ADD COLUMN IF NOT EXISTS reading_uuid CHAR(36) NULL,
    ADD COLUMN IF NOT EXISTS temperature_raw FLOAT NULL,
    ADD COLUMN IF NOT EXISTS humidity_raw FLOAT NULL,
    ADD COLUMN IF NOT EXISTS compensation_factor FLOAT NULL,
    ADD COLUMN IF NOT EXISTS calibration_version VARCHAR(64) NULL,
    MODIFY temperature FLOAT NULL,
    MODIFY pressure FLOAT NULL,
    MODIFY humidity FLOAT NULL,
    MODIFY light FLOAT NULL,
    MODIFY oxidised FLOAT NULL,
    MODIFY reduced FLOAT NULL,
    MODIFY nh3 FLOAT NULL,
    MODIFY pm1 FLOAT NULL,
    MODIFY pm25 FLOAT NULL,
    MODIFY pm10 FLOAT NULL,
    MODIFY cpu_temp FLOAT NULL;
ALTER TABLE sensor_readings
    ADD UNIQUE INDEX IF NOT EXISTS uq_sensor_readings_reading_uuid (reading_uuid);

ALTER TABLE sensor_daily_stats
    ADD COLUMN IF NOT EXISTS avg_temperature FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_temperature FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_temperature FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_temperature INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_temperature_raw FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_temperature_raw FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_temperature_raw FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_temperature_raw INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_pressure FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_pressure FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_pressure FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_pressure INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_humidity FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_humidity FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_humidity FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_humidity INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_light FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_light FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_light FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_light INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_oxidised FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_oxidised FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_oxidised FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_oxidised INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_reduced FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_reduced FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_reduced FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_reduced INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_nh3 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_nh3 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_nh3 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_nh3 INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_pm1 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_pm1 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_pm1 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_pm1 INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_pm25 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_pm25 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_pm25 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_pm25 INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_pm10 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_pm10 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_pm10 FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_pm10 INT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS avg_cpu_temp FLOAT NULL,
    ADD COLUMN IF NOT EXISTS min_cpu_temp FLOAT NULL,
    ADD COLUMN IF NOT EXISTS max_cpu_temp FLOAT NULL,
    ADD COLUMN IF NOT EXISTS count_cpu_temp INT UNSIGNED NOT NULL DEFAULT 0;

-- ---------------------------------------------------------------------------
-- Daily rollup: one row per UTC day, every measurement, per-field counts.
-- REPLACE recomputes the day (no foreign keys reference it) and avoids
-- MySQL's deprecated VALUES() upsert syntax. The logger backfills every
-- missing completed day before retention pruning, so a Pi that was off
-- for a weekend does not lose un-summarised raw rows.
--   CALL rollup_sensor_daily_stats(NULL);          -- yesterday (UTC)
--   CALL rollup_sensor_daily_stats('2026-12-11');  -- a specific UTC date
-- ---------------------------------------------------------------------------
DROP PROCEDURE IF EXISTS rollup_sensor_daily_stats;
DELIMITER $$
CREATE PROCEDURE rollup_sensor_daily_stats(IN p_date DATE)
BEGIN
    DECLARE v_date DATE;
    SET v_date = COALESCE(p_date, DATE_SUB(UTC_DATE(), INTERVAL 1 DAY));
    REPLACE INTO sensor_daily_stats (
        date,
        avg_temperature,
        min_temperature,
        max_temperature,
        avg_temperature_raw,
        min_temperature_raw,
        max_temperature_raw,
        avg_pressure,
        min_pressure,
        max_pressure,
        avg_humidity,
        min_humidity,
        max_humidity,
        avg_light,
        min_light,
        max_light,
        avg_oxidised,
        min_oxidised,
        max_oxidised,
        avg_reduced,
        min_reduced,
        max_reduced,
        avg_nh3,
        min_nh3,
        max_nh3,
        avg_pm1,
        min_pm1,
        max_pm1,
        avg_pm25,
        min_pm25,
        max_pm25,
        avg_pm10,
        min_pm10,
        max_pm10,
        avg_cpu_temp,
        min_cpu_temp,
        max_cpu_temp,
        count_temperature,
        count_temperature_raw,
        count_pressure,
        count_humidity,
        count_light,
        count_oxidised,
        count_reduced,
        count_nh3,
        count_pm1,
        count_pm25,
        count_pm10,
        count_cpu_temp,
        reading_count
    )
    SELECT
        v_date,
        AVG(temperature),
        MIN(temperature),
        MAX(temperature),
        AVG(temperature_raw),
        MIN(temperature_raw),
        MAX(temperature_raw),
        AVG(pressure),
        MIN(pressure),
        MAX(pressure),
        AVG(humidity),
        MIN(humidity),
        MAX(humidity),
        AVG(light),
        MIN(light),
        MAX(light),
        AVG(oxidised),
        MIN(oxidised),
        MAX(oxidised),
        AVG(reduced),
        MIN(reduced),
        MAX(reduced),
        AVG(nh3),
        MIN(nh3),
        MAX(nh3),
        AVG(pm1),
        MIN(pm1),
        MAX(pm1),
        AVG(pm25),
        MIN(pm25),
        MAX(pm25),
        AVG(pm10),
        MIN(pm10),
        MAX(pm10),
        AVG(cpu_temp),
        MIN(cpu_temp),
        MAX(cpu_temp),
        COUNT(temperature),
        COUNT(temperature_raw),
        COUNT(pressure),
        COUNT(humidity),
        COUNT(light),
        COUNT(oxidised),
        COUNT(reduced),
        COUNT(nh3),
        COUNT(pm1),
        COUNT(pm25),
        COUNT(pm10),
        COUNT(cpu_temp),
        COUNT(*)
    FROM sensor_readings
    WHERE timestamp >= v_date
      AND timestamp < DATE_ADD(v_date, INTERVAL 1 DAY)
    HAVING COUNT(*) > 0;
END$$
DELIMITER ;

-- Retention: RETENTION_DAYS=0 (default) keeps raw readings forever.
-- When set, the logger backfills the rollup first and only then deletes
-- raw rows older than the cutoff, in bounded batches.

-- ---------------------------------------------------------------------------
-- Database user and privileges (MANUAL INSTALL ONLY -- commented out)
-- setup.sh creates this user; do not put a real password in this file.
-- Runtime privileges: SELECT, INSERT, UPDATE, DELETE only. Add EXECUTE
-- only if you CALL the rollup procedure as the runtime user.
--
-- CREATE USER IF NOT EXISTS 'sensor_user'@'localhost'
--     IDENTIFIED BY 'CHANGE_ME';
-- GRANT SELECT, INSERT, UPDATE, DELETE
--     ON sensor_data.* TO 'sensor_user'@'localhost';
-- FLUSH PRIVILEGES;
