# Changelog

Changes to the Pi-zero-2-w-envirohat-air repository (Enviro+ Air HAT sensor
logger for Raspberry Pi Zero 2 W).

## Unreleased — PR #29 re-review fixes (on 1.3.0)

- **Schema migration no longer silently succeeds with both tables
  missing** (fresh database, no CREATE privilege): startup fails
  clearly naming the missing table(s) and telling the operator to
  import `connectDB.sql` as admin. The `reading_uuid` index is verified
  to be unique on that column (a non-unique or wrong-column index is
  corrected), and missing columns are added with one multi-spec
  `ALTER` per table.
- **Watchdog proves progress.** `READY=1` is sent only after sensor
  init and the first usable reading. `WATCHDOG=1` pings require recent
  reading success plus a fresh loop heartbeat or a bounded,
  progressing maintenance/migration/DB activity, so long
  `READING_INTERVAL` waits (sync and async) and long
  maintenance/migration are not false-killed. A hung sensor group
  blocks pings until its thread returns, so a wedged bus is restarted
  instead of pinging forever on the surviving sensors; a sensor that
  fails cleanly sets health to 0 (partial sensor death is now visible
  in `sensor_logger_sensor_health`/`sensor_logger_health`) without
  blocking pings. Worker threads are daemon threads, so a wedged
  sensor/DB call cannot block process exit.
- **I2C serialised:** BME280/light/gas share the bus and are read
  sequentially in one thread; PMS5003 and CPU temperature still run in
  parallel with that group.
- **Shutdown deadline enforced inside DB work:** one shared flush
  deadline caps setup retries, pool/statement timeouts and poison-row
  splitting (which now uses savepoints with a single commit instead of
  committing every chunk).
- **Spool hardening:** dead-letter rows are capped
  (`SPOOL_DEAD_LETTER_MAX`, default 1000, oldest pruned); a transient
  spool read/open error is retried instead of disabling replay for the
  run; relative `SPOOL_PATH` is anchored beside `logger.py`; closing
  the spool cannot be resurrected by a late call. Adds commit
  `synchronous=FULL` in WAL mode; removal/dead-letter/prune commits
  use `synchronous=NORMAL` (self-healing on replay), roughly halving
  spool fsyncs. Queue metrics are O(1) and the duplicate check no
  longer rebuilds a set per reading; the daily-rollup backfill scan is
  range-based instead of scanning every reading.
- **`CALIBRATION_VERSION` over 64 characters fails startup** naming
  the variable, instead of being rejected/truncated per insert.
- **`backup.sh`:** exported environment variables take precedence over
  `.env`; the partial file is `mktemp`-created inside `BACKUP_DIR`
  (planted symlinks never followed) and published by hard link, so
  same-second reruns get a suffixed name instead of overwriting;
  pruning failure warns without failing the backup; passwords (and
  other option-file values) containing newlines are rejected and other
  special characters are escaped.

## Unreleased — 1.2.0

Review-fix release. Behaviour changes are called out because some of them
will surprise anyone relying on the old behaviour.

### Correctness

- **Per-reading UTC timestamps.** Each reading is stamped in UTC when it is
  taken and that timestamp is inserted as-is, including after batching or a
  database outage. Previously every row in a batch got the insert time (in
  local time), which corrupted history after any delay. Grafana must be told
  the column is UTC (see Readme).
- **Missing/failed sensors record `NULL`, not fake data.** NaN/inf values are
  rejected, out-of-range or missing values become `NULL`, and PMS5003 /
  CPU-temperature failures are `NULL` instead of `0.0`. Values are no longer
  clamped into range. Sensors are read in isolation, so one failure no longer
  discards the whole reading. Measurement columns are nullable in the schema
  to match (pre-1.2.0 installs: run the commented migration in
  `connectDB.sql`).
- **`DB_PORT` is honoured** in the connection configuration (it was
  previously ignored).
- **Invalid configuration raises `ValueError`.** Non-positive
  interval/batch/pool, out-of-range ports and misspelled booleans (e.g.
  `USE_ASYNC=ture`) now fail startup loudly instead of silently falling back
  to defaults.
- **CPU-temperature compensation for the BME280 (on by default).**
  Stored temperature is now
  `raw - (smoothed_cpu_temp - raw) / CPU_TEMP_COMPENSATION_FACTOR`
  (default factor 2.25 from Pimoroni's Enviro+ examples, CPU temperature
  smoothed over `CPU_TEMP_SMOOTHING_WINDOW` samples, default 5), and
  relative humidity is re-expressed at the corrected temperature
  (Magnus formula). Set the factor to `0` or blank to disable. If the
  CPU temperature is unavailable, that reading is stored raw. The raw
  temperature is exposed as `sensor_temperature_raw_celsius`. The old
  `TEMP_COMPENSATION_FACTOR` fixed offset still works but is
  deprecated. **Existing rows are uncompensated**, so expect a step
  change in temperature/humidity at upgrade; calibrate the factor
  against a reference thermometer (see Readme).
- **Health recovers.** `sensor_logger_health` returns to 1 after a
  successful reading/insert instead of staying 0 forever after one failure.
  New `sensor_last_success_timestamp_seconds` gauge; reading counters
  increment once per reading cycle.
- **Prometheus bind failure disables metrics** for that run and is logged.
  The logger no longer silently moves to a different port, so scrapes fail
  visibly instead of pointing at nothing.
- **Importing `logger` has no heavy side effects** — in particular it no
  longer opens the log file at import time.
- **Shutdown flushes reliably.** Signal handlers only set the stop flag (no
  database I/O in handler context); the main loop then flushes the pending
  batch, awaited in async mode, before closing connections.

### Reliability / failure policy

- **Bounded outage queue:** at most `MAX_QUEUED_READINGS` readings (default
  1000) are held in memory while the database is unreachable; beyond that the
  oldest are dropped and the drop is logged/counted. Previously the batch
  could grow without bound during an outage.
- Database retries use exponential backoff **with jitter**.
- A partial batch is flushed once its oldest reading is
  `BATCH_MAX_AGE_SECONDS` old (default 300 s), so a large `BATCH_SIZE`
  cannot delay data indefinitely.

### Schema

- `connectDB.sql` is the authoritative schema and `logger.py`'s
  create-table statement matches it (a test asserts this): `id` is
  `BIGINT UNSIGNED`, measurement columns are nullable, and `timestamp` is
  the **only** index on `sensor_readings` (the extra measurement indexes
  from earlier versions slowed inserts on the Pi and were not needed by the
  dashboards). Existing tables are not altered automatically.
- `sensor_daily_stats` daily rollup table plus the
  `rollup_sensor_daily_stats` procedure (one row per UTC day, safe to
  re-run; schedule via cron or the optional MariaDB event).
- Retention: `RETENTION_DAYS=0` (default) keeps raw readings forever;
  setting it prunes old raw rows, with the daily rollup preserving long-term
  history (downsampling).

### Defaults changed

- `READING_INTERVAL=60`, `USE_ASYNC=false`, `LOG_BACKUP_COUNT=3`,
  `CONNECTION_POOL_SIZE=2`, batch max age 300 s, `RETENTION_DAYS=0`.
  `.env.example` now documents every variable the logger reads, with these
  defaults; check your existing `.env` against it.

### Optimisations

- Monotonic scheduling so cycle time does not make the interval drift.
- Batch-insert detail moved to `DEBUG` logging.
- Optional `PMS_READING_INTERVAL_SECONDS` to sample the PMS5003 less often
  (fan/laser life; `NULL` particulates in between) and
  CPU-temperature compensation of the BME280 (see Correctness above;
  replaces the fixed-offset approach, which is kept as a deprecated
  option).
- Documentation for moving MariaDB/Grafana/Prometheus off the Pi, including
  why the loopback-only metrics endpoint must not simply be opened up.

### Tests and docs

- New `requirements-dev.txt`; runtime requirements split so
  `requirements.txt` is hardware-free and sensor libraries live in
  `requirements-hardware.txt`.
- Test suite reworked: hardware imports stubbed consistently in
  `tests/conftest.py`, no assumed-free ports, missing-library test forces
  imports absent regardless of host, metrics read via the public
  `collect()` API, and regression tests for per-reading timestamps, the
  bounded queue, shutdown flush (sync and async), NaN/inf rejection,
  partial sensor failure, `DB_PORT`, invalid config, bool typos, health
  recovery, and logger/SQL schema consistency. `tests/run_tests.sh` uses
  `python3 -m pytest`, checks all test dependencies, installs nothing, and
  needs no MySQL/hardware/network.
- Readme rewritten for accuracy: Pi Zero 2 W naming with original Zero W
  caveats, honest async description (sequential cycle, executor-wrapped
  blocking calls, default off), corrected PromQL success rate, schema table
  matching `connectDB.sql`, full configuration table, failure/shutdown
  policy, UTC/Grafana timezone guidance, retention/rollup, and security
  guidance (no firewall opening for the loopback metrics port — SSH tunnel
  instead; strong warning to change Grafana's default `admin`/`admin`
  password and restrict its exposure).
- This changelog: stale claims from earlier drafts (value clamping, extra
  database indexes as an optimisation, automatic alternative Prometheus
  port, and old test-count listings) removed or corrected above. Test
  results are only stated for runs actually performed.

### Verification

- Unit test suite run for this change in a clean virtual environment
  (`pip install -r requirements-dev.txt`, then
  `PYTHON=<venv>/bin/python ./tests/run_tests.sh -q`): **73 passed**,
  exit code 0. Live sensor / MariaDB / systemd behaviour still needs a
  smoke test on a Pi.

## [1.1.1] - 2026-10-05

### Security hardening

- Removed runtime package installation from `logger.py`; missing sensor
  dependencies fail safely instead of invoking pip.
- Bound Prometheus metrics to loopback (`127.0.0.1`) instead of all network
  interfaces.
- Reworked database setup to avoid unsafe SQL interpolation, protect
  temporary credential files, and use least-privilege grants.
- Pinned all declared Python dependencies and GitHub Actions to immutable
  references; added scheduled Bandit, pip-audit and Gitleaks checks and
  weekly Dependabot updates.
- Replaced the deprecated Grafana `apt-key` pipeline with a dedicated APT
  keyring and `signed-by` repository configuration.

## Earlier work (pre-1.1.1)

- Initial logger with batching, connection pooling, retry logic, Prometheus
  metrics, health gauge and custom exceptions; `setup.sh`,
  `sensor-logger.service` and the first unit tests were added in this period.
- Some behaviours introduced then (clamping out-of-range values, extra
  measurement indexes, silently choosing an alternative Prometheus port,
  insert-time local timestamps) were found to be wrong on review and are
  superseded by 1.2.0 above.
