#!/usr/bin/env python3
"""Persistent on-disk spool for sensor readings (schema for logger.py).

Readings are written here before they are queued in memory, and removed
only after the database insert succeeds. ``add()`` commits with
``synchronous=FULL`` in WAL mode, so a power cut loses at most the
reading being taken at that instant, not the whole in-memory queue.

Removals, dead-lettering and pruning commit with ``synchronous=NORMAL``
(WAL mode: no corruption risk, only possible loss of that bookkeeping
transaction on power cut). That is safe because every such loss is
self-healing on replay: a removal that did not stick replays a reading
whose ``reading_uuid`` insert is idempotent, a dead-letter that did not
stick is rejected and dead-lettered again, and a prune that did not
stick is pruned again. Skipping the fsync on those commits roughly
halves spool fsyncs (one per reading instead of two) and the associated
microSD wear, without weakening the durability claim for the readings
themselves.

Rows that the database rejects as permanently invalid are moved to
``dead_letter`` status instead of blocking every later batch forever;
they stay in the file for manual inspection/replay, bounded by
``max_dead_letter`` (oldest pruned first) so a stream of poison rows
cannot grow the file without bound.
"""

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone

DEFAULT_MAX_DEAD_LETTER = 1000


class ReadingSpool:
    """Thread-safe SQLite spool keyed by reading_uuid."""

    def __init__(self, path, max_dead_letter=DEFAULT_MAX_DEAD_LETTER):
        if int(max_dead_letter) < 1:
            raise ValueError("max_dead_letter must be at least 1")
        self.path = path
        self.max_dead_letter = int(max_dead_letter)
        self._lock = threading.Lock()
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False)
        # WAL + FULL for adds (durable), NORMAL for bookkeeping commits
        # (see module docstring). Small autocheckpoint keeps the WAL
        # from growing to the 4 MiB default on an SD card.
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA wal_autocheckpoint=100")
        self._conn.execute("PRAGMA journal_size_limit=1048576")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS spool (
                reading_uuid TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                error TEXT,
                enqueued_at TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_spool_status_enqueued "
            "ON spool (status, enqueued_at, reading_uuid)"
        )
        self._conn.commit()
        # Maintained in memory so the logger's per-reading metrics
        # update is O(1) instead of a GROUP BY scan of the spool.
        row = self._conn.execute(
            "SELECT COUNT(*) FROM spool WHERE status='pending'"
        ).fetchone()
        self._pending_count = int(row[0]) if row else 0
        with self._lock:
            self._set_synchronous_locked(durable=False)
            self._prune_dead_letter_locked()
            self._conn.commit()
        for suffix in ("", "-wal", "-shm"):
            try:
                os.chmod(path + suffix, 0o600)
            except OSError:
                pass

    # -- internals ------------------------------------------------------
    def _require_open_locked(self):
        if self._conn is None:
            raise sqlite3.ProgrammingError("reading spool is closed")

    def _set_synchronous_locked(self, durable):
        # Must run before the DML: SQLite refuses to change the safety
        # level inside a transaction.
        self._conn.execute(
            "PRAGMA synchronous=FULL" if durable
            else "PRAGMA synchronous=NORMAL"
        )

    def _prune_dead_letter_locked(self):
        """Keep only the newest ``max_dead_letter`` dead-letter rows."""
        self._conn.execute(
            "DELETE FROM spool WHERE status='dead_letter' "
            "AND reading_uuid IN ("
            "  SELECT reading_uuid FROM spool "
            "  WHERE status='dead_letter' "
            "  ORDER BY enqueued_at DESC, reading_uuid DESC "
            "  LIMIT -1 OFFSET ?"
            ")",
            (self.max_dead_letter,),
        )

    @staticmethod
    def _encode(reading):
        payload = dict(reading)
        timestamp = payload.get("timestamp")
        if isinstance(timestamp, datetime):
            payload["timestamp"] = timestamp.astimezone(
                timezone.utc
            ).isoformat()
        return json.dumps(payload, sort_keys=True)

    @staticmethod
    def _decode(payload):
        reading = json.loads(payload)
        timestamp = reading.get("timestamp")
        if isinstance(timestamp, str):
            try:
                reading["timestamp"] = datetime.fromisoformat(timestamp)
            except ValueError:
                reading["timestamp"] = None
        return reading

    # -- API ------------------------------------------------------------
    def add(self, reading):
        """Persist one reading (idempotent by reading_uuid), durably."""
        with self._lock:
            self._require_open_locked()
            self._set_synchronous_locked(durable=True)
            cursor = self._conn.execute(
                "INSERT OR IGNORE INTO spool "
                "(reading_uuid, payload, status, enqueued_at) "
                "VALUES (?, ?, 'pending', ?)",
                (
                    reading["reading_uuid"],
                    self._encode(reading),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            inserted = cursor.rowcount
            try:
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise
            if inserted:
                self._pending_count += 1

    def pending(self, limit=None):
        """Pending readings in enqueue order."""
        sql = (
            "SELECT payload FROM spool WHERE status='pending' "
            "ORDER BY enqueued_at, reading_uuid"
        )
        params = ()
        if limit is not None:
            sql += " LIMIT ?"
            params = (int(limit),)
        with self._lock:
            self._require_open_locked()
            rows = self._conn.execute(sql, params).fetchall()
        return [self._decode(row[0]) for row in rows]

    def pending_count(self):
        """O(1) pending count, maintained on every mutation."""
        with self._lock:
            return self._pending_count

    def prune_pending_keep_newest(self, keep):
        """Drop oldest pending rows beyond ``keep``; return drop count.

        One statement/commit instead of loading every spooled reading
        into memory and deleting the overflow row by row. Bookkeeping
        commit (NORMAL): if it is lost to a power cut the excess simply
        replays and is pruned again.
        """
        keep = max(int(keep), 0)
        with self._lock:
            self._require_open_locked()
            excess = self._pending_count - keep
            if excess <= 0:
                return 0
            self._set_synchronous_locked(durable=False)
            cursor = self._conn.execute(
                "DELETE FROM spool WHERE status='pending' "
                "AND reading_uuid IN ("
                "  SELECT reading_uuid FROM spool "
                "  WHERE status='pending' "
                "  ORDER BY enqueued_at, reading_uuid LIMIT ?"
                ")",
                (excess,),
            )
            dropped = cursor.rowcount if cursor.rowcount > 0 else 0
            try:
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise
            self._pending_count -= dropped
            return dropped

    def remove(self, reading_uuids):
        """Drop pending readings after a successful database insert."""
        uuids = [u for u in reading_uuids if u]
        if not uuids:
            return
        with self._lock:
            self._require_open_locked()
            self._set_synchronous_locked(durable=False)
            cursor = self._conn.executemany(
                "DELETE FROM spool WHERE reading_uuid=? "
                "AND status='pending'",
                [(u,) for u in uuids],
            )
            removed = cursor.rowcount if cursor.rowcount > 0 else 0
            try:
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise
            self._pending_count -= removed

    def dead_letter(self, reading_uuid, error):
        """Park a permanently rejected reading; it no longer blocks."""
        self.dead_letter_many([reading_uuid], error)

    def dead_letter_many(self, reading_uuids, error):
        """Dead-letter several readings in one commit, then prune."""
        uuids = [u for u in reading_uuids if u]
        if not uuids:
            return
        with self._lock:
            self._require_open_locked()
            self._set_synchronous_locked(durable=False)
            cursor = self._conn.executemany(
                "UPDATE spool SET status='dead_letter', error=? "
                "WHERE reading_uuid=? AND status='pending'",
                [(str(error)[:500], u) for u in uuids],
            )
            moved = cursor.rowcount if cursor.rowcount > 0 else 0
            self._prune_dead_letter_locked()
            try:
                self._conn.commit()
            except sqlite3.Error:
                self._conn.rollback()
                raise
            self._pending_count -= moved

    def counts(self):
        """Status counts (diagnostics/tests; not the hot path)."""
        with self._lock:
            self._require_open_locked()
            rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM spool GROUP BY status"
            ).fetchall()
        return {status: count for status, count in rows}

    def close(self):
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.execute(
                        "PRAGMA wal_checkpoint(TRUNCATE)"
                    )
                except sqlite3.Error:
                    pass
                self._conn.close()
                self._conn = None
