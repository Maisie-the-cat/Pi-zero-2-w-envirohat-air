#!/usr/bin/env python3
"""Persistent on-disk spool for sensor readings (schema for logger.py).

Readings are written here (SQLite, synchronous=FULL) before they are
queued in memory, and removed only after the database insert succeeds.
A power cut therefore loses at most the reading being taken at that
instant, not the whole in-memory queue. Rows that the database rejects
as permanently invalid are moved to ``dead_letter`` status instead of
blocking every later batch forever; they stay in the file for manual
inspection/replay and are counted by the logger.

The file is small (bounded by MAX_QUEUED_READINGS in the logger) and
journal_mode=DELETE + synchronous=FULL trades a little SD-card wear for
durability; at one reading a minute that is negligible.
"""

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone


class ReadingSpool:
    """Thread-safe SQLite spool keyed by reading_uuid."""

    def __init__(self, path):
        self.path = path
        self._lock = threading.Lock()
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=DELETE")
        self._conn.execute("PRAGMA synchronous=FULL")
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
        self._conn.commit()
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass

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

    def add(self, reading):
        """Persist one reading (idempotent by reading_uuid)."""
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO spool "
                "(reading_uuid, payload, status, enqueued_at) "
                "VALUES (?, ?, 'pending', ?)",
                (
                    reading["reading_uuid"],
                    self._encode(reading),
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            self._conn.commit()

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
            rows = self._conn.execute(sql, params).fetchall()
        return [self._decode(row[0]) for row in rows]

    def remove(self, reading_uuids):
        """Drop readings after a successful database insert."""
        uuids = [u for u in reading_uuids if u]
        if not uuids:
            return
        with self._lock:
            self._conn.executemany(
                "DELETE FROM spool WHERE reading_uuid=?",
                [(u,) for u in uuids],
            )
            self._conn.commit()

    def dead_letter(self, reading_uuid, error):
        """Park a permanently rejected reading; it no longer blocks."""
        with self._lock:
            self._conn.execute(
                "UPDATE spool SET status='dead_letter', error=? "
                "WHERE reading_uuid=?",
                (str(error)[:500], reading_uuid),
            )
            self._conn.commit()

    def counts(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) FROM spool GROUP BY status"
            ).fetchall()
        return {status: count for status, count in rows}

    def close(self):
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
