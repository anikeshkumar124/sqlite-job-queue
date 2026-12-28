"""A durable local job queue with transactional claims, leases and retries."""
from __future__ import annotations
import argparse
import json
import math
import sqlite3
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, key TEXT UNIQUE, payload TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued','leased','done','dead')),
    attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
    available REAL NOT NULL, lease_until REAL, token TEXT,
    result TEXT, last_error TEXT
);
CREATE INDEX IF NOT EXISTS ready_jobs ON jobs(status, available, id);
"""


class Queue:
    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout=10000")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)

    def close(self):
        self.db.close()

    def put(self, payload, key=None, max_attempts=3, now=None):
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        now = time.time() if now is None else now
        ident = uuid.uuid4().hex
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        self.db.execute(
            "INSERT INTO jobs(id,key,payload,status,max_attempts,available) "
            "VALUES(?,?,?,'queued',?,?) ON CONFLICT(key) DO NOTHING",
            (ident, key, encoded, max_attempts, now))
        if key is not None:
            existing = self.db.execute(
                "SELECT id,payload,max_attempts FROM jobs WHERE key=?", (key,)).fetchone()
            if (existing["payload"], existing["max_attempts"]) != (encoded, max_attempts):
                raise ValueError("idempotency key already used for different job")
            return existing["id"]
        return ident

    def claim(self, lease_seconds=30, now=None):
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease must be positive")
        now = time.time() if now is None else now
        token = uuid.uuid4().hex
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.db.execute("""
                UPDATE jobs SET status=CASE WHEN attempts>=max_attempts
                    THEN 'dead' ELSE 'queued' END, lease_until=NULL, token=NULL,
                    available=?, last_error='lease expired'
                WHERE status='leased' AND lease_until<=?
            """, (now, now))
            row = self.db.execute("""
                SELECT * FROM jobs WHERE status='queued' AND available<=?
                ORDER BY available,id LIMIT 1
            """, (now,)).fetchone()
            if row is not None:
                self.db.execute("""
                    UPDATE jobs SET status='leased', attempts=attempts+1,
                                    lease_until=?, token=? WHERE id=?
                """, (now + lease_seconds, token, row["id"]))
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        if row is None:
            return None
        return {"id": row["id"], "payload": json.loads(row["payload"]),
                "attempt": row["attempts"] + 1, "token": token,
                "lease_until": now + lease_seconds}

    def finish(self, ident, token, result=None, now=None):
        now = time.time() if now is None else now
        cursor = self.db.execute("""
            UPDATE jobs SET status='done', result=?, token=NULL, lease_until=NULL
            WHERE id=? AND status='leased' AND token=? AND lease_until>?
        """, (json.dumps(result, allow_nan=False), ident, token, now))
        return cursor.rowcount == 1

    def fail(self, ident, token, error, now=None):
        now = time.time() if now is None else now
        # Exponential delays, capped at five minutes.
        cursor = self.db.execute("""
            UPDATE jobs SET status=CASE WHEN attempts>=max_attempts
                THEN 'dead' ELSE 'queued' END,
                available=?+MIN(300, 2 << MIN(attempts-1, 8)),
                token=NULL, lease_until=NULL, last_error=?
            WHERE id=? AND status='leased' AND token=? AND lease_until>?
        """, (now, str(error)[:1000], ident, token, now))
        return cursor.rowcount == 1

    def stats(self):
        result = dict.fromkeys(("queued", "leased", "done", "dead"), 0)
        for row in self.db.execute("SELECT status,COUNT(*) AS n FROM jobs GROUP BY status"):
            result[row["status"]] = row["n"]
        return result

    def inspect(self, ident):
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (ident,)).fetchone()
        if row is None:
            return None
        record = dict(row)
        record.pop("token")
        record["payload"] = json.loads(record["payload"])
        if record["result"] is not None:
            record["result"] = json.loads(record["result"])
        return record


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "test.db"
        self.q = Queue(self.path)

    def tearDown(self):
        self.q.close()
        self.tmp.cleanup()

    def test_idempotency(self):
        a = self.q.put({"x": 1}, "unique", now=0)
        self.assertEqual(a, self.q.put({"x": 1}, "unique", now=0))
        with self.assertRaises(ValueError):
            self.q.put({"x": 2}, "unique", now=0)

    def test_worker_claim_exclusive(self):
        ident = self.q.put("demo", now=0)
        other = Queue(self.path)
        try:
            a = self.q.claim(now=1)
            self.assertEqual(a["id"], ident)
            self.assertIsNone(other.claim(now=1))
        finally:
            other.close()

    def test_success(self):
        ident = self.q.put([1, 2], now=0)
        claim = self.q.claim(now=1)
        self.assertTrue(self.q.finish(ident, claim["token"], 3, now=2))
        self.assertFalse(self.q.finish(ident, claim["token"], 4, now=3))
        self.assertEqual(self.q.inspect(ident)["result"], 3)

    def test_lease_recovery(self):
        ident = self.q.put("demo", now=0)
        a = self.q.claim(lease_seconds=5, now=1)
        b = self.q.claim(lease_seconds=5, now=6)
        self.assertEqual(b["attempt"], 2)
        self.assertFalse(self.q.finish(ident, a["token"], now=7))
        self.assertTrue(self.q.finish(ident, b["token"], now=7))

    def test_retry_delay_and_dead(self):
        ident = self.q.put("demo", max_attempts=2, now=0)
        a = self.q.claim(now=1)
        self.assertTrue(self.q.fail(ident, a["token"], "temporary", now=2))
        self.assertIsNone(self.q.claim(now=3))
        b = self.q.claim(now=4)
        self.assertTrue(self.q.fail(ident, b["token"], "permanent", now=5))
        self.assertEqual(self.q.stats()["dead"], 1)

    def test_expired_last_attempt(self):
        self.q.put("demo", max_attempts=1, now=0)
        self.q.claim(lease_seconds=1, now=1)
        self.assertIsNone(self.q.claim(now=2))
        self.assertEqual(self.q.stats()["dead"], 1)

    def test_invalid_lease(self):
        for length in (0, -1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                self.q.claim(length)

    def test_persistence(self):
        self.q.put("demo", now=0)
        other = Queue(self.path)
        try:
            self.assertEqual(other.stats()["queued"], 1)
        finally:
            other.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="jobs.db")
    p.add_argument("--self-test", action="store_true")
    sub = p.add_subparsers(dest="action")
    put = sub.add_parser("put")
    put.add_argument("payload", help="JSON value")
    put.add_argument("--key")
    put.add_argument("--max-attempts", type=int, default=3)
    claim = sub.add_parser("claim")
    claim.add_argument("--lease", type=float, default=30)
    finish = sub.add_parser("finish")
    finish.add_argument("id")
    finish.add_argument("token")
    finish.add_argument("--result", default="null")
    fail = sub.add_parser("fail")
    fail.add_argument("id")
    fail.add_argument("token")
    fail.add_argument("error")
    inspect = sub.add_parser("inspect")
    inspect.add_argument("id")
    sub.add_parser("stats")
    args = p.parse_args()
    if args.self_test:
        return 0 if unittest.TextTestRunner(verbosity=2).run(
            unittest.defaultTestLoader.loadTestsFromTestCase(Tests)).wasSuccessful() else 1
    if not args.action:
        p.error("choose a subcommand or --self-test")
    q = None
    try:
        q = Queue(args.db)
        if args.action == "put":
            result = {"id": q.put(json.loads(args.payload), args.key, args.max_attempts)}
        elif args.action == "claim":
            result = q.claim(args.lease)
        elif args.action == "finish":
            result = {"accepted": q.finish(args.id, args.token, json.loads(args.result))}
        elif args.action == "fail":
            result = {"accepted": q.fail(args.id, args.token, args.error)}
        elif args.action == "inspect":
            result = q.inspect(args.id)
        else:
            result = q.stats()
        print(json.dumps(result, indent=2, allow_nan=False))
        return 0
    except (ValueError, OSError, sqlite3.Error) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 2
    finally:
        if q is not None:
            q.close()


if __name__ == "__main__":
    raise SystemExit(main())
