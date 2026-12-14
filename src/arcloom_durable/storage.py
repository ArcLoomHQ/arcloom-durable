"""SQLite records scoped to one tenant, ingress source and named workflow."""

from __future__ import annotations

import json
import math
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable
from uuid import uuid4

from arcloom.trace import TraceEvent

from .codec import Codec
from .types import Event, LeaseLost, VersionMismatch, Workflow, encode, identity, require_text


SCHEMA = """
CREATE TABLE IF NOT EXISTS controls (
    job TEXT PRIMARY KEY, command TEXT NOT NULL, priority INTEGER NOT NULL, requested REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS approvals (
    scope TEXT NOT NULL, request TEXT NOT NULL, actor TEXT NOT NULL, digest TEXT NOT NULL,
    deadline REAL NOT NULL, status TEXT NOT NULL, note TEXT NOT NULL, PRIMARY KEY(scope,request)
);
CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY, scope TEXT NOT NULL, job TEXT NOT NULL,
    tenant TEXT NOT NULL, source TEXT NOT NULL, event_id TEXT NOT NULL,
    version TEXT NOT NULL, kind TEXT NOT NULL, starts INTEGER NOT NULL, occurred REAL NOT NULL, body TEXT NOT NULL,
    status TEXT NOT NULL, due REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    token TEXT, expires REAL, error TEXT, UNIQUE (tenant, source, event_id)
);
CREATE INDEX IF NOT EXISTS ready ON inbox(scope, status, due);
CREATE INDEX IF NOT EXISTS by_job ON inbox(job, status);
CREATE TABLE IF NOT EXISTS jobs (
    job TEXT PRIMARY KEY, version TEXT NOT NULL, status TEXT NOT NULL,
    current INTEGER, wait_kind TEXT, watermark REAL, checkpoint TEXT,
    position INTEGER NOT NULL DEFAULT 0, usage TEXT, result TEXT
);
CREATE TABLE IF NOT EXISTS traces (
    id INTEGER PRIMARY KEY, scope TEXT NOT NULL, event_row INTEGER NOT NULL,
    run_id TEXT NOT NULL, sequence INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(run_id, sequence)
);
CREATE INDEX IF NOT EXISTS trace_stream ON traces(scope,id);
CREATE TABLE IF NOT EXISTS effects (
    operation TEXT PRIMARY KEY, event_row INTEGER NOT NULL, signature TEXT NOT NULL, result TEXT
);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY, scope TEXT NOT NULL, job TEXT UNIQUE NOT NULL,
    body TEXT NOT NULL, status TEXT NOT NULL, due REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
    token TEXT, expires REAL, error TEXT
);
"""


@dataclass(frozen=True)
class Lease:
    table: str
    row: int
    job: str
    token: str
    body: str
    attempt: int


class Store:
    def __init__(
        self, path: Path, tenant: str, source: str, workflow: Workflow, *,
        clock: Callable[[], float] = time.time, lease_seconds: float = 60, max_attempts: int = 5,
    ):
        require_text(tenant, source)
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if type(max_attempts) is not int or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer")
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.tenant, self.source, self.workflow = tenant, source, workflow
        self.scope = identity(tenant, source, workflow.profile.name)
        self.clock, self.lease_seconds, self.max_attempts = clock, lease_seconds, max_attempts
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def backup(self, target):
        """Take an online SQLite snapshot. Caller protects all data in the database."""
        destination = Path(target)
        destination.touch(exist_ok=False)
        with closing(self.connect()) as source, closing(sqlite3.connect(destination)) as copy:
            source.backup(copy)
            if copy.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                raise RuntimeError("Snapshot did not pass integrity check")
        return destination

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def write(self, lease=None):
        with closing(self.connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            if lease:
                deadline = self.renew(db, lease)
            yield db
            # BEGIN IMMEDIATE excludes a second writer. A completion may already
            # have cleared the token, so check the original renewal deadline.
            if lease and self.clock() >= deadline:
                raise LeaseLost("Lease expired before commit")
            db.commit()

    def renew(self, db, lease):
        now = self.clock()
        if lease.table not in ("inbox", "outbox"):
            raise ValueError("Unknown queue")
        changed = db.execute(
            f"UPDATE {lease.table} SET expires=? WHERE id=? AND scope=? AND token=? AND expires>?",
            (now + self.lease_seconds, lease.row, self.scope, lease.token, now),
        )
        if not changed.rowcount:
            raise LeaseLost("Expired or replaced lease")
        return now + self.lease_seconds

    def command(self, correlation_id, action):
        """Persist one scoped control request. Terminal cancellation cannot be reversed."""
        if action not in ("pause", "resume", "cancel"):
            raise ValueError("Unsupported control")
        job = identity(self.scope, correlation_id)
        with self.write() as db:
            target = db.execute("SELECT * FROM jobs WHERE job=?", (job,)).fetchone()
            if not db.execute("SELECT 1 FROM inbox WHERE job=? AND version=?",
                              (job, self.workflow.version)).fetchone():
                raise KeyError(correlation_id)
            if target and target["version"] != self.workflow.version:
                raise VersionMismatch("Control version mismatch")
            prior = db.execute("SELECT command FROM controls WHERE job=?", (job,)).fetchone()
            if (target and target["status"] == "finished") or (prior and prior[0] == "cancel"):
                return False
            value = "" if action == "resume" else action
            if (prior[0] if prior else "") == value:
                return False
            db.execute("""INSERT INTO controls VALUES(?,?,0,?) ON CONFLICT(job)
                          DO UPDATE SET command=excluded.command,requested=excluded.requested""",
                       (job, value, self.clock()))
            if action == "resume":
                db.execute("UPDATE inbox SET status='pending',due=? WHERE job=? AND status='paused'",
                           (self.clock(), job))
            if action == "cancel":
                active = db.execute("SELECT 1 FROM inbox WHERE job=? AND status='running' AND expires>?",
                                    (job, self.clock())).fetchone()
                if not active:
                    db.execute("""UPDATE inbox SET status='ignored', token=NULL WHERE job=?
                                  AND status IN ('paused','pending','running','dead')""", (job,))
                    db.execute("""INSERT INTO jobs(job,version,status,result,watermark)
                                  VALUES(?,?,'finished',?,0) ON CONFLICT(job) DO UPDATE SET
                                  status='finished',current=NULL,wait_kind=NULL,result=excluded.result""",
                               (job, self.workflow.version, encode({"status":"cancelled"})))
            return True

    def requested(self, job, lease=None):
        with closing(self.connect()) as db:
            if lease and not db.execute(
                "SELECT 1 FROM inbox WHERE id=? AND job=? AND scope=? AND token=? AND expires>?",
                (lease.row, job, self.scope, lease.token, self.clock()),
            ).fetchone():
                raise LeaseLost("Control check lost the job lease")
            row = db.execute("SELECT command FROM controls WHERE job=?", (job,)).fetchone()
            return row[0] if row else ""

    def submit(self, event: Event, *, delay: float = 0, priority: int = 0) -> bool:
        """Commit before acknowledging. Return False for an identical redelivery."""
        if (event.tenant_id, event.source) != (self.tenant, self.source):
            raise ValueError("Wrong tenant or source")
        if event.kind not in (self.workflow.start_kind, *self.workflow.signals):
            raise ValueError("Unregistered event kind")
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("Invalid delay")
        if type(priority) is not int or not 0 <= priority <= 9:
            raise ValueError("Expected priority 0 through 9")
        body = event.body()
        job = identity(self.scope, event.correlation_id)
        with self.write() as db:
            prior = db.execute(
                "SELECT body,scope FROM inbox WHERE tenant=? AND source=? AND event_id=?",
                (self.tenant, self.source, event.event_id),
            ).fetchone()
            if prior:
                if prior["body"] != body or prior["scope"] != self.scope:
                    raise ValueError("Conflicting event identity")
                return False
            starts = event.kind == self.workflow.start_kind
            if starts:
                db.execute("INSERT OR IGNORE INTO controls VALUES(?, '', ?, ?)", (job, priority, self.clock()))
            occurred = event.instant.timestamp()
            current = db.execute("SELECT * FROM jobs WHERE job=?", (job,)).fetchone()
            if current and current["version"] != self.workflow.version:
                raise VersionMismatch("Event targets a different workflow version")
            ignored = current and (starts or current["status"] == "finished" or occurred < current["watermark"])
            db.execute(
                """INSERT INTO inbox(scope,job,tenant,source,event_id,version,kind,starts,occurred,body,status,due)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (self.scope, job, self.tenant, self.source, event.event_id, self.workflow.version, event.kind, starts, occurred,
                 body, "ignored" if ignored else "pending", self.clock() + delay),
            )
            return True

    def claim(self, table="inbox", *, event_id=None):
        if table not in ("inbox", "outbox"):
            raise ValueError("Unknown queue")
        if event_id is not None and table != "inbox":
            raise ValueError("Only inbox claims accept an event ID")
        with self.write() as db:
            now = self.clock()
            db.execute(
                f"""UPDATE {table} SET status='dead', error='LeaseExpired', token=NULL
                    WHERE scope=? AND status='running' AND expires<=? AND attempts>=?""",
                (self.scope, now, self.max_attempts),
            )
            ready = """q.scope=? AND ((q.status='pending' AND q.due<=?)
                        OR (q.status='running' AND q.expires<=?))"""
            params = (self.scope, now, now)
            if table == "inbox":
                if event_id is not None:
                    ready += " AND q.event_id=?"
                    params += (event_id,)
                row = db.execute(
                    f"""SELECT q.*, j.version AS job_version FROM inbox q LEFT JOIN jobs j ON j.job=q.job
                        LEFT JOIN controls c ON c.job=q.job
                        WHERE {ready} AND COALESCE(c.command,'')!='pause' AND ((j.job IS NULL AND q.starts=1) OR j.current=q.id OR
                        (j.status='waiting' AND q.kind=j.wait_kind AND q.occurred>=j.watermark))
                        ORDER BY (q.version=? AND (j.version IS NULL OR j.version=?)) DESC,
                        (q.due - 30 * COALESCE(c.priority,0)),q.id LIMIT 1""",
                    (*params, self.workflow.version, self.workflow.version),
                ).fetchone()
            else:
                row = db.execute(
                    f"SELECT * FROM outbox q WHERE {ready} ORDER BY q.due,q.id LIMIT 1", params,
                ).fetchone()
            if not row:
                return None
            if table == "inbox":
                if row["version"] != self.workflow.version or row["job_version"] not in (None, self.workflow.version):
                    raise VersionMismatch("Incompatible workflow version")
                db.execute(
                    """INSERT INTO jobs(job,version,status,current,watermark) VALUES (?,?,'active',?,?)
                       ON CONFLICT(job) DO UPDATE SET status='active',current=excluded.current,
                       watermark=excluded.watermark""",
                    (row["job"], self.workflow.version, row["id"], row["occurred"]),
                )
            token = uuid4().hex
            db.execute(
                f"""UPDATE {table} SET status='running',token=?,expires=?,attempts=attempts+1
                    WHERE id=?""", (token, now + self.lease_seconds, row["id"]),
            )
            return Lease(table, row["id"], row["job"], token, row["body"], row["attempts"] + 1)

    def fail(self, lease, error):
        status = "dead" if lease.attempt >= self.max_attempts else "pending"
        delay = min(300, 2 ** min(lease.attempt - 1, 9))
        with self.write(lease) as db:
            db.execute(
                f"UPDATE {lease.table} SET status=?,due=?,token=NULL,error=? WHERE id=?",
                (status, self.clock() + delay, type(error).__name__, lease.row),
            )

    def redrive(self, table: str, row: int) -> bool:
        """Explicitly return one dead letter to its queue after reconciliation."""
        if table not in ("inbox", "outbox"):
            raise ValueError("Unknown queue")
        with self.write() as db:
            return bool(db.execute(
                f"""UPDATE {table} SET status='pending',due=?,attempts=0,error=NULL
                    WHERE scope=? AND id=? AND status='dead'""",
                (self.clock(), self.scope, row),
            ).rowcount)

    def replay(self, observer, *, after: int = 0, run_id: str = None) -> int:
        """Read committed trace records in log order. Return the last delivered cursor."""
        with closing(self.connect()) as db:
            rows = db.execute(
                """SELECT id,body FROM traces WHERE scope=? AND id>? AND (? IS NULL OR run_id=?)
                   ORDER BY id""", (self.scope, after, run_id, run_id),
            )
            for row in rows:
                observer(TraceEvent(**json.loads(row["body"])))
                after = row["id"]
        return after

    def events(self):
        """Yield accepted external messages in receipt order, including stale signals."""
        with closing(self.connect()) as db:
            for row in db.execute("SELECT body FROM inbox WHERE scope=? ORDER BY id", (self.scope,)):
                yield Event(**json.loads(row["body"]))

    def reconcile(self, operation: str, confirmed_result: dict) -> None:
        """Record a verified result for an uncertain operation on a stopped delivery."""
        if not isinstance(confirmed_result, dict):
            raise TypeError("Expected the confirmed tool result as a dictionary")
        saved = encode(Codec(self.workflow.checkpoint_types).pack(confirmed_result))
        with self.write() as db:
            change = db.execute(
                """UPDATE effects SET result=? WHERE operation=? AND result IS NULL AND event_row IN
                   (SELECT id FROM inbox WHERE scope=? AND version=? AND status IN ('pending','dead'))""",
                (saved, operation, self.scope, self.workflow.version),
            )
            if not change.rowcount:
                raise ValueError("No unresolved operation on a stopped delivery in this workflow")

    def status(self, correlation_id):
        job = identity(self.scope, correlation_id)
        with closing(self.connect()) as db:
            result = db.execute(
                "SELECT status,version,wait_kind,position,result FROM jobs WHERE job=?", (job,),
            ).fetchone()
            entries = db.execute(
                "SELECT id,event_id,kind,status,attempts,error FROM inbox WHERE job=? ORDER BY id", (job,),
            ).fetchall()
            outbox = db.execute(
                "SELECT id,status,attempts,error FROM outbox WHERE job=?", (job,),
            ).fetchall()
            unresolved = db.execute(
                """SELECT e.operation,e.signature,i.event_id FROM effects e JOIN inbox i ON i.id=e.event_row
                   WHERE i.job=? AND e.result IS NULL AND i.status IN ('pending','dead')""", (job,),
            ).fetchall()
            runs = db.execute(
                """SELECT i.event_id,t.run_id FROM traces t JOIN inbox i ON i.id=t.event_row
                   WHERE i.job=? AND t.sequence=1 ORDER BY t.id""", (job,),
            )
            job_info = dict(result) if result else None
            if job_info and job_info["status"] == "active" and any(item["status"] == "dead" for item in entries):
                job_info["status"] = "dead"
            if job_info and job_info["result"]:
                job_info["result"] = json.loads(job_info["result"])
            return {
                "control": self.requested(job), "job": job_info, "inbox": list(map(dict, entries)),
                "outbox": list(map(dict, outbox)), "runs": list(map(dict, runs)),
                "unresolved": list(map(dict, unresolved)),
            }
