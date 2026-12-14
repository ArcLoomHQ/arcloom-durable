"""Retain operator-owned snapshots independently of the live job queue."""

from __future__ import annotations

from .codec import Codec
from .types import encode, identity

import json


class Archive:
    """A snapshot is not permission to execute. Revalidate identity and scope on resume."""

    def __init__(self, store):
        self.store = store
        self.codec = Codec(store.workflow.checkpoint_types)
        with store.write() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS archived_points(
                scope TEXT, ref TEXT, body TEXT NOT NULL, pinned INTEGER NOT NULL,
                created REAL NOT NULL, PRIMARY KEY(scope,ref))""")

    def put(self, point, *, pin=False):
        body = encode(self.codec.pack(point))
        ref = identity(self.store.scope, body)
        with self.store.write() as db:
            db.execute("""INSERT INTO archived_points VALUES(?,?,?,?,?) ON CONFLICT(scope,ref)
                          DO UPDATE SET pinned=max(pinned,excluded.pinned)""",
                       (self.store.scope, ref, body, int(pin), self.store.clock()))
        return ref

    def load(self, ref, *, permit):
        from arcloom import Checkpoint

        if permit(self.store.scope, ref) is not True:
            raise PermissionError("Snapshot access denied")
        with self.store.write() as db:
            record = db.execute("SELECT body FROM archived_points WHERE scope=? AND ref=?",
                                (self.store.scope, ref)).fetchone()
        if not record:
            raise KeyError(ref)
        body = record[0]
        if identity(self.store.scope, body) != ref:
            raise ValueError("Damaged snapshot")
        point = self.codec.unpack(json.loads(body))
        if not isinstance(point, Checkpoint) or point.format_version != 2 or not point.identity:
            raise ValueError("Incompatible snapshot version")
        return point

    def prune(self, before, *, apply=False):
        """Preserve explicitly pinned snapshots. Live job records are stored separately."""
        with self.store.write() as db:
            rows = db.execute("""SELECT ref FROM archived_points
                              WHERE scope=? AND created<? AND pinned=0 ORDER BY ref""",
                              (self.store.scope, before)).fetchall()
            if apply:
                db.executemany("DELETE FROM archived_points WHERE scope=? AND ref=? AND pinned=0",
                               [(self.store.scope, row[0]) for row in rows])
        return [row[0] for row in rows]
