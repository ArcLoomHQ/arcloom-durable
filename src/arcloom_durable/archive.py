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
        encoded = json.loads(body)
        if (not isinstance(encoded, list) or len(encoded) != 2 or not isinstance(encoded[1], dict)
                or encoded[1].get("format_version") not in (2, 3) or not encoded[1].get("identity")
                or (encoded[1]["format_version"] == 3 and not encoded[1].get("manifest_id"))):
            raise ValueError("Missing snapshot version or identity")
        try:
            point = self.codec.unpack(encoded)
        except (KeyError, TypeError, AttributeError) as error:
            raise ValueError("Invalid snapshot fields") from error
        if not isinstance(point, Checkpoint) or point.format_version not in (2, 3) or not point.identity:
            raise ValueError("Incompatible snapshot version")
        return point

    def fork(self, ref, label, *, permit, readers):
        """Create an isolated, read-only candidate input. No executor or writer is available."""
        if not isinstance(label, str) or not label.strip() or isinstance(readers, str):
            raise ValueError("Expected candidate label and collection of permitted read tools")
        point = self.load(ref, permit=permit)
        return Replay(self, ref, label, point.stage.name, frozenset(readers), permit)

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


class Replay:
    """Resolve only recorded, successful, named calls with matching arguments."""

    def __init__(self, archive, ref, label, stage, readers, permit):
        self._archive, self._ref = archive, ref
        self.label, self.stage = label, stage
        self._readers, self._permit = readers, permit

    def read(self, call_id, name, arguments):
        from arcloom.contracts import LinkedObservation

        point = self._archive.load(self._ref, permit=self._permit)
        if name not in self._readers or any(e["tool"] == name for e in point.effects):
            raise PermissionError("Only allow-listed recorded reads are available")
        matches = [item for item in point.state.history if isinstance(item, LinkedObservation)
                   and call_id and item.call_id == call_id and item.tool == item.requested_tool == name
                   and encode(item.arguments) == encode(arguments) and item.failure is None]
        if len(matches) != 1:
            raise LookupError("Missing or ambiguous recorded read")
        return matches[0].result
