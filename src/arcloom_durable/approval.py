"""An application supplies authenticated actor identities. The model never chooses them."""

import math
from uuid import uuid4

from .types import identity, require_text


class Approvals:
    def __init__(self, store):
        self.store = store

    def request(self, task, actor, version, call, *, lifetime=300):
        require_text(task, actor, version)
        if not math.isfinite(lifetime) or lifetime <= 0:
            raise ValueError("Expected a positive lifetime")
        key = uuid4().hex
        signature = identity(task, version, call.name, call.arguments)
        with self.store.write() as db:
            db.execute("INSERT INTO approvals VALUES(?,?,?,?,?,'pending','')",
                       (self.store.scope, key, actor, signature, self.store.clock() + lifetime))
        return key

    def decide(self, key, actor, decision, *, handoff=None, note=""):
        if decision not in ("approve", "reject", "handoff"):
            raise ValueError("Invalid decision")
        if decision == "handoff":
            require_text(handoff)
        status = {"approve": "approved", "reject": "rejected", "handoff": "pending"}[decision]
        with self.store.write() as db:
            row = db.execute("""UPDATE approvals SET status=?,actor=?,note=?
                              WHERE request=? AND scope=? AND actor=? AND status='pending' AND deadline>?""",
                             (status, handoff if decision == "handoff" else actor, note, key,
                              self.store.scope, actor, self.store.clock()))
            return bool(row.rowcount)

    def consume(self, key, actor, task, version, call):
        """Consume exactly once after rechecking the current business version and final arguments."""
        signature = identity(task, version, call.name, call.arguments)
        with self.store.write() as db:
            return bool(db.execute("""UPDATE approvals SET status='consumed'
                       WHERE request=? AND scope=? AND actor=? AND digest=?
                         AND status='approved' AND deadline>?""",
                       (key, self.store.scope, actor, signature, self.store.clock())).rowcount)
