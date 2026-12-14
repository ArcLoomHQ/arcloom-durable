import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from arcloom import Profile, Stage
from arcloom.contracts import Task, Reply, LinkedObservation, State
from arcloom_durable import Event, Workflow, Store, Worker, LeaseLost
from arcloom_durable.archive import Archive
from arcloom_durable.commands import management
from arcloom_durable.types import encode, identity


class Approval:
    name = "approval"

    def step(self, run, stage):
        if stage.name == "start":
            return Stage("review", wait_for="approved")
        return Reply("accepted")


class Boundaries(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.now = 1
        self.profile = Profile("reports", strategy=Approval())
        flow = Workflow(self.profile, "1", "start", lambda e: Task(e.correlation_id, "go"), signals=("approved",))
        self.store = Store(Path(tmp.name) / "db", "org", "app", flow, clock=lambda: self.now, lease_seconds=5)
        self.start = "2025-01-01T00:00:00Z"

    def test_roll_back_expiry_between_entry_and_commit(self):
        self.store.submit(Event("org", "app", "first", "start", self.start, "task"))
        old = self.store.claim()
        with self.assertRaises(LeaseLost):
            with self.store.write(old) as db:
                db.execute("UPDATE jobs SET position=9 WHERE job=?", (old.job,))
                self.now += 6
        current = self.store.claim()
        with self.store.write(current) as db:
            self.assertNotEqual(db.execute("SELECT position FROM jobs").fetchone()[0], 9)
            db.execute("UPDATE jobs SET position=2 WHERE job=?", (current.job,))
        with self.assertRaises(LeaseLost):
            with self.store.write(old):
                self.fail()
        self.assertEqual(self.store.status("task")["job"]["position"], 2)

    def test_read_only_forks_and_compatible_snapshot(self):
        archive = Archive(self.store)
        point = self.profile.build().run(Task("task", "go")).checkpoint
        obs = LinkedObservation("lookup", {"count": 1}, None, "c1", "lookup", {"id": 7})
        point = replace(point, state=State(point.state.task, (obs,)))
        encoded = archive.codec.pack(point)
        del encoded[1]["effects"]
        body = encode(encoded)
        ref = identity(self.store.scope, body)
        with self.store.write() as db:
            db.execute("INSERT INTO archived_points VALUES(?,?,?,?,?)", (self.store.scope, ref, body, 1, 0))
        allowed = True
        a, b = [archive.fork(ref, label, permit=lambda *_: allowed, readers={"lookup"}) for label in ("a", "b")]
        a.read("c1", "lookup", {"id": 7})["count"] = 2
        self.assertEqual(b.read("c1", "lookup", {"id": 7}), {"count": 1})
        with self.assertRaises(LookupError):
            a.read("c1", "lookup", {"id": 8})
        with self.assertRaises(PermissionError):
            b.read("c1", "write", {})
        allowed = False
        with self.assertRaises(PermissionError):
            a.read("c1", "lookup", {"id": 7})
        self.assertEqual(archive.prune(10, apply=True), [])

    def test_authorized_flow(self):
        actions = ["create", "result", "failures", "signal/approved"]
        allowed = {"create", "status"}
        server = management(self.store, "x" * 32, lambda key, op: key == "a" and op in allowed,
                            operations=actions)
        self.addCleanup(server.server_close)
        Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)

        def send(action, **args):
            req = Request(f"http://127.0.0.1:{server.server_port}/tasks",
                          json.dumps(dict(id="a", action=action, **args)).encode(),
                          headers={"Authorization": "Bearer " + "x"*32})
            with urlopen(req, timeout=3) as response:
                return json.load(response)

        self.assertTrue(send("create", event_id="first", occurred_at=self.start)["changed"])
        self.assertFalse(send("create", event_id="first", occurred_at=self.start)["changed"])
        self.assertEqual(Worker(self.store).run_once().status, "waiting")
        self.assertEqual(send("status")["status"], "waiting")
        for op in ("signal/approved", "result", "failures"):
            with self.assertRaises(HTTPError) as denied:
                send(op)
            self.assertEqual(denied.exception.code, 403)
        allowed.update(actions)
        self.assertFalse(send("result")["ready"])
        send("signal/approved", event_id="second", occurred_at="2025-01-02T00:00:00Z")
        self.assertEqual(Worker(self.store).run_once().status, "completed")
        self.assertEqual(send("result")["answer"], "accepted")
        self.assertEqual(send("failures")["errors"], [])
