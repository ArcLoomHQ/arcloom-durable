from pathlib import Path
import tempfile
import unittest

from arcloom import Profile, Stage
from arcloom.contracts import Task, ToolCall, Reply
from arcloom_durable import Event, Store, Worker, Workflow
from arcloom_durable.approval import Approvals


class Steps:
    name = "two"
    def step(self, session, stage):
        if stage.name == "start":
            return Stage("second")
        return Reply("ok")


class Commands(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.now = 10
        self.workflow = Workflow(Profile("p", strategy=Steps()), "1", "start",
                                 lambda e: Task(e.correlation_id, "demo"))
        self.path = Path(tmp.name) / "db"
        self.store = self.connect()

    def connect(self):
        return Store(self.path, "lab", "src", self.workflow, clock=lambda: self.now)

    def submit(self, key, priority=0):
        self.store.submit(Event("lab", "src", key, "start", "2026-01-01T00:00:00Z", key),
                          priority=priority)

    def test_commands_survive_reopening_and_resume_once(self):
        self.submit("one")
        other = self.connect()
        def stop(event):
            if event.kind == "strategy_step":
                other.command("one", "pause")
        result = Worker(self.store, observer=stop).run_once()
        self.assertEqual(result.status, "paused")
        self.assertIsNone(Worker(other).run_once())
        self.assertTrue(other.command("one", "resume"))
        self.assertFalse(other.command("one", "resume"))
        result = Worker(self.connect()).run_once()
        self.assertEqual((result.status, result.strategy_steps), ("completed", 2))

    def test_priority_and_preclaim_cancel(self):
        for task in ("a", "b"):
            self.submit(task)
        self.submit("c", priority=2)
        self.assertTrue(self.store.command("a", "cancel"))
        self.assertFalse(self.store.command("a", "resume"))
        worker = Worker(self.connect())
        self.assertEqual(worker.run_once().state.task.task_id, "c")
        self.assertEqual(worker.run_once().state.task.task_id, "b")
        self.assertIsNone(worker.run_once())

    def test_approvals_are_scoped_expiring_and_single_use(self):
        approvals = Approvals(self.store)
        call = ToolCall("save", {"file": "a"})
        key = approvals.request("one", "alice", "v1", call)
        self.assertTrue(approvals.decide(key, "alice", "handoff", handoff="bob"))
        self.assertFalse(approvals.decide(key, "alice", "approve"))
        self.assertTrue(approvals.decide(key, "bob", "approve"))
        self.assertFalse(approvals.consume(key, "bob", "one", "v2", call))
        self.assertFalse(approvals.consume(key, "bob", "one", "v1", ToolCall("save", {"file":"b"})))
        self.assertTrue(approvals.consume(key, "bob", "one", "v1", call))
        self.assertFalse(approvals.consume(key, "bob", "one", "v1", call))
        key = approvals.request("one", "alice", "v1", call)
        self.now += 301
        self.assertFalse(approvals.decide(key, "alice", "approve"))
