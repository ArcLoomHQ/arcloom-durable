import tempfile
import unittest
from dataclasses import dataclass, replace
from pathlib import Path

from arcloom import Profile, Stage
from arcloom.contracts import Limits, Reply, Task, Tool, ToolCall, ToolSpec
from arcloom_durable import Event, Store, Worker, Workflow, UncertainEffect


@dataclass(frozen=True)
class Evidence:
    name: str


class Parcel:
    name = "parcel@1"

    def step(self, session, stage):
        if stage.name == "start":
            order = session.call_tool(ToolCall("lookup", {}))
            return Stage("prepared", Evidence(order.result["name"]))
        if stage.name == "prepared":
            return Stage("notify", stage.data, wait_for="delivered")
        return Reply(stage.data.name + ":" + session.event["payload"]["status"])


def record(key, kind="track", minute=1, correlation="parcel"):
    return Event("shop", "carrier", key, kind, f"2026-01-01T00:{minute:02d}:00Z",
                 correlation, {"status": "delivered"})


class WorkerTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "queue.sqlite"
        self.time = 10
        self.keys = []

        def lookup(args, invocation):
            self.keys.append(invocation.operation_id)
            return {"name": "ORD-1"}

        tool = Tool(ToolSpec("lookup", "", ()), "1", lookup)
        profile = Profile("watch", tools=(tool,), strategy=Parcel())
        self.flow = Workflow(profile, "1", "track", lambda event: Task(event.correlation_id, "query"),
                             ("delivered",), checkpoint_types=(Evidence,))
        self.store = self.open()

    def open(self):
        return Store(self.path, "shop", "carrier", self.flow, clock=lambda: self.time)

    def test_external_replay_wait_and_duplicate_outbox_delivery(self):
        wake = record("second", "delivered", 5)
        self.store.submit(wake)
        self.store.submit(record("first"))
        first = Worker(self.store).run_once()
        self.assertEqual(first.status, "waiting")
        self.assertFalse(self.store.submit(wake))
        second = Worker(self.open()).run_once()
        self.assertEqual((second.answer, second.strategy_steps, second.tool_calls), ("ORD-1:delivered", 3, 1))
        self.assertEqual(len(self.keys), 1)
        self.assertNotEqual(first.run_id, second.run_id)
        self.assertEqual(second.state.history, first.state.history)
        events = []
        cursor = self.store.replay(events.append)
        self.assertEqual(self.store.replay(self.fail, after=cursor), cursor)
        resumed = next(item for item in events if item.kind == "run_resumed")
        self.assertEqual(resumed.details["previous_run_id"], first.run_id)
        delivered = set()

        def crash(message):
            delivered.add(message.message_id)
            raise ConnectionError("ack lost")

        with self.assertRaises(ConnectionError):
            Worker(self.store).deliver_once(crash)
        self.time += 2
        worker = Worker(self.open())
        message = worker.deliver_once(lambda item: delivered.add(item.message_id))
        self.assertEqual(delivered, {message.message_id})
        self.assertIsNone(worker.deliver_once(self.fail))
        self.assertEqual(self.store.status("parcel")["outbox"][0]["status"], "sent")

    def test_older_signal_and_duplicate_starts_do_not_overwrite_a_task(self):
        for item in (record("one"), record("two"), record("old", "delivered", 0)):
            self.store.submit(item)
        worker = Worker(self.store)
        self.assertEqual(worker.run_once().status, "waiting")
        self.assertIsNone(worker.run_once())
        self.store.submit(record("other", "delivered", 2, correlation="another"))
        self.assertIsNone(worker.run_once())
        self.store.submit(record("valid", "delivered", 5))
        self.assertEqual(worker.run_once().status, "completed")
        self.store.submit(record("late", "delivered", 2))
        self.assertIsNone(worker.run_once())
        state = self.store.status("parcel")
        self.assertEqual([item["status"] for item in state["inbox"]], ["done", "ignored", "ignored", "done", "ignored"])
        self.assertEqual(len(state["runs"]), 2)

    def test_tool_result_journal_survives_crash_before_stage_commit(self):
        def crash(event):
            if event.kind == "tool_completed":
                raise SystemExit()

        self.flow = replace(self.flow, profile=replace(self.flow.profile, limits=Limits(tool_actions=1)))
        self.store = self.open()
        self.store.submit(record("first"))
        with self.assertRaises(SystemExit):
            Worker(self.store, observer=crash).run_once()
        self.time += 61
        result = Worker(self.open()).run_once()
        self.assertEqual(result.status, "waiting")
        self.assertEqual(result.tool_calls, 1)
        events = []
        self.store.replay(events.append)
        self.assertEqual([event.kind for event in events].count("tool_recovered"), 1)
        self.assertEqual(len(self.keys), 1)
        self.assertEqual(result.strategy_steps, 3)
        self.assertEqual(len(result.state.history), 1)

    def test_crash_after_stage_uses_persisted_history_and_budget(self):
        def crash(event):
            if event.kind == "strategy_step" and event.details["stage"] == "prepared":
                raise SystemExit()

        self.store.submit(record("first"))
        with self.assertRaises(SystemExit):
            Worker(self.store, observer=crash).run_once()
        self.time += 61
        result = Worker(self.open()).run_once()
        self.assertEqual((result.status, result.strategy_steps, result.tool_calls), ("waiting", 3, 1))
        self.assertEqual(len(self.keys), 1)

    def test_unknown_write_outcome_is_not_blindly_retried(self):
        def uncertain(args, invocation):
            self.keys.append(invocation.operation_id)
            raise RuntimeError("lost receipt")

        tool = replace(self.flow.profile.tools[0], execute=uncertain)
        self.flow = replace(self.flow, profile=replace(self.flow.profile, tools=(tool,)))
        self.store.submit(record("first"))
        with self.assertRaises(RuntimeError):
            Worker(self.open()).run_once()
        self.time += 2
        with self.assertRaises(UncertainEffect):
            Worker(self.open()).run_once()
        self.assertEqual(len(self.keys), 1)
        self.assertTrue(self.keys[0])
        report = self.store.status("parcel")
        self.assertEqual(report["unresolved"][0]["operation"], self.keys[0])
        self.store.reconcile(self.keys[0], {"name": "ORD-1"})
        with self.assertRaises(ValueError):
            self.store.reconcile(self.keys[0], {"name": "other"})
        self.time += 5
        result = Worker(self.open()).run_once()
        self.assertEqual((result.status, len(self.keys)), ("waiting", 1))

    def test_limits_and_tenant_survive_resume(self):
        self.flow = replace(self.flow, profile=replace(self.flow.profile, limits=Limits(strategy_steps=2)))
        store = self.open()
        store.submit(record("first"))
        worker = Worker(store)
        worker.run_once()
        other = Store(self.path, "other", "carrier", self.flow)
        other.submit(replace(record("first", "delivered"), tenant_id="other"))
        self.assertIsNone(Worker(other).run_once())
        self.assertEqual(other.replay(self.fail), 0)
        store.submit(record("signal", "delivered", 2))
        self.assertEqual(worker.run_once().status, "strategy_step_limit")
        self.assertIsNone(worker.deliver_once(self.fail))
