"""Do not add fields to unfiltered version-2 checkpoints."""

import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from arcloom import Profile, RunControl, Stage
from arcloom.contracts import Decision, Reply, Task, Tool, ToolCall, ToolSpec
from arcloom_durable import Event, Store, Worker, Workflow
from arcloom_durable.codec import Codec


class Propose:
    name = "fixed"

    def decide(self, context):
        return Decision(ToolCall("read", {}))


class Delay:
    name = "delay"

    def step(self, run, stage):
        if stage.name == "start":
            return Stage("pending", run.decide().name, wait_for="ready")
        result = run.call_tool(ToolCall(stage.data, {}))
        return Reply(result.failure.code if result.failure else "ok")


def process_event(database, kind, selection):
    tool = Tool(ToolSpec("read", "", ()), "1", lambda args, invocation: {}, effect="read")
    profile = Profile("delay", Propose(), (tool,), strategy=Delay())
    flow = Workflow(profile, "1", "start", lambda event: Task("one", "wait"), ("ready",))
    store = Store(Path(database), "shop", "carrier", flow)
    timestamp = "2026-01-01T00:00:00Z" if kind == "start" else "2026-01-01T00:01:00Z"
    store.submit(Event("shop", "carrier", kind, kind, timestamp, "job", {}))
    result = Worker(store, select_tools=lambda task, specs: selection).run_once()
    print(json.dumps([result.status, result.tool_calls, result.answer]))


class CodecSelectionTests(unittest.TestCase):
    def setUp(self):
        self.codec = Codec()
        self.task = Task("one", "wait")
        tool = Tool(ToolSpec("read", "", ()), "1", lambda args, invocation: {}, effect="read")
        self.host = Profile("delay", Propose(), (tool,), strategy=Delay()).build()

    def test_plain_legacy_shape_round_trips(self):
        point = self.host.run(self.task).checkpoint
        wire = self.codec.pack(point)
        self.assertNotIn("tool_selections", wire[1])
        self.assertEqual(self.codec.unpack(json.loads(json.dumps(wire))), point)

    def test_worker_reopens_with_current_permissions_and_original_selection(self):
        def run(path, kind, selection):
            # Start fresh interpreters against the same source tree or installed wheel.
            command = ("import sys; sys.path.insert(0, sys.argv[1]); "
                       "from test_tool_selections import process_event; "
                       "process_event(sys.argv[2], sys.argv[3], sys.argv[4:])")
            result = subprocess.run(
                [sys.executable, "-B", "-c", command, str(Path(__file__).resolve().parent),
                 str(path), kind, *selection], capture_output=True, text=True, timeout=20,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

        for first, second, expected in [((), ("read",), 0), (("read",), (), 0), (("read",), ("read",), 1)]:
            with self.subTest(initial=first, current=second), TemporaryDirectory() as folder:
                path = Path(folder) / "queue.sqlite"
                self.assertEqual(run(path, "start", first), ["waiting", 0, None])
                self.assertEqual(run(path, "ready", second),
                                 ["completed", expected, "ok" if expected else "tool_forbidden"])

    def test_empty_selection_survives_json_and_cannot_be_silently_dropped(self):
        initial = RunControl(select_tools=lambda task, specs: ())
        point = self.host.run(self.task, control=initial).checkpoint
        wire = json.loads(json.dumps(self.codec.pack(point)))
        restored = self.codec.unpack(wire)
        self.assertEqual(restored.tool_selections, (((), ()),))
        with self.assertRaises(ValueError):
            self.host.run(self.task, resume=restored, event={"kind": "ready"})
        control = RunControl(select_tools=lambda task, specs: ("read",))
        result = self.host.run(self.task, control=control, resume=restored, event={"kind": "ready"})
        self.assertEqual((result.answer, result.tool_calls), ("tool_forbidden", 0))
