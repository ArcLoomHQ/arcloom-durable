"""Wire round trips preserve execution facts and the effective tool version."""

import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from arcloom import Plugin, Profile, Stage
from arcloom.contracts import Reply, Task, Tool, ToolCall, ToolSpec
from arcloom_durable import Event, Store, Worker, Workflow
from arcloom_durable.codec import Codec


class Wait:
    name = "read@1"

    def step(self, run, stage):
        run.call_tool(ToolCall("read", {}))
        if stage.name == "start":
            return Stage("done", wait_for="resume")
        return Reply("ok")


class Records(unittest.TestCase):
    def test_legacy_plain_and_new_bound_points(self):
        task = Task("r", "check")
        tool = Tool(ToolSpec("read", "", ()), "1", lambda a, i: {"n": 1})
        host = Profile("direct", strategy=Wait(), tools=(tool,)).build()
        codec = Codec()
        point = host.run(task).checkpoint
        wire = codec.pack(point)
        restored = codec.unpack(json.loads(json.dumps(wire)))
        self.assertEqual(restored.state.records[0].source, "executed")
        self.assertEqual(restored.manifest_id, point.manifest_id)
        self.assertEqual(restored.format_version, 3)
        # Recreate a v2 reader's exact field set without inventing missing facts.
        legacy = replace(point, manifest_id="", format_version=2,
                         state=replace(point.state, records=()))
        body = codec.pack(legacy)
        self.assertNotIn("manifest_id", body[1])
        self.assertNotIn("records", body[1]["state"][1])
        prior = codec.unpack(json.loads(json.dumps(body)))
        self.assertEqual(prior.state.records, ())
        done = host.run(task, resume=prior, event={"kind": "resume"})
        self.assertEqual(done.state.records[0].position, 1)
        self.assertEqual(done.tool_calls, 2)

    def test_worker_refuses_changed_mounted_tool_before_repeating_side_effect(self):
        with TemporaryDirectory() as folder:
            calls = []
            def open_store(version):
                def setup(ctx):
                    def write(args, invocation):
                        calls.append(invocation.operation_id)
                        return {"n": len(calls)}
                    ctx.add_tool(Tool(ToolSpec("read", "", ()), version, write, effect="write"))

                profile = Profile("watch", strategy=Wait(), plugins=(Plugin("backend", "1", setup),))
                flow = Workflow(profile, "1", "start", lambda event: Task("r", "go"), ("resume",))
                return Store(Path(folder) / "queue.sqlite", "lab", "test", flow, clock=lambda: now)

            now = 1
            store = open_store("1")
            for i, kind in enumerate(("start", "resume")):
                store.submit(Event("lab", "test", kind, kind, f"2026-01-01T00:00:0{i}Z", "r"))
            waiting = Worker(store).run_once()
            self.assertEqual(waiting.status, "waiting")
            with self.assertRaisesRegex(ValueError, "checkpoint manifest"):
                Worker(open_store("2")).run_once()
            self.assertEqual(len(calls), 1)
            now += 30
            done = Worker(open_store("1")).run_once()
            self.assertEqual(done.status, "completed")
            self.assertEqual(len(set(calls)), 2)
            self.assertEqual(len(done.state.records), 2)
            self.assertEqual(done.state.records[0].run_id, waiting.run_id)
            self.assertEqual(done.state.records[1].run_id, done.run_id)
