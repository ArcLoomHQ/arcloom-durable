import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from arcloom_durable.demo import demo_store
from arcloom_durable.types import Event


class ProcessTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "queue.sqlite"
        self.env = dict(os.environ, PYTHONUTF8="1", ARCLOOM_WEBHOOK_KEY="local-fixture-only")
        self.cli = [sys.executable, "-m", "arcloom_durable", "--db", str(self.path)]
        self.start = Event("shop", "carrier", "start", "tracking.requested", "2026-01-01T00:00:00Z", "A")
        self.wake = Event("shop", "carrier", "wake", "order.delivered", "2026-01-01T00:05:00Z", "A")

    def command(self, *args, event=None, env=None, expected=0):
        result = subprocess.run(
            self.cli + list(args), input=event.body() if event else None, capture_output=True,
            encoding="utf-8", timeout=30, env=env or self.env,
        )
        self.assertEqual(result.returncode, expected, result.stderr)
        return result

    def test_signed_webhook_restart_delivery_and_read_only_replay(self):
        server = subprocess.Popen(
            self.cli + ["serve", "--port", "0"], stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, encoding="utf-8", env=self.env,
        )
        try:
            port = str(json.loads(server.stdout.readline())["port"])
            bad = dict(self.env, ARCLOOM_WEBHOOK_KEY="wrong")
            rejected = self.command("post", "--port", port, event=self.start, env=bad, expected=1)
            self.assertIn("403", rejected.stderr)
            self.assertTrue(json.loads(self.command("post", "--port", port, event=self.start).stdout)["accepted"])
            self.assertFalse(json.loads(self.command("post", "--port", port, event=self.start).stdout)["accepted"])
            first = json.loads(self.command("work").stdout)
            self.assertEqual(first["status"], "waiting")
            self.command("post", "--port", port, event=self.wake)
        finally:
            server.terminate()
            server.wait(timeout=15)
            server.stdout.close()

        second = json.loads(self.command("work").stdout)
        self.assertNotEqual(first["run_id"], second["run_id"])
        self.assertEqual((second["status"], second["strategy_steps"]), ("completed", 2))
        self.command("send")
        self.assertEqual(self.command("send").stdout, "")
        replay = self.command("replay")
        kinds = [json.loads(line)["kind"] for line in replay.stdout.splitlines()]
        self.assertIn("run_waiting", kinds)
        self.assertIn("run_resumed", kinds)
        cursor = json.loads(replay.stderr)["cursor"]
        self.assertEqual(self.command("replay", "--after", str(cursor)).stdout, "")
        filtered = self.command("replay", "--run-id", first["run_id"])
        self.assertNotIn("run_resumed", filtered.stdout)
        self.assertEqual(len(json.loads(self.command("receipts").stdout)), 1)

        other = self.path.with_name("rebuild.sqlite")
        self.command("rebuild", str(other))
        self.command("rebuild", str(other), expected=1)
        self.assertEqual(demo_store(other).status("A")["job"]["result"]["answer"], second["answer"])
        self.assertEqual(len(json.loads(self.command("receipts").stdout)), 1)

    def test_process_exit_after_send_before_ack_reuses_message_id(self):
        self.command("submit", event=self.start)
        self.command("submit", event=self.wake)
        self.command("work")
        code = """
import os, sys
from pathlib import Path
from arcloom_durable import Worker
from arcloom_durable.demo import LocalReceiver, demo_store

store = demo_store(Path(sys.argv[1]), clock=lambda: 4000000000)
receiver = LocalReceiver(store)

def crash(message):
    receiver.send(message)
    os._exit(23)

Worker(store).deliver_once(crash)
"""
        result = subprocess.run([sys.executable, "-c", code, str(self.path)], env=self.env, timeout=20)
        self.assertEqual(result.returncode, 23)
        from arcloom_durable import Worker
        from arcloom_durable.demo import LocalReceiver

        store = demo_store(self.path, clock=lambda: 4000000061)
        receiver = LocalReceiver(store)
        Worker(store).deliver_once(receiver.send)
        self.assertEqual(len(receiver.records()), 1)
        self.assertEqual(store.status("A")["outbox"][0]["attempts"], 2)

    def test_hard_stop_mid_workflow_resumes_at_next_step(self):
        code = """
import os, sys
from pathlib import Path
from arcloom import Profile, Stage
from arcloom.contracts import Task, Reply
from arcloom_durable import Event, Store, Worker, Workflow

class Steps:
    name = "two-steps"

    def step(self, session, stage):
        if stage.name == "start":
            with Path(sys.argv[2]).open("a") as fp:
                fp.write("once")
            return Stage("next", {"value": 5})
        if sys.argv[3] == "1":
            os._exit(23)
        return Reply(str(stage.data["value"]))

workflow = Workflow(Profile("process", strategy=Steps()), "1", "create", lambda event: Task("job", "hello"))
store = Store(Path(sys.argv[1]), "local", "demo", workflow, clock=lambda: int(sys.argv[3]))
store.submit(Event("local", "demo", "event", "create", "2026-01-01T00:00:00Z", "job"))
result = Worker(store).run_once()
print(result.status, result.answer, result.strategy_steps)
"""
        marker = self.path.with_name("visits")
        for stamp, expected in (("1", 23), ("62", 0)):
            result = subprocess.run(
                [sys.executable, "-c", code, str(self.path), str(marker), stamp],
                capture_output=True, encoding="utf-8", env=self.env, timeout=20,
            )
            self.assertEqual(result.returncode, expected, result.stderr)
        self.assertEqual(result.stdout.strip(), "completed 5 3")
        self.assertEqual(marker.read_text(), "once")
