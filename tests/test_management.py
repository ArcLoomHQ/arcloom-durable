from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json
import unittest

from arcloom import Profile
from arcloom.contracts import Reply, Task
from arcloom_durable import Event, Store, Worker, Workflow
from arcloom_durable.commands import management


class Work:
    name = "work"

    def step(self, session, stage):
        return Reply("private")


class Management(unittest.TestCase):
    def test_pause_and_restore_from_independent_snapshot(self):
        with TemporaryDirectory() as name:
            db = Path(name)
            workflow = Workflow(Profile("p", strategy=Work()), "1", "start", lambda e: Task("t", "go"))
            store = Store(db / "lab", "lab", "events", workflow)
            store.submit(Event("lab","events","a","start","2026-01-01T00:00:00Z","a"))
            server = management(store, "x" * 32, lambda key, action: key == "a")
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            def send(key, action):
                body = json.dumps(dict(id=key, action=action)).encode()
                req = Request(f"http://127.0.0.1:{server.server_port}/tasks", body,
                              headers={"Authorization":"Bearer " + "x"*32})
                with urlopen(req, timeout=3) as response:
                    return json.load(response)
            try:
                with self.assertRaises(HTTPError):
                    send("b","status")
                self.assertTrue(send("a","pause")["changed"])
                self.assertIsNone(Worker(store).run_once())
                backup = store.backup(db/"snapshot")
                clone = Store(backup, "lab", "events", workflow)
                self.assertTrue(clone.command("a","resume"))
                self.assertEqual(Worker(clone).run_once().status, "completed")
                self.assertEqual(send("a","status")["control"], "pause")
                self.assertTrue(send("a","cancel")["changed"])
                self.assertIsNone(Worker(store).run_once())
            finally:
                server.shutdown()
                server.server_close()
                thread.join()
