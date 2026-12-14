from pathlib import Path
import tempfile
import unittest

from arcloom import Profile, Stage
from arcloom.contracts import Task
from arcloom_durable.archive import Archive
from arcloom_durable import Store, Workflow


class Wait:
    name = "waiting"
    def step(self, session, stage):
        return Stage("next", wait_for="ok")


class Archives(unittest.TestCase):
    def test_hash_access_and_retention(self):
        profile = Profile("demo", strategy=Wait())
        with tempfile.TemporaryDirectory() as folder:
            store = Store(Path(folder)/"lab", "org","web",Workflow(profile,"v1","start",lambda e:None),clock=lambda:1)
            archive = Archive(store)
            first = profile.build().run(Task("a","a")).checkpoint
            pinned = archive.put(first,pin=True)
            old = archive.put(profile.build().run(Task("b","b")).checkpoint)
            self.assertEqual(archive.prune(2), [old])
            self.assertEqual(archive.load(pinned,permit=lambda *_:True), first)
            with self.assertRaises(PermissionError):
                archive.load(old,permit=lambda *_:False)
            archive.prune(2,apply=True)
            with self.assertRaises(KeyError):
                archive.load(old,permit=lambda *_:True)
            with store.write() as db:
                db.execute("UPDATE archived_points SET body='broken' WHERE ref=?", (pinned,))
            with self.assertRaisesRegex(ValueError,"Damaged"):
                archive.load(pinned,permit=lambda *_:True)
