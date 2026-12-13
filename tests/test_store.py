import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

from arcloom import Profile
from arcloom.contracts import Task
from arcloom_durable.storage import Store
from arcloom_durable.types import Event, LeaseLost, VersionMismatch, Workflow


def event(number="1", kind="track", correlation="parcel"):
    return Event("shop", "carrier", number, kind, "2026-01-01T00:00:00Z", correlation)


class StoreTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.time = 10
        self.path = Path(folder.name) / "data.sqlite"
        self.workflow = Workflow(Profile("tracking"), "1", "track", lambda record: Task("id", "track"), ("delivered",))
        self.store = self.open()

    def open(self, **changes):
        return Store(self.path, "shop", "carrier", replace(self.workflow, **changes),
                     clock=lambda: self.time, lease_seconds=5, max_attempts=2)

    def test_duplicate_and_conflicting_identity(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            accepted = list(pool.map(self.store.submit, [event()] * 6))
        self.assertEqual(accepted.count(True), 1)
        with self.assertRaises(ValueError):
            self.store.submit(replace(event(), payload={"different": True}))
        self.assertEqual(list(self.open().events()), [event()])

    def test_wrong_route_and_missing_timezone(self):
        for changes in ({"tenant_id": "other"}, {"source": "other"}, {"kind": "other"},
                        {"occurred_at": "2026-01-01"}):
            with self.assertRaises(ValueError):
                self.store.submit(replace(event(), **changes))

    def test_scheduled_claim_and_expiry_are_atomic(self):
        self.store.submit(event(), delay=2)
        self.assertIsNone(self.store.claim())
        self.time += 2
        with ThreadPoolExecutor(max_workers=4) as pool:
            leases = list(pool.map(lambda index: self.store.claim(), range(4)))
        claimed = [item for item in leases if item is not None]
        self.assertEqual(len(claimed), 1)
        self.time += 5
        second = self.open().claim()
        self.assertEqual(second.attempt, 2)
        with self.assertRaises(LeaseLost):
            self.store.fail(claimed[0], ValueError())
        self.time += 6
        self.assertIsNone(self.store.claim())
        self.assertEqual(self.store.status("parcel")["inbox"][0]["status"], "dead")
        self.assertTrue(self.store.redrive("inbox", second.row))
        self.assertFalse(self.store.redrive("inbox", second.row))
        self.assertEqual(self.store.claim().attempt, 1)

    def test_incompatible_worker_cannot_take_over(self):
        self.store.submit(event())
        self.store.claim()
        self.time += 6
        with self.assertRaises(VersionMismatch):
            self.open(version="2").claim()
        self.assertEqual(self.store.claim().attempt, 2)

    def test_wake_event_can_arrive_before_start(self):
        self.store.submit(event("wake", "delivered"))
        self.assertIsNone(self.store.claim())
        self.store.submit(event())
        self.assertIsNotNone(self.store.claim())

    def test_pending_old_version_does_not_block_new_instances(self):
        self.store.submit(event())
        next_version = self.open(version="2")
        next_version.submit(event("new", correlation="new-order"))
        item = next_version.claim()
        self.assertIn("new-order", item.body)
        self.assertEqual(self.store.claim().row, 1)
