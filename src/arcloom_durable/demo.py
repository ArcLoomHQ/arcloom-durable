"""A deterministic shipment workflow and an idempotent local notification receiver."""

import json
from contextlib import closing
from dataclasses import asdict
from pathlib import Path

from arcloom import Profile, Stage
from arcloom.contracts import Reply, Task

from .storage import Store
from .types import Message, Workflow, encode


class TrackShipment:
    name = "track-shipment@1"

    def step(self, session, stage):
        if stage.name == "start":
            return Stage("watch", {"order_id": session.task.task_id}, wait_for="order.delivered")
        return Reply(f"订单 {stage.data['order_id']} 已签收。")


def demo_store(path: Path, **options) -> Store:
    flow = Workflow(
        profile=Profile("shipping-alerts", strategy=TrackShipment()),
        version="1", start_kind="tracking.requested", signals=("order.delivered",),
        make_task=lambda event: Task(event.correlation_id, "签收时提醒我"),
    )
    return Store(path, "shop", "carrier", flow, **options)


class LocalReceiver:
    """Simulate a downstream service in a separate transaction from the outbox ACK."""

    def __init__(self, store: Store):
        self.store = store
        with store.write() as db:
            db.execute(
                """CREATE TABLE IF NOT EXISTS receipts(
                    message_id TEXT PRIMARY KEY, scope TEXT NOT NULL, body TEXT NOT NULL
                )"""
            )

    def send(self, message: Message):
        with self.store.write() as db:
            db.execute(
                "INSERT OR IGNORE INTO receipts VALUES (?,?,?)",
                (message.message_id, self.store.scope, encode(asdict(message))),
            )

    def records(self):
        with closing(self.store.connect()) as db:
            return [json.loads(row[0]) for row in db.execute(
                "SELECT body FROM receipts WHERE scope=? ORDER BY rowid", (self.store.scope,),
            )]
