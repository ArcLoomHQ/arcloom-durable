"""Manage a local shipping alert queue using independent CLI processes."""

import argparse
import json
import os
import sqlite3
import sys
import time
from dataclasses import asdict
from http.client import HTTPConnection
from pathlib import Path

from .demo import LocalReceiver, demo_store
from .types import Event, encode
from .webhook import signature, webhook
from .worker import Worker


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("results/alerts.sqlite"))
    commands = parser.add_subparsers(dest="action", required=True)
    submit = commands.add_parser("submit", help="Read an event as JSON from stdin")
    submit.add_argument("--delay", type=float, default=0, help="Seconds before the event becomes available")
    for name in ("serve", "post"):
        command = commands.add_parser(name)
        command.add_argument("--port", type=int, default=8765)
    work = commands.add_parser("work", help="Process available events")
    work.add_argument("--follow", action="store_true")
    commands.add_parser("send", help="Deliver available messages to the local receiver")
    commands.add_parser("receipts")
    commands.add_parser("events", help="Export external events as JSON lines")
    for action in ("pause", "resume", "cancel"):
        commands.add_parser(action).add_argument("correlation_id")
    status = commands.add_parser("status")
    status.add_argument("correlation_id")
    replay = commands.add_parser("replay", help="Replay stored trace entries without running tools")
    replay.add_argument("--after", type=int, default=0)
    replay.add_argument("--run-id")
    rebuild = commands.add_parser("rebuild", help="Reprocess input in a new, isolated demonstration database")
    rebuild.add_argument("destination", type=Path)
    retry = commands.add_parser("redrive")
    retry.add_argument("queue", choices=("inbox", "outbox"))
    retry.add_argument("row", type=int)
    return parser.parse_args()


def signing_key():
    key = os.environ.get("ARCLOOM_WEBHOOK_KEY")
    if not key:
        raise ValueError("Set ARCLOOM_WEBHOOK_KEY in the environment")
    return key.encode("utf-8")


def post(port):
    body = sys.stdin.buffer.read(65537)
    client = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        client.request("POST", "/events", body, {
            "X-ArcLoom-Signature": signature(signing_key(), body),
            "Content-Type": "application/json",
        })
        response = client.getresponse()
        response.read()
        if response.status not in (200, 202):
            raise ValueError(f"Webhook rejected the event: {response.status}")
        print(encode({"accepted": response.status == 202}))
    finally:
        client.close()


def work(store, follow=False):
    worker = Worker(store)
    while True:
        try:
            result = worker.run_once()
        except Exception as error:
            if not follow:
                raise
            print(type(error).__name__, file=sys.stderr, flush=True)
            time.sleep(0.5)
            continue
        if result is None:
            if not follow:
                return
            time.sleep(0.2)
            continue
        print(encode({
            "run_id": result.run_id, "task_id": result.state.task.task_id,
            "status": result.status, "answer": result.answer, "strategy_steps": result.strategy_steps,
        }), flush=True)


def main():
    args = parse_args()
    if args.action == "post":
        post(args.port)
        return
    store = demo_store(args.db)
    if args.action == "submit":
        event = Event(**json.load(sys.stdin))
        print(encode({"accepted": store.submit(event, delay=args.delay)}))
    elif args.action == "serve":
        with webhook(store, signing_key(), args.port) as server:
            print(encode({"port": server.server_port}), flush=True)
            server.serve_forever()
    elif args.action == "work":
        work(store, args.follow)
    elif args.action == "send":
        receiver = LocalReceiver(store)
        worker = Worker(store)
        while True:
            message = worker.deliver_once(receiver.send)
            if message is None:
                return
            print(encode(asdict(message)))
    elif args.action == "receipts":
        print(encode(LocalReceiver(store).records()))
    elif args.action in ("pause", "resume", "cancel"):
        print(encode({"changed": store.command(args.correlation_id, args.action)}))
    elif args.action == "status":
        print(encode(store.status(args.correlation_id)))
    elif args.action == "events":
        for event in store.events():
            print(event.body())
    elif args.action == "replay":
        cursor = store.replay(
            lambda event: print(encode(asdict(event))), after=args.after, run_id=args.run_id,
        )
        print(encode({"cursor": cursor}), file=sys.stderr)
    elif args.action == "redrive":
        print(encode({"queued": store.redrive(args.queue, args.row)}))
    elif args.action == "rebuild":
        args.destination.parent.mkdir(parents=True, exist_ok=True)
        args.destination.touch(exist_ok=False)
        target = demo_store(args.destination)
        for event in store.events():
            target.submit(event)
        work(target)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError, TypeError, sqlite3.Error) as error:
        sys.exit(str(error))
