"""Advance one workflow attempt and commit its result under a fenced lease."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict, replace
from threading import Event as ThreadEvent, Thread
from typing import Callable, Optional

from arcloom import Checkpoint, RunControl
from arcloom.contracts import RunResult, Task
from arcloom.services import LocalExecutor
from arcloom.trace import TraceEvent

from .codec import Codec
from .storage import Lease, Store
from .types import Event, LeaseLost, Message, UncertainEffect, encode, identity


ResultSink = Callable[[sqlite3.Connection, Event, RunResult], None]


@contextmanager
def _heartbeat(store: Store, lease: Lease):
    stop = ThreadEvent()

    def renew():
        while not stop.wait(store.lease_seconds / 3):
            try:
                with store.write(lease):
                    pass
            except LeaseLost:
                return

    thread = Thread(target=renew, name="arcloom-lease", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


class _Attempt:
    def __init__(self, store: Store, lease: Lease, observer, result_sink: Optional[ResultSink], control):
        self.control = control
        self.store = store
        self.lease = lease
        self.observer = observer
        self.result_sink = result_sink
        self.codec = Codec(store.workflow.checkpoint_types)
        executor = store.workflow.profile.executor
        self.executor = executor if executor is not None else LocalExecutor()
        self.name = "durable@1/" + self.executor.name
        self.first_boundary = True
        self.ordinal = 0
        with store.write(lease) as db:
            job = db.execute("SELECT * FROM jobs WHERE job=?", (lease.job,)).fetchone()
        self.position = job["position"]
        self.resume = None
        if job["checkpoint"]:
            self.resume = self.codec.unpack(json.loads(job["checkpoint"]))
            if job["usage"]:
                self.resume = replace(self.resume, **json.loads(job["usage"]))

    def save(self, point: Checkpoint):
        if point.stage.wait_for:
            if point.stage.wait_for not in self.store.workflow.signals:
                raise ValueError("Unregistered wait kind")
            return
        if not self.first_boundary:
            self.position += 1
        self.first_boundary = False
        self.ordinal = 0
        snapshot = encode(self.codec.pack(point))
        with self.store.write(self.lease) as db:
            db.execute(
                "UPDATE jobs SET checkpoint=?,position=?,usage=NULL WHERE job=?",
                (snapshot, self.position, self.lease.job),
            )

    def trace(self, event: TraceEvent):
        with self.store.write(self.lease) as db:
            db.execute(
                "INSERT INTO traces(scope,event_row,run_id,sequence,body) VALUES (?,?,?,?,?)",
                (self.store.scope, self.lease.row, event.run_id, event.sequence, encode(asdict(event))),
            )
            db.execute(
                "UPDATE jobs SET usage=? WHERE job=?",
                (encode(event.details["usage"]), self.lease.job),
            )
        if self.observer is not None:
            self.observer(event)

    def recover_tool(self, tool, arguments):
        operation = identity(self.lease.job, self.lease.row, self.position, self.ordinal + 1)
        with self.store.write(self.lease) as db:
            prior = db.execute("SELECT * FROM effects WHERE operation=?", (operation,)).fetchone()
        if not prior:
            return None
        if prior["signature"] != identity(tool.spec.name, tool.version, arguments):
            raise UncertainEffect("Replayed tool arguments or version changed")
        if prior["result"] is None:
            if tool.spec.name not in self.store.workflow.repeatable_tools:
                raise UncertainEffect(f"Reconcile pending operation {operation}")
            return None
        self.ordinal += 1
        return self.codec.unpack(json.loads(prior["result"]))

    def invoke(self, tool, arguments, invocation):
        if invocation.attempt == 1:
            self.ordinal += 1
        operation = identity(self.lease.job, self.lease.row, self.position, self.ordinal)
        signature = identity(tool.spec.name, tool.version, arguments)
        with self.store.write(self.lease) as db:
            prior = db.execute("SELECT * FROM effects WHERE operation=?", (operation,)).fetchone()
            if prior and prior["signature"] != signature:
                raise UncertainEffect("Inconsistent tool retry")
            if not prior:
                db.execute(
                    "INSERT INTO effects(operation,event_row,signature) VALUES (?,?,?)",
                    (operation, self.lease.row, signature),
                )

        result = self.executor.invoke(tool, arguments, replace(invocation, operation_id=operation))
        saved = encode(self.codec.pack(dict(result)))
        with self.store.write(self.lease) as db:
            db.execute("UPDATE effects SET result=? WHERE operation=?", (saved, operation))
        return result

    def finish(self, event: Event, result: RunResult):
        if result.status == "paused":
            with self.store.write(self.lease) as db:
                cmd = db.execute("SELECT command FROM controls WHERE job=?", (self.lease.job,)).fetchone()
                state = "paused" if cmd and cmd[0] == "pause" else "pending"
                db.execute("UPDATE jobs SET status=?, checkpoint=? WHERE job=?",
                           (state, encode(self.codec.pack(result.checkpoint)), self.lease.job))
                db.execute("UPDATE inbox SET status=?, token=NULL, attempts=attempts-1 WHERE id=?",
                           (state, self.lease.row))
            return
        waiting = result.status == "waiting"
        snapshot = encode(self.codec.pack(result.checkpoint)) if waiting else None
        info = encode({
            "run_id": result.run_id, "status": result.status, "answer": result.answer,
            "strategy_steps": result.strategy_steps, "steps": result.steps, "tool_calls": result.tool_calls,
            "tree_tokens": result.tree_tokens, "missing_usage": result.missing_usage,
            "tree_steps": result.tree_steps, "tree_tool_calls": result.tree_tool_calls, "effects": result.effects,
        })
        with self.store.write(self.lease) as db:
            db.execute(
                """UPDATE jobs SET current=NULL,status=?,wait_kind=?,checkpoint=?,usage=NULL,
                   position=?,result=? WHERE job=?""",
                ("waiting" if waiting else "finished", result.checkpoint.stage.wait_for if waiting else None,
                 snapshot, self.position + 1, info, self.lease.job),
            )
            db.execute("UPDATE inbox SET status='done',token=NULL,error=NULL WHERE id=?", (self.lease.row,))
            db.execute(
                """UPDATE inbox SET status='ignored' WHERE job=? AND status='pending'
                   AND (starts=1 OR occurred<? OR ?)""",
                (self.lease.job, event.instant.timestamp(), not waiting),
            )
            if self.result_sink is not None:
                self.result_sink(db, event, result)
            elif result.status == "completed":
                message = Message(
                    identity(self.lease.job, "completed"), event.tenant_id, event.source,
                    event.correlation_id, result.state.task.task_id, result.answer or "",
                )
                db.execute(
                    "INSERT INTO outbox(scope,job,body,status,due) VALUES (?,?,?,'pending',?)",
                    (self.store.scope, self.lease.job, encode(asdict(message)), self.store.clock()),
                )

    def run(self) -> RunResult:
        event = Event(**json.loads(self.lease.body))
        task = self.resume.state.task if self.resume else self.store.workflow.make_task(event)
        if not isinstance(task, Task):
            raise TypeError("make_task must return an ArcLoom Task")
        profile = replace(self.store.workflow.profile, executor=self)
        result = profile.build(trace=self.trace).run(
            task, resume=self.resume, event=asdict(event), on_checkpoint=self.save,
            control=self.control,
            recover_tool=self.recover_tool if self.resume else None,
        )
        self.finish(event, result)
        return result


class Worker:
    """Run ready messages and dispatch committed notifications independently."""

    def __init__(
        self, store: Store, *, observer: Optional[Callable[[TraceEvent], None]] = None,
        result_sink: Optional[ResultSink] = None, authorize=None, select_tools=None,
    ):
        """Optionally replace outbox delivery with an atomic application write.

        The sink receives the open SQLite transaction, incoming event and result
        for each status. It must leave commit and rollback to the worker.
        """
        self.store = store
        self.observer = observer
        self.result_sink = result_sink
        self.authorize = authorize
        self.select_tools = select_tools

    @contextmanager
    def _claim(self, table: str, *, event_id=None):
        lease = self.store.claim(table, event_id=event_id)
        if lease is None:
            yield None
            return
        try:
            with _heartbeat(self.store, lease):
                yield lease
        except LeaseLost:
            raise
        except Exception as error:
            self.store.fail(lease, error)
            raise

    def run_once(self, *, event_id: Optional[str] = None) -> Optional[RunResult]:
        """Process one ready input, optionally only the specified ID. Exceptions trigger bounded retries."""
        with self._claim("inbox", event_id=event_id) as lease:
            if lease is None:
                return None
            control = RunControl(
                poll=lambda: self.store.requested(lease.job, lease),
                authorize=self.authorize, select_tools=self.select_tools,
            )
            return _Attempt(self.store, lease, self.observer, self.result_sink, control).run()

    def deliver_once(self, send: Callable[[Message], None]) -> Optional[Message]:
        """Acknowledge only after send succeeds. Receivers must deduplicate message_id."""
        with self._claim("outbox") as lease:
            if lease is None:
                return None
            message = Message(**json.loads(lease.body))
            send(message)
            with self.store.write(lease) as db:
                db.execute("UPDATE outbox SET status='sent',token=NULL,error=NULL WHERE id=?", (lease.row,))
            return message
