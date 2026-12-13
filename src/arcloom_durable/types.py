"""External event and workflow contracts. Incoming data never selects executable code."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Callable

from arcloom import Profile
from arcloom.contracts import Task


def encode(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def identity(*parts: object) -> str:
    return hashlib.sha256(encode(parts).encode("utf-8")).hexdigest()


def require_text(*values: str) -> None:
    if any(not isinstance(item, str) or not item.strip() for item in values):
        raise ValueError("Expected nonempty text identifiers")


@dataclass(frozen=True)
class Event:
    tenant_id: str
    source: str
    event_id: str
    kind: str
    occurred_at: str
    correlation_id: str
    payload: dict = field(default_factory=dict)

    def __post_init__(self):
        require_text(self.tenant_id, self.source, self.event_id, self.kind, self.occurred_at, self.correlation_id)
        if not isinstance(self.payload, dict) or json.loads(encode(self.payload)) != self.payload:
            raise ValueError("payload must be a JSON object with string keys")
        if self.instant.tzinfo is None:
            raise ValueError("occurred_at needs a timezone")

    @property
    def instant(self) -> datetime:
        text = self.occurred_at
        return datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)

    def body(self) -> str:
        return encode(asdict(self))


@dataclass(frozen=True)
class Workflow:
    profile: Profile
    version: str
    start_kind: str
    make_task: Callable[[Event], Task]
    signals: tuple[str, ...] = ()
    checkpoint_types: tuple[type, ...] = ()
    repeatable_tools: tuple[str, ...] = ()

    def __post_init__(self):
        require_text(self.profile.name, self.version, self.start_kind, *self.signals)
        if self.start_kind in self.signals or not callable(self.make_task):
            raise ValueError("Use a task factory and distinct start and signal kinds")


@dataclass(frozen=True)
class Message:
    message_id: str
    tenant_id: str
    source: str
    correlation_id: str
    task_id: str
    answer: str


class LeaseLost(RuntimeError):
    """Another worker may own the job. The previous worker must stop writing."""


class VersionMismatch(ValueError):
    """Resume only with the workflow version that produced this checkpoint."""


class UncertainEffect(RuntimeError):
    """A previous tool call has an unknown outcome. Reconcile it before retrying."""
