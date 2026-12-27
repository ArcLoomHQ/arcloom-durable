"""Explicit JSON value types for trusted, versioned workflow checkpoints."""

from dataclasses import fields

from arcloom import Checkpoint, Stage
from arcloom.observability import ExecutionRecord
from arcloom.contracts import Failure, Feedback, Limits, LinkedObservation, Observation, State, Task


def _key(cls):
    return f"{cls.__module__}.{cls.__qualname__}"


class Codec:
    def __init__(self, extra=()):
        self.types = {}
        for cls in (Checkpoint, Stage, Failure, Feedback, Limits, LinkedObservation,
                    Observation, State, Task, ExecutionRecord, *extra):
            fields(cls)
            if _key(cls) in self.types:
                raise ValueError("Duplicate checkpoint type")
            self.types[_key(cls)] = cls

    def pack(self, value):
        if value is None or type(value) in (str, bool, int, float):
            return value
        if type(value) in (tuple, list):
            return [type(value).__name__, [self.pack(item) for item in value]]
        if type(value) is dict and all(isinstance(key, str) for key in value):
            return ["dict", {key: self.pack(item) for key, item in value.items()}]
        tag = _key(type(value))
        if self.types.get(tag) is not type(value):
            raise TypeError(f"Unsupported checkpoint value: {tag}")
        payload = {item.name: self.pack(getattr(value, item.name)) for item in fields(value)}
        # Empty tool selections are binding. Old states have no execution records.
        if type(value) is State and not value.records:
            payload.pop("records")
        if type(value) is Checkpoint:
            if value.tool_selections is None:
                payload.pop("tool_selections")
            if value.format_version == 2 and not value.manifest_id:
                payload.pop("manifest_id")
        return [tag, payload]

    def unpack(self, value):
        if not isinstance(value, list):
            return value
        tag, contents = value
        if tag in ("tuple", "list"):
            items = [self.unpack(item) for item in contents]
            return tuple(items) if tag == "tuple" else items
        arguments = {key: self.unpack(item) for key, item in contents.items()}
        if tag == "dict":
            return arguments
        if tag not in self.types:
            raise ValueError(f"Unregistered checkpoint type: {tag}")
        return self.types[tag](**arguments)
