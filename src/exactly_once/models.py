"""Normalized event envelope."""
from dataclasses import dataclass, field
from typing import Any
import json

@dataclass(frozen=True, slots=True)
class FeedEvent:
    event_id: str
    stream_id: str
    event_type: str
    payload: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.event_id.strip():
            raise ValueError("event_id must not be empty")
        if not self.stream_id.strip():
            raise ValueError("stream_id must not be empty")
        if not self.event_type.strip():
            raise ValueError("event_type must not be empty")
        try:
            json.dumps(self.payload)
        except (TypeError, ValueError) as exc:
            raise ValueError("payload must be JSON serializable") from exc

@dataclass(frozen=True, slots=True)
class ProcessResult:
    status: str
    event_id: str
    applied: bool
    projection: dict[str, Any]
