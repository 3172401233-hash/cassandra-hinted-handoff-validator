"""Bounded append-only trace used to make every hint disposition observable."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional

from .bounded import ENTRY_OVERHEAD_BYTES, byte_size


@dataclass
class TraceEvent:
    seq: int
    kind: str
    payload: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {"seq": self.seq, "kind": self.kind, **self.payload}


class TraceLog:
    def __init__(self, max_events: int = 4096, max_bytes: int = 512 * 1024):
        self.max_events = max_events
        self.max_bytes = max_bytes
        self._events: Deque[TraceEvent] = deque()
        self._bytes = 0
        self.seq = 0
        self.dropped_events = 0

    def record(self, kind: str, **payload: Any) -> TraceEvent:
        self.seq += 1
        event = TraceEvent(self.seq, kind, payload)
        cost = byte_size(event.to_dict()) + ENTRY_OVERHEAD_BYTES
        while self._events and (
            len(self._events) >= self.max_events or self._bytes + cost > self.max_bytes
        ):
            old = self._events.popleft()
            self._bytes -= byte_size(old.to_dict()) + ENTRY_OVERHEAD_BYTES
            self.dropped_events += 1
        self._events.append(event)
        self._bytes += cost
        return event

    def events(self, kind: Optional[str] = None) -> List[TraceEvent]:
        if kind is None:
            return list(self._events)
        return [event for event in self._events if event.kind == kind]

    def for_hint(self, hint_id: str) -> List[TraceEvent]:
        return [event for event in self._events if event.payload.get("hint_id") == hint_id]

    def kinds(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for event in self._events:
            counts[event.kind] = counts.get(event.kind, 0) + 1
        return counts

    def to_list(self) -> List[Dict[str, Any]]:
        return [event.to_dict() for event in self._events]

    def watermark(self) -> Dict[str, Any]:
        return {
            "name": "trace_log",
            "items": len(self._events),
            "max_items": self.max_events,
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "dropped_events": self.dropped_events,
        }
