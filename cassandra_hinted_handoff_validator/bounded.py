"""Hard-bounded in-memory collections and deterministic byte accounting."""

from __future__ import annotations

import json
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Any, Callable, Deque, Dict, Generic, Iterable, Iterator, Optional, TypeVar

T = TypeVar("T")

ENTRY_OVERHEAD_BYTES = 96


class CapacityExceeded(RuntimeError):
    """Raised when a queue or registry reaches one of its hard limits."""


def byte_size(value: Any) -> int:
    """Return a conservative deterministic encoded size in bytes."""
    memory_bytes = getattr(value, "memory_bytes", None)
    if callable(memory_bytes):
        try:
            return max(0, int(memory_bytes()))
        except Exception:
            pass
    if isinstance(value, (bytes, bytearray)):
        return len(value)
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    try:
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=lambda obj: getattr(obj, "to_dict", lambda: repr(obj))(),
        )
        return len(encoded.encode("utf-8"))
    except (TypeError, ValueError):
        return len(repr(value).encode("utf-8"))


@dataclass(frozen=True)
class MemoryLimits:
    """Explicit caps for every state named by the acceptance criteria."""

    max_hints: int = 512
    max_hint_bytes: int = 4 * 1024 * 1024
    max_repair_ranges: int = 128
    max_repair_bytes: int = 1024 * 1024
    max_ownership_entries: int = 256
    max_ownership_bytes: int = 1024 * 1024
    max_replay_items: int = 512
    max_replay_bytes: int = 4 * 1024 * 1024
    max_trace_events: int = 4096
    max_trace_bytes: int = 512 * 1024
    max_requests: int = 4096
    max_request_bytes: int = 1024 * 1024
    max_partitions_per_replica: int = 100_000
    max_columns_per_partition: int = 256

    def validate(self) -> None:
        for name, value in self.__dict__.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"memory limit {name} must be a positive integer")


@dataclass
class Watermark:
    name: str
    items: int
    max_items: int
    bytes: int
    max_bytes: int
    rejected: int = 0
    high_water_items: int = 0
    high_water_bytes: int = 0

    @property
    def within_limits(self) -> bool:
        return self.items <= self.max_items and self.bytes <= self.max_bytes

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


class BoundedQueue(Generic[T]):
    """FIFO queue with both item-count and encoded-byte hard limits."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("queue limits must be positive")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._items: Deque[tuple[T, int]] = deque()
        self._bytes = 0
        self.rejected = 0
        self.high_water_items = 0
        self.high_water_bytes = 0

    def _cost(self, item: T, size: Optional[int]) -> int:
        return byte_size(item) + ENTRY_OVERHEAD_BYTES if size is None else int(size) + ENTRY_OVERHEAD_BYTES

    def add(self, item: T, size: Optional[int] = None) -> None:
        cost = self._cost(item, size)
        if len(self._items) >= self.max_items:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} item cap {self.max_items} reached"
            )
        if self._bytes + cost > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} byte cap {self.max_bytes} reached "
                f"(current={self._bytes}, incoming={cost})"
            )
        self._items.append((item, cost))
        self._bytes += cost
        self.high_water_items = max(self.high_water_items, len(self._items))
        self.high_water_bytes = max(self.high_water_bytes, self._bytes)

    def popleft(self) -> T:
        if not self._items:
            raise IndexError(self.name)
        item, cost = self._items.popleft()
        self._bytes -= cost
        return item

    def peek(self) -> Optional[T]:
        return self._items[0][0] if self._items else None

    def drain(self) -> Iterable[T]:
        while self._items:
            yield self.popleft()

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return (item for item, _ in self._items)

    def watermark(self) -> Watermark:
        return Watermark(
            self.name,
            len(self._items),
            self.max_items,
            self._bytes,
            self.max_bytes,
            self.rejected,
            self.high_water_items,
            self.high_water_bytes,
        )


class BoundedRegistry(Generic[T]):
    """Keyed collection with hard count and byte limits."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("registry limits must be positive")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._records: Dict[str, T] = {}
        self._costs: Dict[str, int] = {}
        self._bytes = 0
        self.rejected = 0
        self.high_water_items = 0
        self.high_water_bytes = 0

    def put(self, key: str, value: T, size: Optional[int] = None, replace: bool = True) -> T:
        cost = byte_size(value) + ENTRY_OVERHEAD_BYTES if size is None else int(size) + ENTRY_OVERHEAD_BYTES
        old_cost = self._costs.get(key, 0)
        if key in self._records and not replace:
            raise KeyError(key)
        projected_items = len(self._records) - (1 if key in self._records else 0) + 1
        projected_bytes = self._bytes - old_cost + cost
        if projected_items > self.max_items:
            self.rejected += 1
            raise CapacityExceeded(f"{self.name} item cap {self.max_items} reached")
        if projected_bytes > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(
                f"{self.name} byte cap {self.max_bytes} reached "
                f"(projected={projected_bytes})"
            )
        self._records[key] = value
        self._costs[key] = cost
        self._bytes = projected_bytes
        self.high_water_items = max(self.high_water_items, len(self._records))
        self.high_water_bytes = max(self.high_water_bytes, self._bytes)
        return value

    def get(self, key: str, default: Optional[T] = None) -> Optional[T]:
        return self._records.get(key, default)

    def require(self, key: str) -> T:
        try:
            return self._records[key]
        except KeyError as exc:
            raise KeyError(f"{self.name} missing key {key}") from exc

    def pop(self, key: str) -> T:
        value = self._records.pop(key)
        cost = self._costs.pop(key)
        self._bytes -= cost
        return value

    def remove(self, key: str) -> None:
        self.pop(key)

    def keys(self) -> Iterable[str]:
        return self._records.keys()

    def values(self) -> Iterable[T]:
        return self._records.values()

    def items(self) -> Iterable[tuple[str, T]]:
        return self._records.items()

    def __contains__(self, key: object) -> bool:
        return key in self._records

    def __getitem__(self, key: str) -> T:
        return self._records[key]

    def __len__(self) -> int:
        return len(self._records)

    def watermark(self) -> Watermark:
        return Watermark(
            self.name,
            len(self._records),
            self.max_items,
            self._bytes,
            self.max_bytes,
            self.rejected,
            self.high_water_items,
            self.high_water_bytes,
        )


class BoundedLRURegistry(Generic[T]):
    """Bounded keyed cache that evicts least-recently-used records."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._records: "OrderedDict[str, T]" = OrderedDict()
        self._costs: Dict[str, int] = {}
        self._bytes = 0
        self.evictions = 0

    def put(self, key: str, value: T, size: Optional[int] = None) -> None:
        cost = byte_size(value) + ENTRY_OVERHEAD_BYTES if size is None else int(size) + ENTRY_OVERHEAD_BYTES
        if key in self._records:
            old_cost = self._costs.pop(key)
            self._bytes -= old_cost
            self._records.move_to_end(key)
        self._records[key] = value
        self._costs[key] = cost
        self._bytes += cost
        self._records.move_to_end(key)
        while len(self._records) > self.max_items or self._bytes > self.max_bytes:
            old_key, _ = self._records.popitem(last=False)
            self._bytes -= self._costs.pop(old_key)
            self.evictions += 1

    def get(self, key: str) -> Optional[T]:
        if key not in self._records:
            return None
        self._records.move_to_end(key)
        return self._records[key]

    def __contains__(self, key: object) -> bool:
        return key in self._records

    def __len__(self) -> int:
        return len(self._records)

    def watermark(self) -> Watermark:
        return Watermark(self.name, len(self._records), self.max_items, self._bytes, self.max_bytes)
