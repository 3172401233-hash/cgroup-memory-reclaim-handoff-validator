from __future__ import annotations

import dataclasses
import sys
from collections import deque
from typing import Any, Iterator

from .errors import CapacityExceeded


def estimate_bytes(value: Any, seen: set[int] | None = None) -> int:
    """Estimate retained metadata size without walking page payloads."""

    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0
    seen.add(value_id)

    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        total = sys.getsizeof(value)
        for field in dataclasses.fields(value):
            total += estimate_bytes(getattr(value, field.name), seen)
        return total
    if isinstance(value, dict):
        total = sys.getsizeof(value)
        for key, item in value.items():
            total += estimate_bytes(key, seen) + estimate_bytes(item, seen)
        return total
    if isinstance(value, (list, tuple, set, frozenset)):
        total = sys.getsizeof(value)
        for item in value:
            total += estimate_bytes(item, seen)
        return total
    return sys.getsizeof(value)


class MemoryBudget:
    """Shared hard byte budget for all cgroup/reclaim metadata containers."""

    def __init__(self, limit_bytes: int):
        self.limit_bytes = limit_bytes
        self.used_bytes = 0
        self.peak_bytes = 0

    def can_charge(self, cost: int) -> bool:
        return self.used_bytes + cost <= self.limit_bytes

    def charge(self, cost: int) -> None:
        if not self.can_charge(cost):
            raise CapacityExceeded(
                f"metadata memory cap exceeded: used={self.used_bytes} "
                f"cost={cost} limit={self.limit_bytes}"
            )
        self.used_bytes += cost
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def release(self, cost: int) -> None:
        self.used_bytes = max(0, self.used_bytes - cost)

    def replace(self, old_cost: int, new_cost: int) -> None:
        if self.used_bytes - old_cost + new_cost > self.limit_bytes:
            raise CapacityExceeded(
                f"metadata memory cap exceeded during replacement: "
                f"used={self.used_bytes} old={old_cost} new={new_cost} "
                f"limit={self.limit_bytes}"
            )
        self.used_bytes = self.used_bytes - old_cost + new_cost
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)


class BoundedMap:
    """Dict-like registry with entry-count and shared byte limits."""

    def __init__(self, name: str, max_entries: int, budget: MemoryBudget | None = None):
        self.name = name
        self.max_entries = max_entries
        self.budget = budget
        self._data: dict[Any, Any] = {}

    @staticmethod
    def _cost(key: Any, value: Any) -> int:
        return estimate_bytes(key) + estimate_bytes(value)

    def put(self, key: Any, value: Any) -> None:
        cost = self._cost(key, value)
        if key in self._data:
            old_value = self._data[key]
            old_cost = self._cost(key, old_value)
            if self.budget is not None:
                self.budget.replace(old_cost, cost)
            self._data[key] = value
            return
        if len(self._data) >= self.max_entries:
            raise CapacityExceeded(
                f"{self.name} entry cap reached: {len(self._data)}/{self.max_entries}"
            )
        if self.budget is not None:
            self.budget.charge(cost)
        self._data[key] = value

    def get(self, key: Any, default: Any = None) -> Any:
        return self._data.get(key, default)

    def pop(self, key: Any, default: Any = None) -> Any:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        if self.budget is not None:
            self.budget.release(self._cost(key, value))
        return value

    def __getitem__(self, key: Any) -> Any:
        return self._data[key]

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._data)

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def items(self) -> Any:
        return self._data.items()


class BoundedQueue:
    """FIFO queue with hard entry and optional shared byte limits."""

    def __init__(self, name: str, max_entries: int, budget: MemoryBudget | None = None):
        self.name = name
        self.max_entries = max_entries
        self.budget = budget
        self._queue: deque[Any] = deque()

    def push(self, item: Any) -> None:
        cost = estimate_bytes(item)
        if len(self._queue) >= self.max_entries:
            raise CapacityExceeded(
                f"{self.name} queue cap reached: {len(self._queue)}/{self.max_entries}"
            )
        if self.budget is not None:
            self.budget.charge(cost)
        self._queue.append(item)

    def popleft(self) -> Any:
        item = self._queue.popleft()
        if self.budget is not None:
            self.budget.release(estimate_bytes(item))
        return item

    def peek(self) -> Any:
        return self._queue[0]

    def remove(self, item: Any) -> None:
        self._queue.remove(item)
        if self.budget is not None:
            self.budget.release(estimate_bytes(item))

    def snapshot(self) -> list[Any]:
        return list(self._queue)

    def __len__(self) -> int:
        return len(self._queue)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._queue)


class BoundedRing:
    """Event ring with a fixed maximum number of compact records."""

    def __init__(self, max_entries: int):
        self.max_entries = max_entries
        self._items: deque[Any] = deque(maxlen=max_entries)
        self.dropped = 0

    def append(self, item: Any) -> None:
        if len(self._items) == self.max_entries:
            self.dropped += 1
        self._items.append(item)

    def snapshot(self) -> list[Any]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)
