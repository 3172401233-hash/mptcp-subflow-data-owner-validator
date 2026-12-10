"""Bounded in-memory containers with explicit item and byte limits."""

from __future__ import annotations

from collections import deque
from typing import Callable, Generic, Iterator, TypeVar

from .errors import MemoryLimitError

K = TypeVar("K")
V = TypeVar("V")

CostFn = Callable[[V], int]


def default_cost(value: object) -> int:
    cost = getattr(value, "memory_cost", None)
    if callable(cost):
        return int(cost())
    return 256


class BoundedRing(Generic[V]):
    """Fixed-capacity ring for events and violations."""

    def __init__(self, maxlen: int, name: str = "ring") -> None:
        if maxlen <= 0:
            raise ValueError("maxlen must be positive")
        self.name = name
        self.maxlen = maxlen
        self._items: deque[V] = deque(maxlen=maxlen)
        self.total_appended = 0
        self.evicted = 0

    def append(self, item: V) -> None:
        if len(self._items) == self.maxlen:
            self.evicted += 1
        self._items.append(item)
        self.total_appended += 1

    def extend(self, items: list[V]) -> None:
        for item in items:
            self.append(item)

    def clear(self) -> None:
        self._items.clear()

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[V]:
        return iter(self._items)

    def list(self) -> list[V]:
        return list(self._items)

    def snapshot(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "current_items": len(self._items),
            "max_items": self.maxlen,
            "total_appended": self.total_appended,
            "evicted": self.evicted,
        }


class BoundedTable(Generic[K, V]):
    """Keyed table limited by both entry count and estimated bytes."""

    def __init__(
        self,
        max_items: int,
        max_bytes: int,
        name: str = "table",
        cost: CostFn[V] | None = None,
    ) -> None:
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("bounds must be positive")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._cost = cost or default_cost
        self._data: dict[K, V] = {}
        self.current_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self.rejected = 0

    def put(self, key: K, value: V) -> V:
        old = self._data.get(key)
        old_cost = self._cost(old) if old is not None else 0
        new_cost = max(1, self._cost(value))

        if key not in self._data:
            if len(self._data) >= self.max_items:
                self.rejected += 1
                raise MemoryLimitError(
                    f"{self.name} item limit {self.max_items} reached"
                )
            if self.current_bytes + new_cost > self.max_bytes:
                self.rejected += 1
                raise MemoryLimitError(
                    f"{self.name} byte limit {self.max_bytes} reached"
                )
        elif self.current_bytes - old_cost + new_cost > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name} byte limit {self.max_bytes} reached for update"
            )

        self._data[key] = value
        self.current_bytes = self.current_bytes - old_cost + new_cost
        self.peak_items = max(self.peak_items, len(self._data))
        self.peak_bytes = max(self.peak_bytes, self.current_bytes)
        return value

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._data.get(key, default)

    def require(self, key: K) -> V:
        try:
            return self._data[key]
        except KeyError as exc:
            raise KeyError(f"{self.name} missing key {key!r}") from exc

    def remove(self, key: K) -> V:
        value = self._data.pop(key)
        self.current_bytes = max(0, self.current_bytes - max(1, self._cost(value)))
        return value

    def pop(self, key: K, default: V | None = None) -> V | None:
        if key in self._data:
            return self.remove(key)
        return default

    def keys(self) -> list[K]:
        return list(self._data.keys())

    def values(self) -> list[V]:
        return list(self._data.values())

    def items(self) -> list[tuple[K, V]]:
        return list(self._data.items())

    def clear(self) -> None:
        self._data.clear()
        self.current_bytes = 0

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def snapshot(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "current_items": len(self._data),
            "max_items": self.max_items,
            "current_bytes": self.current_bytes,
            "max_bytes": self.max_bytes,
            "peak_items": self.peak_items,
            "peak_bytes": self.peak_bytes,
            "rejected": self.rejected,
        }


class BoundedQueue(Generic[V]):
    """FIFO queue limited by item count and estimated payload bytes."""

    def __init__(
        self,
        max_items: int,
        max_bytes: int,
        name: str = "queue",
        cost: CostFn[V] | None = None,
    ) -> None:
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("bounds must be positive")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._cost = cost or default_cost
        self._items: deque[V] = deque()
        self.current_bytes = 0
        self.peak_items = 0
        self.peak_bytes = 0
        self.rejected = 0
        self.popped = 0

    def append(self, item: V) -> V:
        item_cost = max(1, self._cost(item))
        if len(self._items) >= self.max_items:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name} item limit {self.max_items} reached"
            )
        if self.current_bytes + item_cost > self.max_bytes:
            self.rejected += 1
            raise MemoryLimitError(
                f"{self.name} byte limit {self.max_bytes} reached"
            )
        self._items.append(item)
        self.current_bytes += item_cost
        self.peak_items = max(self.peak_items, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self.current_bytes)
        return item

    def popleft(self) -> V:
        item = self._items.popleft()
        self.current_bytes = max(0, self.current_bytes - max(1, self._cost(item)))
        self.popped += 1
        return item

    def peek(self) -> V | None:
        return self._items[0] if self._items else None

    def clear(self) -> None:
        self._items.clear()
        self.current_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[V]:
        return iter(self._items)

    def list(self) -> list[V]:
        return list(self._items)

    def snapshot(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "current_items": len(self._items),
            "max_items": self.max_items,
            "current_bytes": self.current_bytes,
            "max_bytes": self.max_bytes,
            "peak_items": self.peak_items,
            "peak_bytes": self.peak_bytes,
            "rejected": self.rejected,
            "popped": self.popped,
        }
