from __future__ import annotations

from collections.abc import Callable
from time import monotonic_ns


def now_ms() -> int:
    return monotonic_ns() // 1_000_000


class Store:
    """Данные и время истечения ключей в миллисекундах."""

    def __init__(self, clock: Callable[[], int] = now_ms) -> None:
        self.values: dict[bytes, bytes] = {}
        self.deadlines: dict[bytes, int] = {}
        self.clock = clock

    def set(self, key: bytes, value: bytes, ttl: int | None = None) -> None:
        self.values[key] = value
        if ttl is None:
            self.deadlines.pop(key, None)
        else:
            self.deadlines[key] = self.clock() + ttl

    def get(self, key: bytes) -> bytes | None:
        deadline = self.deadlines.get(key)
        if deadline is not None and deadline <= self.clock():
            self._delete(key)
            return None
        return self.values.get(key)

    def delete(self, key: bytes) -> bool:
        if self.get(key) is None:
            return False
        self._delete(key)
        return True

    def expire(self, key: bytes, ttl: int) -> bool:
        if self.get(key) is None:
            return False
        if ttl <= 0:
            self._delete(key)
        else:
            self.deadlines[key] = self.clock() + ttl
        return True

    def pttl(self, key: bytes) -> int:
        deadline = self.deadlines.get(key)
        if deadline is None:
            return -1 if key in self.values else -2

        remaining = deadline - self.clock()
        if remaining <= 0:
            self._delete(key)
            return -2
        return remaining

    def remove_expired(self) -> None:
        now = self.clock()
        expired = [key for key, deadline in self.deadlines.items() if deadline <= now]
        for key in expired:
            self._delete(key)

    def _delete(self, key: bytes) -> None:
        del self.values[key]
        self.deadlines.pop(key, None)
