"""Small thread-safe counter/gauge registry used by acceptance reports."""

from __future__ import annotations

import threading
from collections import Counter


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: Counter[str] = Counter()
        self._gauges: dict[str, float] = {}

    def incr(self, name: str, amount: int = 1) -> None:
        if amount < 0:
            raise ValueError("counter increments must be non-negative")
        with self._lock:
            self._counters[name] += amount

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = float(value)

    def add_gauge(self, name: str, amount: float) -> None:
        with self._lock:
            self._gauges[name] = float(self._gauges.get(name, 0.0)) + float(amount)

    def snapshot(self) -> dict[str, float | int]:
        with self._lock:
            result: dict[str, float | int] = {
                f"counter.{name}": value for name, value in sorted(self._counters.items())
            }
            result.update(
                {f"gauge.{name}": value for name, value in sorted(self._gauges.items())}
            )
            return result

    def counter(self, name: str) -> int:
        with self._lock:
            return int(self._counters[name])

    def gauge(self, name: str, default: float = 0.0) -> float:
        with self._lock:
            return float(self._gauges.get(name, default))
