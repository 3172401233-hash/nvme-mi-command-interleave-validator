"""Committed device state.

The store is deliberately narrow: it accepts only an ``Observation`` produced by
the gateway after the full binding tuple has matched.  Its commit key makes a
replayed observation idempotent even if a caller accidentally calls commit twice.
"""

from __future__ import annotations

import threading
from typing import Any

from .model import DEVICE_STATUS, TEMPERATURE, Observation


class DeviceStateStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.temperatures: dict[str, Any] = {}
        self.device_status: dict[str, str] = {}
        self.commit_count = 0
        self.duplicate_commit_rejected = 0
        self.audit: list[Observation] = []
        self._committed_keys: set[str] = set()

    def commit(self, observation: Observation) -> bool:
        key = observation.commit_key
        with self._lock:
            if key in self._committed_keys:
                self.duplicate_commit_rejected += 1
                return False

            if observation.kind == TEMPERATURE:
                if not isinstance(observation.value, (int, float)) or isinstance(
                    observation.value, bool
                ):
                    raise ValueError("temperature observation must be numeric")
                self.temperatures[observation.target_id] = observation.value
            elif observation.kind == DEVICE_STATUS:
                if not isinstance(observation.value, str) or not observation.value:
                    raise ValueError("device status observation must be a non-empty string")
                self.device_status[observation.target_id] = observation.value
            else:  # pragma: no cover - guarded by CommandRequest validation
                raise ValueError(f"unsupported observation kind: {observation.kind}")

            self._committed_keys.add(key)
            self.commit_count += 1
            self.audit.append(observation)
            return True

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "temperatures": dict(self.temperatures),
                "device_status": dict(self.device_status),
                "commit_count": self.commit_count,
                "duplicate_commit_rejected": self.duplicate_commit_rejected,
                "audit_count": len(self.audit),
            }
