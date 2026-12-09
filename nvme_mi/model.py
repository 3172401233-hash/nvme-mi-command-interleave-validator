"""Domain objects and deterministic binding fingerprints.

The wire simulation in this package uses plain dataclasses so that the same
objects can be serialized by tests and acceptance reports without a third-party
dependency.
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from typing import Any

TEMPERATURE = "temperature"
DEVICE_STATUS = "device_status"
SUPPORTED_KINDS = frozenset({TEMPERATURE, DEVICE_STATUS})


def canonical_json(value: Any) -> str:
    """Return the stable JSON representation used by request digests."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def digest_request(controller_id: str, command: "CommandRequest") -> str:
    """Hash the semantic request fields that a response must carry back."""
    body = {
        "controller_id": controller_id,
        "command_id": command.command_id,
        "kind": command.kind,
        "target_id": command.target_id,
        "value": command.value,
    }
    return hashlib.sha256(canonical_json(body).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class CommandRequest:
    """One logical NVMe-MI management command."""

    command_id: str
    kind: str
    target_id: str
    value: Any = None
    idempotency_key: str | None = None
    timeout_s: float = 5.0

    def __post_init__(self) -> None:
        if not self.command_id:
            raise ValueError("command_id is required")
        if self.kind not in SUPPORTED_KINDS:
            raise ValueError(f"unsupported command kind: {self.kind!r}")
        if not self.target_id:
            raise ValueError("target_id is required")
        if self.timeout_s <= 0:
            raise ValueError("timeout_s must be positive")


@dataclass(frozen=True)
class Binding:
    """The complete tuple that identifies one exact request attempt."""

    controller_id: str
    epoch: int
    instance_id: str
    target_id: str
    request_digest: str
    attempt: int = 1

    def exact_key(self) -> tuple[Any, ...]:
        return (
            self.controller_id,
            self.epoch,
            self.instance_id,
            self.target_id,
            self.request_digest,
            self.attempt,
        )

    def instance_key(self) -> tuple[Any, ...]:
        return (self.controller_id, self.epoch, self.instance_id, self.attempt)


@dataclass(frozen=True)
class ManagementResponse:
    """A response observed on the interleaved NVMe-MI response channel."""

    controller_id: str
    epoch: int
    instance_id: str
    target_id: str
    request_digest: str
    attempt: int
    command_id: str
    kind: str
    value: Any = None
    status: str = "OK"
    response_id: str = ""
    received_at: float = 0.0

    def binding(self) -> Binding:
        return Binding(
            controller_id=self.controller_id,
            epoch=self.epoch,
            instance_id=self.instance_id,
            target_id=self.target_id,
            request_digest=self.request_digest,
            attempt=self.attempt,
        )

    def exact_key(self) -> tuple[Any, ...]:
        return self.binding().exact_key()

    def instance_key(self) -> tuple[Any, ...]:
        return self.binding().instance_key()


@dataclass(frozen=True)
class Observation:
    """The only value allowed to enter the committed device state."""

    request_id: str
    command_id: str
    attempt: int
    controller_id: str
    epoch: int
    kind: str
    target_id: str
    value: Any
    committed_at: float
    digest: str

    @property
    def commit_key(self) -> str:
        return "|".join(
            (
                self.controller_id,
                str(self.epoch),
                self.request_id,
                str(self.attempt),
                self.digest,
            )
        )


class RequestHandle:
    """Synchronization handle for one request attempt."""

    def __init__(self, attempt: "AttemptRecord") -> None:
        self.attempt = attempt
        self._event = threading.Event()
        self.observation: Observation | None = None
        self.error: BaseException | None = None
        self.done = False

    def set_observation(self, observation: Observation) -> None:
        self.observation = observation
        self.done = True
        self._event.set()

    def set_error(self, error: BaseException) -> None:
        self.error = error
        self.done = True
        self._event.set()

    def wait(self, timeout: float | None = None) -> "RequestHandle":
        self._event.wait(timeout)
        return self

    @property
    def ok(self) -> bool:
        return self.error is None and self.observation is not None


@dataclass
class AttemptRecord:
    """Mutable lifecycle record for one exact request instance."""

    request: CommandRequest
    controller_id: str
    epoch: int
    attempt_number: int
    instance_id: str
    request_digest: str
    binding: Binding
    request_id: str
    created_at: float
    deadline: float
    queued_bytes: int
    handle: RequestHandle
    state: str = "pending"
    terminal_reason: str = ""
    response_count: int = 0
    committed: bool = False

    @property
    def target_id(self) -> str:
        return self.binding.target_id


@dataclass
class IdempotencyRecord:
    digest: str
    handle: RequestHandle


@dataclass(frozen=True)
class ResetResult:
    epoch: int
    status: str
    fenced: int
    recovery_s: float


@dataclass(frozen=True)
class ResponseDecision:
    accepted: bool
    outcome: str
    reason: str = ""
    reasons: tuple[str, ...] = field(default_factory=tuple)
    mismatched_fields: tuple[str, ...] = field(default_factory=tuple)
    observation: Observation | None = None
