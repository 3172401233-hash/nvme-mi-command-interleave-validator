"""Thread-safe NVMe-MI command gateway.

The gateway is the root-cause fix for interleaved-response mismatches:

* Every attempt gets a unique instance id and a complete binding tuple.
* A response is matched only by the exact tuple
  ``(controller, epoch, instance, target, digest, attempt)``.
* A controller reset increments the epoch and fences every pending attempt.
* Terminal attempts never commit again; duplicate responses are absorbed.
* Queued request bytes are charged against a hard fixed budget.
"""

from __future__ import annotations

import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any

from .errors import (
    ControllerResetError,
    IdempotencyConflict,
    QueueBudgetExceeded,
    RequestTimeoutError,
)
from .metrics import Metrics
from .model import (
    DEVICE_STATUS,
    TEMPERATURE,
    AttemptRecord,
    CommandRequest,
    IdempotencyRecord,
    ManagementResponse,
    Observation,
    RequestHandle,
    ResetResult,
    ResponseDecision,
    digest_request,
)
from .state import DeviceStateStore

PENDING = "pending"
COMMITTED = "committed"
TIMED_OUT = "timed_out"
FENCED = "fenced"
FAILED = "failed"


@dataclass(frozen=True)
class GatewayConfig:
    controller_id: str = "nvme0"
    queue_budget_bytes: int = 2 * 1024 * 1024
    response_workers: int = 16


class NvmeMiGateway:
    def __init__(
        self,
        controller_id: str = "nvme0",
        queue_budget_bytes: int = 2 * 1024 * 1024,
        state_store: DeviceStateStore | None = None,
        metrics: Metrics | None = None,
        clock: Any = time.perf_counter,
        id_generator: Any = None,
    ) -> None:
        if queue_budget_bytes <= 0:
            raise ValueError("queue_budget_bytes must be positive")
        self.controller_id = controller_id
        self.queue_budget_bytes = int(queue_budget_bytes)
        self.store = state_store or DeviceStateStore()
        self.metrics = metrics or Metrics()
        self._clock = clock
        self._id_generator = id_generator or (lambda: secrets.token_hex(4))

        self._lock = threading.RLock()
        self._epoch = 0
        self._sequence = 0
        self._reset_count = 0
        self.controller_status = "ready"

        self._queued_bytes = 0
        self._pending = 0
        self._high_water_bytes = 0
        self._max_reset_recovery_s = 0.0

        self._attempts_by_binding: dict[tuple[Any, ...], AttemptRecord] = {}
        self._attempts_by_instance: dict[tuple[Any, ...], AttemptRecord] = {}
        self._idempotency: dict[str, IdempotencyRecord] = {}
        self._fenced_epochs: set[int] = set()

        self.metrics.set_gauge("pending_requests", 0.0)
        self.metrics.set_gauge("queued_bytes", 0.0)
        self.metrics.set_gauge("queued_bytes_high_water", 0.0)
        self.metrics.set_gauge("max_reset_recovery_s", 0.0)

    @property
    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    @property
    def pending_count(self) -> int:
        with self._lock:
            return self._pending

    @property
    def queued_bytes(self) -> int:
        with self._lock:
            return self._queued_bytes

    def _request_byte_estimate(self, command: CommandRequest, digest: str) -> int:
        # The canonical semantic body is the durable queue payload.  The fixed
        # 64-byte allowance covers envelope fields and Python object overhead
        # that the benchmark intentionally bounds rather than measuring via
        # tracemalloc.
        body = {
            "controller_id": self.controller_id,
            "command_id": command.command_id,
            "kind": command.kind,
            "target_id": command.target_id,
            "request_digest": digest,
            "value": command.value,
        }
        from .model import canonical_json

        return len(canonical_json(body).encode("utf-8")) + 64

    def _sync_queue_gauges_locked(self) -> None:
        self.metrics.set_gauge("pending_requests", float(self._pending))
        self.metrics.set_gauge("queued_bytes", float(self._queued_bytes))
        self.metrics.set_gauge(
            "queued_bytes_high_water", float(self._high_water_bytes)
        )

    def _create_attempt_locked(
        self,
        command: CommandRequest,
        digest: str,
        attempt_number: int,
        idempotency_key: str | None,
    ) -> RequestHandle:
        size = self._request_byte_estimate(command, digest)
        if self._queued_bytes + size > self.queue_budget_bytes:
            self.metrics.incr("queue_budget_rejections")
            raise QueueBudgetExceeded(
                "queue budget exceeded: "
                f"queued={self._queued_bytes} bytes, request={size} bytes, "
                f"cap={self.queue_budget_bytes} bytes"
            )

        self._sequence += 1
        sequence = self._sequence
        instance_id = str(self._id_generator())
        request_id = (
            f"mi-{self.controller_id}-e{self._epoch}-{sequence:08d}-{instance_id}"
        )
        binding = self._make_binding_locked(
            instance_id, command.target_id, digest, attempt_number
        )
        handle = RequestHandle(None)  # type: ignore[arg-type]
        now = self._clock()
        attempt = AttemptRecord(
            request=command,
            controller_id=self.controller_id,
            epoch=self._epoch,
            attempt_number=attempt_number,
            instance_id=instance_id,
            request_digest=digest,
            binding=binding,
            request_id=request_id,
            created_at=now,
            deadline=now + command.timeout_s,
            queued_bytes=size,
            handle=handle,
        )
        handle.attempt = attempt

        self._attempts_by_binding[binding.exact_key()] = attempt
        self._attempts_by_instance[binding.instance_key()] = attempt
        self._queued_bytes += size
        self._pending += 1
        self._high_water_bytes = max(self._high_water_bytes, self._queued_bytes)
        self._sync_queue_gauges_locked()

        self.metrics.incr("attempts_created")
        self.metrics.incr("commands_submitted")
        if idempotency_key:
            self._idempotency[idempotency_key] = IdempotencyRecord(
                digest=digest, handle=handle
            )
        return handle

    def _make_binding_locked(
        self,
        instance_id: str,
        target_id: str,
        digest: str,
        attempt_number: int,
    ):
        from .model import Binding

        return Binding(
            controller_id=self.controller_id,
            epoch=self._epoch,
            instance_id=instance_id,
            target_id=target_id,
            request_digest=digest,
            attempt=attempt_number,
        )

    def submit(self, command: CommandRequest) -> RequestHandle:
        digest = digest_request(self.controller_id, command)
        with self._lock:
            key = command.idempotency_key
            if key:
                record = self._idempotency.get(key)
                if record is not None:
                    if record.digest != digest:
                        self.metrics.incr("idempotency_conflicts")
                        raise IdempotencyConflict(
                            f"idempotency key {key!r} was already used with a "
                            "different request fingerprint"
                        )
                    existing = record.handle
                    if not existing.done or existing.observation is not None:
                        self.metrics.incr("idempotent_single_flight_hits")
                        return existing
                    # A failed/fenced/timed-out record may be retried explicitly
                    # through submit(); retry() is the clearer API for that.
            return self._create_attempt_locked(command, digest, 1, key)

    def retry(self, handle: RequestHandle) -> RequestHandle:
        old_attempt = handle.attempt
        with self._lock:
            if old_attempt.state == COMMITTED:
                return handle
            return self._create_attempt_locked(
                old_attempt.request,
                old_attempt.request_digest,
                old_attempt.attempt_number + 1,
                old_attempt.request.idempotency_key,
            )

    def _terminate_locked(
        self,
        attempt: AttemptRecord,
        state: str,
        error: BaseException,
        reason: str,
    ) -> None:
        if attempt.state != PENDING:
            return
        attempt.state = state
        attempt.terminal_reason = reason
        self._queued_bytes = max(0, self._queued_bytes - attempt.queued_bytes)
        self._pending = max(0, self._pending - 1)
        self._sync_queue_gauges_locked()
        attempt.handle.set_error(error)

    def timeout_attempt(self, handle: RequestHandle | None = None,
                       attempt: AttemptRecord | None = None) -> bool:
        if handle is not None:
            attempt = handle.attempt
        if attempt is None:
            return False
        with self._lock:
            if attempt.state != PENDING:
                return False
            self.metrics.incr("commands_failed")
            self.metrics.incr("commands_failed_timeout")
            self._terminate_locked(
                attempt,
                TIMED_OUT,
                RequestTimeoutError(
                    f"request {attempt.request_id} timed out after "
                    f"{attempt.request.timeout_s}s"
                ),
                "timeout",
            )
            return True

    def expire_due(self, now: float | None = None) -> int:
        current = self._clock() if now is None else now
        expired = 0
        with self._lock:
            pending = [
                attempt
                for attempt in self._attempts_by_binding.values()
                if attempt.state == PENDING and attempt.deadline <= current
            ]
            for attempt in pending:
                if self.timeout_attempt(attempt=attempt):
                    expired += 1
        return expired

    def reset_controller(self, recovery_delay_s: float = 0.0) -> ResetResult:
        started = self._clock()
        with self._lock:
            old_epoch = self._epoch
            self._epoch += 1
            new_epoch = self._epoch
            self.controller_status = "controller_reset"
            self._reset_count += 1
            self._fenced_epochs.add(old_epoch)

            fenced = 0
            for attempt in list(self._attempts_by_binding.values()):
                if attempt.state != PENDING or attempt.epoch != old_epoch:
                    continue
                self.metrics.incr("commands_failed")
                self.metrics.incr("commands_failed_controller_reset")
                self.metrics.incr("requests_fenced_by_reset")
                self._terminate_locked(
                    attempt,
                    FENCED,
                    ControllerResetError(
                        f"controller reset moved epoch {old_epoch} to {new_epoch}"
                    ),
                    "controller_reset",
                )
                fenced += 1

        if recovery_delay_s > 0:
            time.sleep(max(0.0, float(recovery_delay_s)))

        recovery_s = self._clock() - started
        with self._lock:
            self.controller_status = "ready"
            self._max_reset_recovery_s = max(
                self._max_reset_recovery_s, recovery_s
            )
            self.metrics.set_gauge("last_reset_recovery_s", recovery_s)
            self.metrics.set_gauge(
                "max_reset_recovery_s", self._max_reset_recovery_s
            )
            self.metrics.set_gauge(
                "last_reset_commit_recovery_s", recovery_s
            )
            self.metrics.set_gauge(
                "max_reset_commit_recovery_s", self._max_reset_recovery_s
            )

        return ResetResult(
            epoch=new_epoch,
            status="controller_reset",
            fenced=fenced,
            recovery_s=recovery_s,
        )

    def response_for(
        self,
        attempt: AttemptRecord,
        value: Any = None,
        status: str = "OK",
        **overrides: Any,
    ) -> ManagementResponse:
        return ManagementResponse(
            controller_id=attempt.controller_id,
            epoch=attempt.epoch,
            instance_id=attempt.instance_id,
            target_id=attempt.target_id,
            request_digest=attempt.request_digest,
            attempt=attempt.attempt_number,
            command_id=attempt.request.command_id,
            kind=attempt.request.kind,
            value=attempt.request.value if value is None else value,
            status=status,
            response_id=secrets.token_hex(8),
            received_at=self._clock(),
            **overrides,
        )

    def handle_response(
        self, response: ManagementResponse | dict[str, Any]
    ) -> ResponseDecision:
        if isinstance(response, dict):
            response = ManagementResponse(**response)
        self.metrics.incr("responses_received")

        with self._lock:
            attempt = self._attempts_by_binding.get(response.exact_key())
            if attempt is None:
                return self._classify_unmatched_locked(response)

            attempt.response_count += 1
            if attempt.state == COMMITTED:
                self.metrics.incr("duplicate_responses_detected")
                return ResponseDecision(
                    accepted=True,
                    outcome="duplicate_absorbed",
                    reason="duplicate_response",
                    reasons=("duplicate_response",),
                    observation=attempt.handle.observation,
                )

            if attempt.state != PENDING:
                self.metrics.incr("late_terminal_responses_rejected")
                if attempt.state == FENCED:
                    self.metrics.incr("late_after_fenced")
                    reason = "late_after_fenced"
                else:
                    reason = f"late_after_{attempt.state}"
                return ResponseDecision(
                    accepted=False,
                    outcome="late_rejected",
                    reason=reason,
                    reasons=(reason,),
                )

            if response.status != "OK" or response.value is None:
                error = NvmeMiResponseError(
                    f"response for {attempt.request_id} failed: "
                    f"status={response.status!r}"
                )
                self.metrics.incr("commands_failed")
                self._terminate_locked(attempt, FAILED, error, "response_error")
                return ResponseDecision(
                    accepted=False,
                    outcome="failed",
                    reason="response_error",
                    reasons=("response_error",),
                )

            observation = Observation(
                request_id=attempt.request_id,
                command_id=attempt.request.command_id,
                attempt=attempt.attempt_number,
                controller_id=attempt.controller_id,
                epoch=attempt.epoch,
                kind=attempt.request.kind,
                target_id=attempt.target_id,
                value=response.value,
                committed_at=self._clock(),
                digest=attempt.request_digest,
            )
            committed = self.store.commit(observation)
            if not committed:
                # The gateway transition below is still one logical completion;
                # the store's key guard is a second line of defense.
                self.metrics.incr("duplicate_store_commits")

            attempt.state = COMMITTED
            attempt.committed = True
            self._queued_bytes = max(0, self._queued_bytes - attempt.queued_bytes)
            self._pending = max(0, self._pending - 1)
            self._sync_queue_gauges_locked()
            attempt.handle.set_observation(observation)

            self.metrics.incr("commits")
            if attempt.request.kind == TEMPERATURE:
                self.metrics.incr("commits_temperature")
            elif attempt.request.kind == DEVICE_STATUS:
                self.metrics.incr("commits_device_status")
            return ResponseDecision(
                accepted=True,
                outcome="committed",
                reason="exact_binding_match",
                observation=observation,
            )

    def _classify_unmatched_locked(
        self, response: ManagementResponse
    ) -> ResponseDecision:
        candidate = self._attempts_by_instance.get(response.instance_key())
        if candidate is None:
            same_instance = [
                attempt
                for attempt in self._attempts_by_binding.values()
                if attempt.instance_id == response.instance_id
            ]
            if same_instance:
                candidate = same_instance[-1]

        fields: list[str] = []
        if candidate is not None:
            expected = candidate.binding
            comparisons = (
                ("controller_id", response.controller_id, expected.controller_id),
                ("epoch", response.epoch, expected.epoch),
                ("instance_id", response.instance_id, expected.instance_id),
                ("target_id", response.target_id, expected.target_id),
                (
                    "request_digest",
                    response.request_digest,
                    expected.request_digest,
                ),
                ("attempt", response.attempt, expected.attempt),
            )
            for name, actual, wanted in comparisons:
                if actual != wanted:
                    fields.append(name)

        reasons: list[str] = []
        old_fence = (
            response.epoch in self._fenced_epochs
            or (candidate is not None and candidate.epoch in self._fenced_epochs)
            or (candidate is not None and candidate.state == FENCED)
        )
        if old_fence:
            reasons.append("late_after_fenced")
        elif candidate is not None and candidate.state in {TIMED_OUT, FAILED}:
            reasons.append(f"late_after_{candidate.state}")

        if fields:
            mismatch = "binding_fields_mismatch:" + ",".join(fields)
            reasons.append(mismatch)
            self.metrics.incr("mismatched_responses_detected")
            self.metrics.incr("mismatched_responses_rejected")
            return ResponseDecision(
                accepted=False,
                outcome="mismatch_rejected",
                reason=mismatch,
                reasons=tuple(reasons),
                mismatched_fields=tuple(fields),
            )

        reason = reasons[0] if reasons else "no_matching_request_instance"
        if reason.startswith("late"):
            self.metrics.incr("late_terminal_responses_rejected")
            if reason == "late_after_fenced":
                self.metrics.incr("late_after_fenced")
        else:
            self.metrics.incr("mismatched_responses_detected")
            self.metrics.incr("mismatched_responses_rejected")
        return ResponseDecision(
            accepted=False,
            outcome="late_rejected" if reason.startswith("late") else "mismatch_rejected",
            reason=reason,
            reasons=tuple(reasons) if reasons else (reason,),
        )

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "epoch": self._epoch,
                "controller_status": self.controller_status,
                "reset_count": self._reset_count,
                "pending_requests": self._pending,
                "queued_bytes": self._queued_bytes,
                "queue_budget_bytes": self.queue_budget_bytes,
                "attempts": len(self._attempts_by_binding),
                "metrics": self.metrics.snapshot(),
                "store": self.store.snapshot(),
            }


class NvmeMiResponseError(Exception):
    """A controller returned a non-OK management response."""
