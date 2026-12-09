"""Deterministic acceptance scenarios and SLA gates.

The scenarios exercise the same gateway API that a real NVMe-MI transport
adapter would use.  Responses are deliberately reordered, duplicated, cross-wired,
delayed after timeout/reset, and generated from old epochs.
"""

from __future__ import annotations

import random
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import Any, Callable

from .errors import ControllerResetError, IdempotencyConflict, QueueBudgetExceeded
from .gateway import NvmeMiGateway
from .model import (
    DEVICE_STATUS,
    TEMPERATURE,
    CommandRequest,
    ManagementResponse,
    RequestHandle,
)

QUEUE_BUDGET_BYTES = 2 * 1024 * 1024
RECOVERY_LIMIT_S = 5.0
THROUGHPUT_FLOOR = 0.85
RESPONSE_DELAY_RANGE = (0.002, 0.006)
RETRY_DELAY_RANGE = (0.001, 0.003)
_SHARED_RESPONSE_POOL: ThreadPoolExecutor | None = None


def _shared_response_pool() -> ThreadPoolExecutor:
    global _SHARED_RESPONSE_POOL
    if _SHARED_RESPONSE_POOL is None:
        _SHARED_RESPONSE_POOL = ThreadPoolExecutor(
            max_workers=16, thread_name_prefix="nvme-mi-response"
        )
    return _SHARED_RESPONSE_POOL


@dataclass(frozen=True)
class CheckResult:
    name: str
    ok: bool
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "ok": self.ok, "detail": self.detail}


def _detail(value: Any) -> str:
    if isinstance(value, str):
        return value
    return repr(value)


def check(name: str, fn: Callable[[], Any]) -> CheckResult:
    try:
        return CheckResult(name, True, _detail(fn()))
    except Exception as exc:  # noqa: BLE001 - acceptance reports every failure
        return CheckResult(
            name,
            False,
            f"{type(exc).__name__}: {exc}",
        )


def dispatch_items(
    gateway: NvmeMiGateway,
    items: list[tuple[ManagementResponse, float]],
    workers: int = 16,
    executor: ThreadPoolExecutor | None = None,
) -> list[Any]:
    if not items:
        return []

    def run_one(item: tuple[ManagementResponse, float]) -> Any:
        response, delay_s = item
        if delay_s > 0:
            time.sleep(delay_s)
        return gateway.handle_response(response)

    if executor is not None:
        return list(executor.map(run_one, items))
    return list(_shared_response_pool().map(run_one, items))


def _three_commands() -> list[CommandRequest]:
    return [
        CommandRequest("cmd-cpu", TEMPERATURE, "temp_cpu", 42),
        CommandRequest("cmd-ssd", TEMPERATURE, "temp_ssd", 57),
        CommandRequest("cmd-device", DEVICE_STATUS, "device_0", "DEGRADED"),
    ]


def curated_interleaved_exact() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    handles = [gateway.submit(command) for command in _three_commands()]
    responses = [gateway.response_for(handle.attempt) for handle in handles]
    for index in (2, 0, 1):
        decision = gateway.handle_response(responses[index])
        assert decision.outcome == "committed", decision
    for handle in handles:
        assert handle.wait(1.0).ok
    store = gateway.store
    assert store.temperatures == {"temp_cpu": 42, "temp_ssd": 57}
    assert store.device_status == {"device_0": "DEGRADED"}
    return {
        "temp_cpu": store.temperatures["temp_cpu"],
        "temp_ssd": store.temperatures["temp_ssd"],
        "device_0": store.device_status["device_0"],
    }


def curated_state_store_commits() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    handles = [gateway.submit(command) for command in _three_commands()]
    responses = [gateway.response_for(handle.attempt) for handle in handles]
    for index in (1, 2, 0):
        assert gateway.handle_response(responses[index]).outcome == "committed"
    for handle in handles:
        assert handle.wait(1.0).ok
    audit = gateway.store.audit
    command_counts: dict[str, int] = {}
    for observation in audit:
        command_counts[observation.command_id] = command_counts.get(
            observation.command_id, 0
        ) + 1
    return {
        "temperatures": dict(gateway.store.temperatures),
        "device_status": dict(gateway.store.device_status),
        "commit_count": gateway.store.commit_count,
        "unique_commands": len(command_counts),
        "duplicate_request_commits": gateway.store.duplicate_commit_rejected,
        "duplicate_command_commits": sum(
            count - 1 for count in command_counts.values() if count > 1
        ),
    }


def curated_duplicate_response() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    handles = [gateway.submit(command) for command in _three_commands()]
    responses = [gateway.response_for(handle.attempt) for handle in handles]
    for index in (0, 2, 1):
        assert gateway.handle_response(responses[index]).outcome == "committed"
    duplicate = gateway.handle_response(responses[0])
    assert duplicate.outcome == "duplicate_absorbed"
    assert gateway.store.commit_count == 3
    for handle in handles:
        assert handle.wait(1.0).ok
    metrics = gateway.metrics.snapshot()
    return {
        "counter.attempts_created": metrics["counter.attempts_created"],
        "counter.commands_submitted": metrics["counter.commands_submitted"],
        "counter.commits": metrics["counter.commits"],
        "counter.commits_device_status": metrics["counter.commits_device_status"],
        "counter.commits_temperature": metrics["counter.commits_temperature"],
        "counter.duplicate_responses_detected": metrics[
            "counter.duplicate_responses_detected"
        ],
        "counter.responses_received": metrics["counter.responses_received"],
        "gauge.pending_requests": metrics["gauge.pending_requests"],
        "gauge.queued_bytes": metrics["gauge.queued_bytes"],
        "gauge.queued_bytes_high_water": metrics[
            "gauge.queued_bytes_high_water"
        ],
    }


def curated_cross_wired_rejected() -> str:
    gateway = NvmeMiGateway()
    first = gateway.submit(
        CommandRequest("cross-a", TEMPERATURE, "temp-cross-a", 41)
    )
    second = gateway.submit(
        CommandRequest("cross-b", TEMPERATURE, "temp-cross-b", 43)
    )
    first_response = gateway.response_for(first.attempt)
    second_response = gateway.response_for(second.attempt)
    cross = replace(
        first_response,
        target_id=second.attempt.target_id,
        request_digest=second.attempt.request_digest,
    )
    decision = gateway.handle_response(cross)
    assert decision.outcome == "mismatch_rejected", decision
    assert decision.mismatched_fields == ("target_id", "request_digest")
    return decision.reason


def curated_cross_response_does_not_block() -> str:
    gateway = NvmeMiGateway()
    first = gateway.submit(
        CommandRequest("cross-a", TEMPERATURE, "temp-cross-a", 41)
    )
    second = gateway.submit(
        CommandRequest("cross-b", DEVICE_STATUS, "device-cross-b", "OK")
    )
    first_response = gateway.response_for(first.attempt)
    second_response = gateway.response_for(second.attempt)
    cross = replace(
        first_response,
        target_id=second.attempt.target_id,
        request_digest=second.attempt.request_digest,
    )
    assert gateway.handle_response(cross).outcome == "mismatch_rejected"
    assert gateway.handle_response(first_response).outcome == "committed"
    assert gateway.handle_response(second_response).outcome == "committed"
    assert first.wait(1.0).observation.value == 41
    assert second.wait(1.0).observation.value == "OK"
    assert gateway.store.temperatures["temp-cross-a"] == 41
    assert gateway.store.device_status["device-cross-b"] == "OK"
    return ""


def curated_reset_epoch() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    old = gateway.submit(
        CommandRequest("before-reset", TEMPERATURE, "temp-before-reset", 10)
    )
    result = gateway.reset_controller(recovery_delay_s=0.0)
    assert result.epoch == 1
    assert result.status == "controller_reset"
    finished = old.wait(1.0)
    assert finished.done and isinstance(finished.error, ControllerResetError)
    return {"epoch": result.epoch, "status": result.status}


def curated_late_and_forged_responses() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    old = gateway.submit(
        CommandRequest("old-before-reset", TEMPERATURE, "temp-old", 11)
    )
    old_response = gateway.response_for(old.attempt)
    gateway.reset_controller(recovery_delay_s=0.0)

    late_decision = gateway.handle_response(old_response)
    assert late_decision.outcome == "late_rejected", late_decision
    assert late_decision.reason == "late_after_fenced"

    new = gateway.submit(
        CommandRequest(
            "reset-new",
            TEMPERATURE,
            "temp-reset-new",
            63,
            idempotency_key="reset-new",
        )
    )
    new_response = gateway.response_for(new.attempt)
    forged = replace(
        new_response,
        instance_id=old.attempt.instance_id,
        target_id="temp-forged",
        request_digest="0" * 16,
    )
    forged_decision = gateway.handle_response(forged)
    assert forged_decision.outcome == "mismatch_rejected", forged_decision
    assert "late_after_fenced" in forged_decision.reasons
    assert any(
        reason.startswith("binding_fields_mismatch:")
        for reason in forged_decision.reasons
    )

    correct = gateway.handle_response(new_response)
    assert correct.outcome == "committed"
    observation = new.wait(1.0).observation
    assert observation is not None and observation.value == 63
    assert gateway.store.temperatures["temp-reset-new"] == 63
    return {
        "late": late_decision.reason,
        "forged": forged_decision.outcome,
        "reasons": list(forged_decision.reasons),
    }


def curated_post_reset_commit() -> Any:
    gateway = NvmeMiGateway()
    gateway.reset_controller(recovery_delay_s=0.0)
    handle = gateway.submit(
        CommandRequest(
            "reset-new",
            TEMPERATURE,
            "temp-reset-new",
            63,
            idempotency_key="reset-new-commit",
        )
    )
    decision = gateway.handle_response(gateway.response_for(handle.attempt))
    assert decision.outcome == "committed"
    observation = handle.wait(1.0).observation
    assert observation is not None
    assert observation.epoch == 1
    assert observation.target_id == "temp-reset-new"
    assert observation.value == 63
    return observation


def curated_queue_budget() -> dict[str, Any]:
    gateway = NvmeMiGateway(queue_budget_bytes=256)
    try:
        gateway.submit(
            CommandRequest(
                "budget-overflow",
                TEMPERATURE,
                "temp-budget-overflow",
                "x" * 512,
            )
        )
    except QueueBudgetExceeded:
        return {"budget": 256}
    raise AssertionError("oversized queue request was accepted")


def curated_idempotent_single_flight() -> str:
    gateway = NvmeMiGateway()
    command = CommandRequest(
        "idem-command",
        TEMPERATURE,
        "temp-idempotent",
        42,
        idempotency_key="idem-key-1",
    )
    first = gateway.submit(command)
    second = gateway.submit(command)
    assert first is second
    decision = gateway.handle_response(gateway.response_for(first.attempt))
    assert decision.outcome == "committed"
    assert first.wait(1.0).ok
    replayed = gateway.submit(command)
    assert replayed is first

    conflicting = CommandRequest(
        "idem-command",
        TEMPERATURE,
        "temp-idempotent",
        43,
        idempotency_key="idem-key-1",
    )
    try:
        gateway.submit(conflicting)
    except IdempotencyConflict:
        return ""
    raise AssertionError("conflicting idempotency key was accepted")


def curated_timeout_retry() -> dict[str, Any]:
    gateway = NvmeMiGateway()
    first = gateway.submit(
        CommandRequest("timeout-command", TEMPERATURE, "temp-timeout", 71)
    )
    assert gateway.timeout_attempt(first)
    assert isinstance(first.wait(1.0).error, Exception)
    retry = gateway.retry(first)
    assert retry.attempt.attempt_number == 2
    assert retry.attempt.instance_id != first.attempt.instance_id

    old_response = gateway.response_for(first.attempt)
    late = gateway.handle_response(old_response)
    assert late.outcome == "late_rejected"

    retry_decision = gateway.handle_response(gateway.response_for(retry.attempt))
    assert retry_decision.outcome == "committed"
    assert retry.wait(1.0).observation.value == 71
    assert gateway.store.commit_count == 1
    return {
        "old_response": late.reason,
        "retry_attempt": retry.attempt.attempt_number,
        "commits": gateway.store.commit_count,
    }


def run_curated_checks() -> list[CheckResult]:
    return [
        check(
            "curated: interleaved responses bind to exact instances",
            curated_interleaved_exact,
        ),
        check(
            "curated: state store commits matched target values",
            curated_state_store_commits,
        ),
        check(
            "curated: duplicate response is absorbed without second commit",
            curated_duplicate_response,
        ),
        check(
            "curated: cross-wired response is rejected by binding tuple",
            curated_cross_wired_rejected,
        ),
        check(
            "curated: rejected cross-response does not block correct result",
            curated_cross_response_does_not_block,
        ),
        check(
            "curated: reset increments epoch and fences old request",
            curated_reset_epoch,
        ),
        check(
            "curated: late and old-epoch responses never match new instance",
            curated_late_and_forged_responses,
        ),
        check(
            "curated: post-reset command commits its own temperature",
            curated_post_reset_commit,
        ),
        check(
            "curated: fixed queued-memory budget rejects overflow",
            curated_queue_budget,
        ),
        check(
            "curated: idempotent resubmission is single-flight and conflicts fail",
            curated_idempotent_single_flight,
        ),
        check(
            "curated: timeout retry and late old response do not commit",
            curated_timeout_retry,
        ),
    ]


def _make_workload(seed: int, count: int) -> tuple[list[CommandRequest], dict[str, tuple[str, str, Any]]]:
    rng = random.Random(seed)
    commands: list[CommandRequest] = []
    expected: dict[str, tuple[str, str, Any]] = {}
    for index in range(count):
        command_id = f"cmd-{index:05d}"
        if index % 2 == 0:
            kind = TEMPERATURE
            target_id = f"temp-{index:05d}"
            value = rng.randint(20, 95)
        else:
            kind = DEVICE_STATUS
            target_id = f"device-{index:05d}"
            value = rng.choice(["OK", "DEGRADED", "CRITICAL", "MAINTENANCE"])
        command = CommandRequest(
            command_id,
            kind,
            target_id,
            value,
            idempotency_key=f"idempotent-{command_id}",
        )
        commands.append(command)
        expected[command_id] = (kind, target_id, value)
    return commands, expected


def run_baseline(
    seed: int = 72925, count: int = 1000, wave_count: int | None = None
) -> dict[str, Any]:
    commands, expected = _make_workload(seed + 17, count)
    gateway = NvmeMiGateway(queue_budget_bytes=QUEUE_BUDGET_BYTES)
    started = time.perf_counter()
    rng = random.Random(seed + 19)
    if wave_count is None:
        wave_count = 2 if count <= 500 else 6
    batch_size = max(20, (count + wave_count - 1) // wave_count)
    all_handles: list[RequestHandle] = []
    for start in range(0, count, batch_size):
        wave_commands = commands[start : start + batch_size]
        handles = [gateway.submit(command) for command in wave_commands]
        all_handles.extend(handles)
        items = [
            (
                gateway.response_for(handle.attempt),
                rng.uniform(*RESPONSE_DELAY_RANGE),
            )
            for handle in handles
        ]
        rng.shuffle(items)
        decisions = dispatch_items(gateway, items, workers=16)
        for decision in decisions:
            assert decision.outcome == "committed", decision
        for handle in handles:
            assert handle.wait(5.0).ok
    elapsed = time.perf_counter() - started

    wrong = _audit_mismatches(gateway.store.audit, expected)
    metrics = gateway.metrics.snapshot()
    return {
        "count": count,
        "completed": sum(handle.ok for handle in all_handles),
        "wrong": len(wrong),
        "audit_errors": len(wrong),
        "wrong_examples": wrong[:5],
        "elapsed_s": elapsed,
        "throughput_ops_s": count / elapsed if elapsed > 0 else 0.0,
        "memory_high_water_bytes": metrics["gauge.queued_bytes_high_water"],
        "queued_bytes_now": metrics["gauge.queued_bytes"],
    }


def _audit_mismatches(
    audit: list[Any], expected: dict[str, tuple[str, str, Any]]
) -> list[dict[str, Any]]:
    wrong: list[dict[str, Any]] = []
    seen: set[str] = set()
    for observation in audit:
        seen.add(observation.command_id)
        wanted = expected.get(observation.command_id)
        if wanted is None:
            wrong.append(
                {"command_id": observation.command_id, "reason": "unexpected_commit"}
            )
            continue
        if (observation.kind, observation.target_id, observation.value) != wanted:
            wrong.append(
                {
                    "command_id": observation.command_id,
                    "expected": wanted,
                    "actual": (
                        observation.kind,
                        observation.target_id,
                        observation.value,
                    ),
                    "request_id": observation.request_id,
                }
            )
    for command_id in expected:
        if command_id not in seen:
            wrong.append({"command_id": command_id, "reason": "missing_commit"})
    return wrong


def run_chaos(seed: int = 72925, count: int = 1000, quick: bool = False) -> dict[str, Any]:
    rng = random.Random(seed)
    commands, expected = _make_workload(seed + 29, count)
    gateway = NvmeMiGateway(queue_budget_bytes=QUEUE_BUDGET_BYTES)

    reset_count = 1 if quick else 5
    cross_pairs = 1 if quick else 3
    timeout_per_batch = 1 if quick else 2
    duplicate_per_batch = 4 if quick else 3
    stale_repeats = 2 if quick else 3
    batch_size = max(20, (count + reset_count) // (reset_count + 1))

    final_handles: dict[str, RequestHandle] = {}
    cross_rejections: list[str] = []
    reset_recoveries: list[float] = []
    director_errors: list[str] = []
    duplicate_wire_responses = 0
    late_injections = 0

    started = time.perf_counter()
    batch_starts = list(range(0, count, batch_size))
    for batch_index, start in enumerate(batch_starts):
        batch_commands = commands[start : start + batch_size]
        handles = [gateway.submit(command) for command in batch_commands]
        for command, handle in zip(batch_commands, handles):
            final_handles[command.command_id] = handle
        rng.shuffle(handles)

        deferred_originals: set[int] = set()
        fenced: list[RequestHandle] = []
        if batch_index < reset_count:
            fenced = handles[:2]
            deferred_originals.update(id(handle) for handle in fenced)

        timeout_candidates = [
            handle for handle in handles if id(handle) not in deferred_originals
        ]
        rng.shuffle(timeout_candidates)
        timeout_handles = timeout_candidates[:timeout_per_batch]
        deferred_originals.update(id(handle) for handle in timeout_handles)

        if batch_index < cross_pairs:
            cross_candidates = [
                handle
                for handle in handles
                if id(handle) not in deferred_originals
            ]
            if len(cross_candidates) >= 2:
                first, second = cross_candidates[:2]
                first_response = gateway.response_for(first.attempt)
                second_response = gateway.response_for(second.attempt)
                cross_response = replace(
                    first_response,
                    target_id=second.attempt.target_id,
                    request_digest=second.attempt.request_digest,
                )
                decision = gateway.handle_response(cross_response)
                cross_rejections.append(decision.outcome)
                if decision.outcome != "mismatch_rejected":
                    director_errors.append(
                        f"cross response accepted: {decision.outcome}"
                    )

        duplicate_candidates = [
            handle for handle in handles if id(handle) not in deferred_originals
        ]
        rng.shuffle(duplicate_candidates)
        duplicate_handles = duplicate_candidates[:duplicate_per_batch]

        normal_items: list[tuple[ManagementResponse, float]] = []
        for handle in handles:
            if id(handle) in deferred_originals:
                continue
            normal_items.append(
                (
                    gateway.response_for(handle.attempt),
                    rng.uniform(*RESPONSE_DELAY_RANGE),
                )
            )
        normal_decisions = dispatch_items(gateway, normal_items, workers=16)
        for decision in normal_decisions:
            if decision.outcome != "committed":
                director_errors.append(
                    f"normal response {decision.outcome}: {decision.reason}"
                )

        for handle in duplicate_handles:
            duplicate_decision = gateway.handle_response(
                gateway.response_for(handle.attempt)
            )
            duplicate_wire_responses += 1
            if duplicate_decision.outcome != "duplicate_absorbed":
                director_errors.append(
                    f"duplicate response outcome {duplicate_decision.outcome}"
                )

        for handle in timeout_handles:
            if not gateway.timeout_attempt(handle):
                director_errors.append("timeout attempt was not pending")
            original_response = gateway.response_for(handle.attempt)
            late_decision = gateway.handle_response(original_response)
            late_injections += 1
            if late_decision.outcome != "late_rejected":
                director_errors.append(
                    f"timeout late response {late_decision.outcome}"
                )
        retry_source = list(timeout_handles)

        if batch_index < reset_count:
            recovery_started = time.perf_counter()
            reset_result = gateway.reset_controller(recovery_delay_s=0.001)
            probe_command = CommandRequest(
                f"recovery-probe-{batch_index:02d}",
                TEMPERATURE,
                f"recovery-probe-{batch_index:02d}",
                70 + batch_index,
                idempotency_key=f"recovery-probe-{batch_index:02d}",
            )
            probe_handle = gateway.submit(probe_command)
            probe_decision = gateway.handle_response(
                gateway.response_for(probe_handle.attempt)
            )
            probe_handle.wait(1.0)
            reset_recoveries.append(time.perf_counter() - recovery_started)
            expected[probe_command.command_id] = (
                probe_command.kind,
                probe_command.target_id,
                probe_command.value,
            )
            if probe_decision.outcome != "committed" or not probe_handle.ok:
                director_errors.append("post-reset probe did not commit")
            assert reset_result.epoch == batch_index + 1

            stale_responses: list[ManagementResponse] = []
            for handle in fenced:
                stale_response = gateway.response_for(handle.attempt)
                stale_responses.extend([stale_response] * stale_repeats)
                retry_source.append(handle)
            stale_decisions = dispatch_items(
                gateway, [(response, 0.0) for response in stale_responses]
            )
            late_injections += len(stale_responses)
            for decision in stale_decisions:
                if decision.outcome != "late_rejected":
                    director_errors.append(
                        f"fenced late response {decision.outcome}"
                    )

        retry_items: list[tuple[ManagementResponse, float]] = []
        for handle in retry_source:
            retry_handle = gateway.retry(handle)
            final_handles[handle.attempt.request.command_id] = retry_handle
            retry_items.append(
                (
                    gateway.response_for(retry_handle.attempt),
                    rng.uniform(*RETRY_DELAY_RANGE),
                )
            )

        retry_decisions = dispatch_items(gateway, retry_items, workers=16)
        for decision in retry_decisions:
            if decision.outcome != "committed":
                director_errors.append(
                    f"retry response {decision.outcome}: {decision.reason}"
                )

    for handle in final_handles.values():
        handle.wait(5.0)

    elapsed = time.perf_counter() - started
    wrong = _audit_mismatches(gateway.store.audit, expected)
    metrics = gateway.metrics.snapshot()
    recovery_max = max(reset_recoveries, default=0.0)
    return {
        "count": count,
        "completed": sum(handle.ok for handle in final_handles.values()),
        "wrong": len(wrong),
        "audit_errors": len(wrong),
        "wrong_examples": wrong[:10],
        "elapsed_s": elapsed,
        "throughput_ops_s": count / elapsed if elapsed > 0 else 0.0,
        "memory_high_water_bytes": metrics["gauge.queued_bytes_high_water"],
        "duplicate_store_commits": gateway.store.duplicate_commit_rejected,
        "duplicate_wire_responses": duplicate_wire_responses,
        "mismatch_event_count": metrics["counter.mismatched_responses_detected"],
        "late_event_count": metrics["counter.late_terminal_responses_rejected"],
        "metrics": metrics,
        "director": {
            "reset_count": reset_count,
            "late_injections": late_injections,
            "cross_pairs": cross_pairs,
            "cross_rejections": cross_rejections,
            "reset_recoveries_s": reset_recoveries,
            "recovery_max_s": recovery_max,
            "errors": director_errors,
            "alive": True,
        },
    }


def build_report(quick: bool = False, seed: int = 72925) -> dict[str, Any]:
    curated_checks = run_curated_checks()
    baseline_count = 250 if quick else 1000
    chaos_count = 400 if quick else 1000
    baseline = run_baseline(seed, baseline_count)
    chaos = run_chaos(seed, chaos_count, quick=quick)

    baseline_tps = float(baseline["throughput_ops_s"])
    chaos_tps = float(chaos["throughput_ops_s"])
    primary_ratio = chaos_tps / baseline_tps if baseline_tps > 0 else 0.0
    round_errors: list[str] = []
    throughput_rounds = 3 if quick else 5
    throughput_sample_count = 500 if quick else 2000
    ratio_samples: list[float] = []
    baseline_tps_samples: list[float] = []
    chaos_tps_samples: list[float] = []
    for round_index in range(throughput_rounds):
        round_seed = seed + round_index * 101
        round_baseline = run_baseline(
            round_seed,
            throughput_sample_count,
            wave_count=2 if quick else 6,
        )
        round_chaos = run_chaos(
            round_seed, throughput_sample_count, quick=quick
        )
        round_baseline_tps = float(round_baseline["throughput_ops_s"])
        round_chaos_tps = float(round_chaos["throughput_ops_s"])
        baseline_tps_samples.append(round_baseline_tps)
        chaos_tps_samples.append(round_chaos_tps)
        ratio_samples.append(
            round_chaos_tps / round_baseline_tps
            if round_baseline_tps > 0
            else 0.0
        )
        if round_baseline["wrong"] != 0 or round_chaos["wrong"] != 0:
            round_errors.append(f"round {round_index}: wrong commits")
        if round_chaos["director"]["errors"]:
            round_errors.append(
                f"round {round_index}: {round_chaos['director']['errors']}"
            )

    ratio = float(statistics.median(ratio_samples))
    median_baseline_tps = float(statistics.median(baseline_tps_samples))
    median_chaos_tps = float(statistics.median(chaos_tps_samples))
    recovery_max = float(chaos["director"]["recovery_max_s"])
    memory_high = max(
        int(baseline["memory_high_water_bytes"]),
        int(chaos["memory_high_water_bytes"]),
    )

    runtime_checks = [
        CheckResult(
            "baseline: all legal commands complete correctly",
            baseline["completed"] == baseline["count"] and baseline["wrong"] == 0,
            f"{baseline['completed']}/{baseline['count']} in "
            f"{baseline['elapsed_s']:.3f}s ({baseline_tps:.1f} ops/s)",
        ),
        CheckResult(
            "chaos: all interleaved commands bind correct request instances",
            chaos["completed"] == chaos["count"] and chaos["wrong"] == 0
            and not chaos["director"]["errors"],
            f"{chaos['completed']}/{chaos['count']}, wrong={chaos['wrong']}, "
            f"audit_errors={chaos['audit_errors']}",
        ),
        CheckResult(
            "zero duplicate submissions/commits",
            chaos["duplicate_store_commits"] == 0 and chaos["wrong"] == 0,
            "duplicate_store_commits="
            f"{chaos['duplicate_store_commits']}, duplicate_wire_responses="
            f"{chaos['duplicate_wire_responses']}",
        ),
        CheckResult(
            "fault injection: mismatched and late responses are rejected",
            chaos["mismatch_event_count"] > 0
            and chaos["late_event_count"] > 0
            and chaos["director"]["cross_pairs"] > 0
            and not chaos["director"]["errors"],
            repr(
                {
                    "mismatch_events": chaos["mismatch_event_count"],
                    "late_events": chaos["late_event_count"],
                    "cross_pairs": chaos["director"]["cross_pairs"],
                    "late_reset_batches": chaos["director"]["reset_count"],
                    "director_errors": chaos["director"]["errors"],
                }
            ),
        ),
        CheckResult(
            "reset recovery <= 5s",
            recovery_max <= RECOVERY_LIMIT_S,
            f"max_probe_recovery={recovery_max:.4f}s; "
            f"samples={[round(value, 4) for value in chaos['director']['reset_recoveries_s']]}",
        ),
        CheckResult(
            "legitimate throughput >= 85% baseline",
            ratio >= THROUGHPUT_FLOOR and not round_errors,
            f"median baseline={median_baseline_tps:.1f} ops/s, "
            f"median chaos={median_chaos_tps:.1f} ops/s, "
            f"median ratio={ratio:.3f} over {throughput_rounds} rounds; "
            f"sample_count={throughput_sample_count}; primary 1000/quick run "
            f"ratio={primary_ratio:.3f}; samples="
            f"{[round(value, 3) for value in ratio_samples]}",
        ),
        CheckResult(
            "queued memory stays under fixed byte cap",
            memory_high <= QUEUE_BUDGET_BYTES,
            f"high_water={memory_high} bytes, cap={QUEUE_BUDGET_BYTES} bytes",
        ),
    ]
    checks = curated_checks + runtime_checks
    passed = all(check.ok for check in checks)
    return {
        "task": "nvme-mi-command-interleave-validator",
        "seed": seed,
        "quick": quick,
        "gates": {
            "throughput_floor": THROUGHPUT_FLOOR,
            "recovery_limit_s": RECOVERY_LIMIT_S,
            "queue_budget_bytes": QUEUE_BUDGET_BYTES,
        },
        "passed": passed,
        "checks": [check.as_dict() for check in checks],
        "throughput": {
            "baseline_ops_s": baseline_tps,
            "chaos_ops_s": chaos_tps,
            "ratio": ratio,
            "primary_ratio": primary_ratio,
            "median_baseline_ops_s": median_baseline_tps,
            "median_chaos_ops_s": median_chaos_tps,
            "ratio_samples": ratio_samples,
            "baseline_ops_s_samples": baseline_tps_samples,
            "chaos_ops_s_samples": chaos_tps_samples,
            "rounds": throughput_rounds,
            "sample_count": throughput_sample_count,
            "round_errors": round_errors,
        },
        "recovery": {
            "max_probe_recovery_s": recovery_max,
            "samples_s": chaos["director"]["reset_recoveries_s"],
        },
        "memory": {
            "queue_budget_bytes": QUEUE_BUDGET_BYTES,
            "high_water_bytes": memory_high,
            "baseline_high_water_bytes": baseline["memory_high_water_bytes"],
            "chaos_high_water_bytes": chaos["memory_high_water_bytes"],
        },
        "baseline": {
            key: value
            for key, value in baseline.items()
            if key not in {"metrics", "wrong_examples"}
        },
        "chaos": {
            key: value
            for key, value in chaos.items()
            if key not in {"metrics", "wrong_examples"}
        },
    }


def run_acceptance(quick: bool = False, seed: int = 72925) -> dict[str, Any]:
    return build_report(quick=quick, seed=seed)
