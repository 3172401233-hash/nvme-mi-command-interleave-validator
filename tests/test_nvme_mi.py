from __future__ import annotations

import random
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

from nvme_mi import (
    DEVICE_STATUS,
    TEMPERATURE,
    CommandRequest,
    IdempotencyConflict,
    NvmeMiGateway,
    QueueBudgetExceeded,
)
from nvme_mi.acceptance import QUEUE_BUDGET_BYTES, run_acceptance


class ExactBindingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.gateway = NvmeMiGateway()

    def test_interleaved_responses_bind_to_request_instances(self) -> None:
        commands = [
            CommandRequest("cpu", TEMPERATURE, "temp-cpu", 42),
            CommandRequest("ssd", TEMPERATURE, "temp-ssd", 57),
            CommandRequest("device", DEVICE_STATUS, "device-0", "DEGRADED"),
        ]
        handles = [self.gateway.submit(command) for command in commands]
        responses = [self.gateway.response_for(handle.attempt) for handle in handles]

        for index in (2, 0, 1):
            decision = self.gateway.handle_response(responses[index])
            self.assertEqual(decision.outcome, "committed")

        for handle in handles:
            self.assertTrue(handle.wait(1.0).ok)
        self.assertEqual(self.gateway.store.temperatures["temp-cpu"], 42)
        self.assertEqual(self.gateway.store.temperatures["temp-ssd"], 57)
        self.assertEqual(self.gateway.store.device_status["device-0"], "DEGRADED")

    def test_duplicate_response_commits_once(self) -> None:
        command = CommandRequest("dup", TEMPERATURE, "temp-dup", 9)
        handle = self.gateway.submit(command)
        response = self.gateway.response_for(handle.attempt)
        self.assertEqual(self.gateway.handle_response(response).outcome, "committed")
        self.assertEqual(
            self.gateway.handle_response(response).outcome,
            "duplicate_absorbed",
        )
        self.assertEqual(self.gateway.store.commit_count, 1)
        self.assertEqual(self.gateway.store.duplicate_commit_rejected, 0)
        self.assertEqual(
            self.gateway.metrics.counter("duplicate_responses_detected"), 1
        )

    def test_cross_wired_response_is_rejected_and_correct_response_succeeds(
        self,
    ) -> None:
        first = self.gateway.submit(
            CommandRequest("a", TEMPERATURE, "temp-a", 10)
        )
        second = self.gateway.submit(
            CommandRequest("b", TEMPERATURE, "temp-b", 20)
        )
        first_response = self.gateway.response_for(first.attempt)
        second_response = self.gateway.response_for(second.attempt)
        cross = replace(
            first_response,
            target_id=second.attempt.target_id,
            request_digest=second.attempt.request_digest,
        )
        decision = self.gateway.handle_response(cross)
        self.assertEqual(decision.outcome, "mismatch_rejected")
        self.assertIn("target_id", decision.mismatched_fields)

        self.assertEqual(
            self.gateway.handle_response(first_response).outcome, "committed"
        )
        self.assertEqual(
            self.gateway.handle_response(second_response).outcome, "committed"
        )
        self.assertEqual(first.wait(1.0).observation.value, 10)
        self.assertEqual(second.wait(1.0).observation.value, 20)


class ResetEpochTests(unittest.TestCase):
    def setUp(self) -> None:
        self.gateway = NvmeMiGateway()

    def test_reset_increments_epoch_and_fences_old_request(self) -> None:
        old = self.gateway.submit(
            CommandRequest("old", TEMPERATURE, "temp-old", 1)
        )
        result = self.gateway.reset_controller()
        self.assertEqual(result.epoch, 1)
        self.assertEqual(result.status, "controller_reset")
        self.assertEqual(result.fenced, 1)
        self.assertFalse(old.wait(1.0).ok)
        self.assertEqual(self.gateway.epoch, 1)
        self.assertEqual(
            self.gateway.metrics.counter("requests_fenced_by_reset"), 1
        )

    def test_old_response_after_reset_cannot_match_new_command(self) -> None:
        old = self.gateway.submit(
            CommandRequest("old", TEMPERATURE, "temp-old", 1)
        )
        old_response = self.gateway.response_for(old.attempt)
        self.gateway.reset_controller()
        late = self.gateway.handle_response(old_response)
        self.assertEqual(late.outcome, "late_rejected")
        self.assertEqual(late.reason, "late_after_fenced")

        new = self.gateway.submit(
            CommandRequest("new", TEMPERATURE, "temp-new", 2)
        )
        forged = replace(
            self.gateway.response_for(new.attempt),
            instance_id=old.attempt.instance_id,
            request_digest="f" * 16,
        )
        forged_decision = self.gateway.handle_response(forged)
        self.assertEqual(forged_decision.outcome, "mismatch_rejected")
        self.assertTrue(
            any("late_after_fenced" in reason for reason in forged_decision.reasons)
        )

        correct = self.gateway.handle_response(
            self.gateway.response_for(new.attempt)
        )
        self.assertEqual(correct.outcome, "committed")
        self.assertEqual(new.wait(1.0).observation.value, 2)
        self.assertNotIn("temp-old", self.gateway.store.temperatures)

    def test_reset_retry_uses_new_epoch_instance(self) -> None:
        old = self.gateway.submit(
            CommandRequest("retry-after-reset", TEMPERATURE, "temp-retry", 33)
        )
        self.gateway.reset_controller()
        retry = self.gateway.retry(old)
        self.assertEqual(retry.attempt.epoch, 1)
        self.assertNotEqual(retry.attempt.instance_id, old.attempt.instance_id)
        decision = self.gateway.handle_response(
            self.gateway.response_for(retry.attempt)
        )
        self.assertEqual(decision.outcome, "committed")
        self.assertEqual(retry.wait(1.0).observation.value, 33)
        self.assertEqual(self.gateway.store.commit_count, 1)


class TimeoutAndBudgetTests(unittest.TestCase):
    def test_timeout_retry_and_late_old_response_do_not_commit(self) -> None:
        gateway = NvmeMiGateway()
        first = gateway.submit(
            CommandRequest("timeout", TEMPERATURE, "temp-timeout", 77)
        )
        self.assertTrue(gateway.timeout_attempt(first))
        self.assertFalse(first.ok)
        old_response = gateway.response_for(first.attempt)
        self.assertEqual(
            gateway.handle_response(old_response).outcome, "late_rejected"
        )
        retry = gateway.retry(first)
        self.assertEqual(
            gateway.handle_response(gateway.response_for(retry.attempt)).outcome,
            "committed",
        )
        self.assertEqual(retry.wait(1.0).observation.value, 77)
        self.assertEqual(gateway.store.commit_count, 1)

    def test_queue_memory_budget_is_hard_limit(self) -> None:
        gateway = NvmeMiGateway(queue_budget_bytes=256)
        with self.assertRaises(QueueBudgetExceeded):
            gateway.submit(
                CommandRequest(
                    "large",
                    TEMPERATURE,
                    "temp-large",
                    "x" * 512,
                )
            )
        self.assertEqual(gateway.pending_count, 0)
        self.assertEqual(gateway.queued_bytes, 0)
        self.assertEqual(gateway.metrics.counter("queue_budget_rejections"), 1)

    def test_idempotent_key_single_flight(self) -> None:
        gateway = NvmeMiGateway()
        command = CommandRequest(
            "idem",
            TEMPERATURE,
            "temp-idem",
            5,
            idempotency_key="same-key",
        )
        first = gateway.submit(command)
        second = gateway.submit(command)
        self.assertIs(first, second)
        self.assertEqual(
            gateway.handle_response(gateway.response_for(first.attempt)).outcome,
            "committed",
        )
        self.assertIs(gateway.submit(command), first)
        conflicting = CommandRequest(
            "idem",
            TEMPERATURE,
            "temp-idem",
            6,
            idempotency_key="same-key",
        )
        with self.assertRaises(IdempotencyConflict):
            gateway.submit(conflicting)
        self.assertEqual(gateway.store.commit_count, 1)


class ConcurrentLoadTests(unittest.TestCase):
    def test_threaded_interleaving_has_zero_wrong_commits(self) -> None:
        gateway = NvmeMiGateway(queue_budget_bytes=QUEUE_BUDGET_BYTES)
        expected: dict[str, tuple[str, str, object]] = {}

        def run_one(index: int) -> tuple[CommandRequest, object]:
            if index % 2 == 0:
                kind = TEMPERATURE
                target = f"thread-temp-{index}"
                value = 30 + index % 60
            else:
                kind = DEVICE_STATUS
                target = f"thread-device-{index}"
                value = "DEGRADED" if index % 3 == 0 else "OK"
            command = CommandRequest(f"thread-{index}", kind, target, value)
            expected[command.command_id] = (kind, target, value)
            handle = gateway.submit(command)
            time.sleep(random.Random(index).random() * 0.002)
            decision = gateway.handle_response(gateway.response_for(handle.attempt))
            self.assertEqual(decision.outcome, "committed")
            self.assertTrue(handle.wait(2.0).ok)
            return command, handle

        with ThreadPoolExecutor(max_workers=32) as pool:
            list(pool.map(run_one, range(500)))

        self.assertEqual(gateway.store.commit_count, 500)
        self.assertEqual(gateway.metrics.counter("mismatched_responses_detected"), 0)
        for observation in gateway.store.audit:
            self.assertEqual(
                (observation.kind, observation.target_id, observation.value),
                expected[observation.command_id],
            )


class AcceptanceGateTests(unittest.TestCase):
    def test_quick_acceptance_report_passes_all_gates(self) -> None:
        report = run_acceptance(quick=True, seed=72925)
        failed = [check for check in report["checks"] if not check["ok"]]
        self.assertEqual(failed, [], msg=repr(failed))
        self.assertTrue(report["passed"])
        self.assertGreaterEqual(report["throughput"]["ratio"], 0.85)
        self.assertLessEqual(report["recovery"]["max_probe_recovery_s"], 5.0)
        self.assertLessEqual(
            report["memory"]["high_water_bytes"], 2 * 1024 * 1024
        )


if __name__ == "__main__":
    unittest.main()
