"""Typed errors for the NVMe-MI command binding kernel."""

from __future__ import annotations


class NvmeMiError(Exception):
    """Base class for expected management-interface failures."""


class QueueBudgetExceeded(NvmeMiError):
    """The fixed queued-memory budget would be exceeded."""


class IdempotencyConflict(NvmeMiError):
    """An idempotency key was reused with a different request fingerprint."""


class RequestTimeoutError(NvmeMiError):
    """A request did not receive a terminal response before its deadline."""


class ControllerResetError(NvmeMiError):
    """A controller reset fenced an in-flight request epoch."""


class ResponseRejected(NvmeMiError):
    """A response failed the exact-instance binding checks."""

