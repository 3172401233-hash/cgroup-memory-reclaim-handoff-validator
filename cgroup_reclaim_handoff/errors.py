from __future__ import annotations


class ReclaimHandoffError(RuntimeError):
    """Base class for safety and protocol violations."""


class CapacityExceeded(ReclaimHandoffError):
    """A bounded queue, registry or metadata budget reached its hard limit."""


class InvariantViolation(ReclaimHandoffError):
    """A page, process or ledger failed a single-authority invariant."""


class PageBusyError(ReclaimHandoffError):
    """A page cannot migrate while reclaim or writeback owns it."""


class ProtectedOOMDenied(ReclaimHandoffError):
    """An OOM path attempted to terminate an OOM-protected service."""


class CrossGenerationAttribution(ReclaimHandoffError):
    """A writeback or reclaim event was attributed to the wrong generation."""


class MigrationVerificationFailed(ReclaimHandoffError):
    """The copied migration replica failed its deterministic checksum."""
