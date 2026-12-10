from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class Tier(str, Enum):
    CRITICAL = "critical"
    BATCH = "batch"
    FILE_CACHE = "file_cache"
    SYSTEM = "system"


TIER_RECLAIM_ORDER = {
    Tier.FILE_CACHE: 0,
    Tier.BATCH: 1,
    Tier.CRITICAL: 2,
    Tier.SYSTEM: 3,
}


class GenerationStatus(str, Enum):
    ACTIVE = "active"
    DRAINING = "draining"
    RETIRED = "retired"


class ProcessState(str, Enum):
    ACTIVE = "active"
    HANDOFF = "handoff"
    KILLED = "killed"


class PageKind(str, Enum):
    CLEAN_FILE = "clean_file"
    DIRTY_FILE = "dirty_file"
    ANON = "anon"
    SLAB_RECLAIMABLE = "slab_reclaimable"
    PINNED = "pinned"


PAGE_KIND_RECLAIM_ORDER = {
    PageKind.CLEAN_FILE: 0,
    PageKind.SLAB_RECLAIMABLE: 1,
    PageKind.DIRTY_FILE: 2,
    PageKind.ANON: 3,
    PageKind.PINNED: 4,
}


class PageState(str, Enum):
    RESIDENT = "resident"
    RECLAIM_QUEUED = "reclaim_queued"
    WRITING_BACK = "writing_back"
    MIGRATING = "migrating"
    RECLAIMED = "reclaimed"
    UNRECLAIMABLE = "unreclaimable"


OCCUPIED_PAGE_STATES = {
    PageState.RESIDENT,
    PageState.RECLAIM_QUEUED,
    PageState.WRITING_BACK,
    PageState.MIGRATING,
    PageState.UNRECLAIMABLE,
}


class OperationState(str, Enum):
    QUEUED = "queued"
    WRITEBACK_PENDING = "writeback_pending"
    COMPLETED = "completed"
    FAILED = "failed"
    UNRECLAIMABLE = "unreclaimable"
    REJECTED = "rejected"


class MigrationState(str, Enum):
    PENDING_COPY = "pending_copy"
    COPIED = "copied"
    VERIFIED = "verified"
    COMMITTED = "committed"
    FAILED = "failed"


class PressureState(str, Enum):
    NORMAL = "normal"
    SOFT = "soft"
    HARD = "hard"
    RECOVERED = "recovered"
    UNRECLAIMABLE_PRESSURE = "unreclaimable_pressure"


@dataclass(slots=True)
class CgroupGeneration:
    cgroup_id: str
    epoch: int
    token: str
    tier: Tier
    protected: bool = False
    parent: str | None = None
    limit_pages: int | None = None
    status: GenerationStatus = GenerationStatus.ACTIVE
    config_version: int = 1
    created_at: float = 0.0
    process_count: int = 0
    resident_pages: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "cgroup_id": self.cgroup_id,
            "epoch": self.epoch,
            "token": self.token,
            "tier": self.tier.value,
            "protected": self.protected,
            "parent": self.parent,
            "limit_pages": self.limit_pages,
            "status": self.status.value,
            "config_version": self.config_version,
            "created_at": self.created_at,
            "process_count": self.process_count,
            "resident_pages": self.resident_pages,
        }


@dataclass(slots=True)
class ProcessRecord:
    pid: int
    name: str
    cgroup_id: str
    token: str
    tier: Tier
    protected: bool
    state: ProcessState = ProcessState.ACTIVE
    moved_at: float | None = None
    handoff_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "pid": self.pid,
            "name": self.name,
            "cgroup_id": self.cgroup_id,
            "token": self.token,
            "tier": self.tier.value,
            "protected": self.protected,
            "state": self.state.value,
            "moved_at": self.moved_at,
            "handoff_count": self.handoff_count,
        }


@dataclass(slots=True)
class PageRecord:
    page_id: int
    kind: PageKind
    owner_cgroup_id: str
    owner_token: str
    bytes: int = 4096
    owner_pid: int | None = None
    state: PageState = PageState.RESIDENT
    dirty: bool = False
    checksum: int = 0
    pinned_reason: str | None = None
    reclaim_attempts: int = 0
    writeback_id: str | None = None
    migration_id: str | None = None
    last_reclaim_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "page_id": self.page_id,
            "kind": self.kind.value,
            "owner_cgroup_id": self.owner_cgroup_id,
            "owner_token": self.owner_token,
            "bytes": self.bytes,
            "owner_pid": self.owner_pid,
            "state": self.state.value,
            "dirty": self.dirty,
            "checksum": self.checksum,
            "pinned_reason": self.pinned_reason,
            "reclaim_attempts": self.reclaim_attempts,
            "writeback_id": self.writeback_id,
            "migration_id": self.migration_id,
            "last_reclaim_id": self.last_reclaim_id,
        }


@dataclass(slots=True)
class ReclaimRequest:
    request_id: str
    cgroup_id: str
    token: str
    tier: Tier
    requested_pages: int
    created_at: float
    accepted_pages: int = 0
    completed_pages: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "cgroup_id": self.cgroup_id,
            "token": self.token,
            "tier": self.tier.value,
            "requested_pages": self.requested_pages,
            "created_at": self.created_at,
            "accepted_pages": self.accepted_pages,
            "completed_pages": self.completed_pages,
        }


@dataclass(slots=True)
class ReclaimOperation:
    op_id: str
    request_id: str
    page_id: int
    cgroup_id: str
    token: str
    kind: PageKind
    bytes: int
    created_at: float
    state: OperationState = OperationState.QUEUED
    ready_at: float | None = None
    completed_at: float | None = None
    writeback_id: str | None = None
    attempts: int = 0
    charged: bool = False
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "op_id": self.op_id,
            "request_id": self.request_id,
            "page_id": self.page_id,
            "cgroup_id": self.cgroup_id,
            "token": self.token,
            "kind": self.kind.value,
            "bytes": self.bytes,
            "created_at": self.created_at,
            "state": self.state.value,
            "ready_at": self.ready_at,
            "completed_at": self.completed_at,
            "writeback_id": self.writeback_id,
            "attempts": self.attempts,
            "charged": self.charged,
            "reason": self.reason,
        }


@dataclass(slots=True)
class PageMigration:
    migration_id: str
    page_id: int
    source_cgroup_id: str
    source_token: str
    target_cgroup_id: str
    target_token: str
    state: MigrationState = MigrationState.PENDING_COPY
    created_at: float = 0.0
    copied_bytes: int = 0
    target_checksum: int = 0
    committed_at: float | None = None
    fault_checksum: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "migration_id": self.migration_id,
            "page_id": self.page_id,
            "source_cgroup_id": self.source_cgroup_id,
            "source_token": self.source_token,
            "target_cgroup_id": self.target_cgroup_id,
            "target_token": self.target_token,
            "state": self.state.value,
            "created_at": self.created_at,
            "copied_bytes": self.copied_bytes,
            "target_checksum": self.target_checksum,
            "committed_at": self.committed_at,
            "fault_checksum": self.fault_checksum,
        }


@dataclass(slots=True)
class MembershipObservation:
    pid: int
    cgroup_id: str
    token: str
    observed_at: float
    source: str = "cgroupfs"


@dataclass(slots=True)
class WritebackObservation:
    op_id: str
    cgroup_id: str
    token: str
    observed_at: float
    pages: int = 1
    source: str = "writeback-monitor"


@dataclass(slots=True)
class PressureSnapshot:
    time: float
    total_pages: int
    occupied_pages: int
    free_pages: int
    pressure_ratio: float
    unreclaimable_pages: int
    unreclaimable_bytes: int
    active_writeback: int
    queued_requests: int
    state: PressureState

    def to_dict(self) -> dict[str, Any]:
        return {
            "time": self.time,
            "total_pages": self.total_pages,
            "occupied_pages": self.occupied_pages,
            "free_pages": self.free_pages,
            "pressure_ratio": round(self.pressure_ratio, 6),
            "unreclaimable_pages": self.unreclaimable_pages,
            "unreclaimable_bytes": self.unreclaimable_bytes,
            "active_writeback": self.active_writeback,
            "queued_requests": self.queued_requests,
            "state": self.state.value,
        }


@dataclass(slots=True)
class AlertEvent:
    alert_id: str
    time: float
    kind: str
    severity: str
    message: str
    cgroup_id: str | None = None
    token: str | None = None
    count: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "time": self.time,
            "kind": self.kind,
            "severity": self.severity,
            "message": self.message,
            "cgroup_id": self.cgroup_id,
            "token": self.token,
            "count": self.count,
        }


@dataclass(slots=True)
class GenerationAccounting:
    token: str
    reclaimed_pages: int = 0
    reclaimed_bytes: int = 0
    writeback_pages: int = 0
    writeback_bytes: int = 0
    unreclaimable_pages: int = 0
    cross_generation_reports: int = 0
    duplicate_completions_rejected: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "reclaimed_pages": self.reclaimed_pages,
            "reclaimed_bytes": self.reclaimed_bytes,
            "writeback_pages": self.writeback_pages,
            "writeback_bytes": self.writeback_bytes,
            "unreclaimable_pages": self.unreclaimable_pages,
            "cross_generation_reports": self.cross_generation_reports,
            "duplicate_completions_rejected": self.duplicate_completions_rejected,
        }
