from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from .bounded import BoundedMap, BoundedQueue, BoundedRing, MemoryBudget
from .config import ReclaimConfig
from .errors import (
    CapacityExceeded,
    CrossGenerationAttribution,
    InvariantViolation,
    PageBusyError,
    ProtectedOOMDenied,
)
from .ledger import ReclaimLedger
from .models import (
    AlertEvent,
    CgroupGeneration,
    MembershipObservation,
    OCCUPIED_PAGE_STATES,
    OperationState,
    PageKind,
    PageMigration,
    PageRecord,
    PageState,
    PressureSnapshot,
    PressureState,
    ProcessRecord,
    ProcessState,
    ReclaimOperation,
    ReclaimRequest,
    TIER_RECLAIM_ORDER,
    PAGE_KIND_RECLAIM_ORDER,
    Tier,
    GenerationStatus,
    MigrationState,
    WritebackObservation,
)


@dataclass(slots=True)
class HotReloadPlan:
    at_time: float
    config_version: int
    cgroup_ids: list[str]
    old_tokens: list[str]
    new_generations: list[CgroupGeneration]
    new_tokens_by_cgroup: dict[str, str]


class MemoryReclaimController:
    """Thread-safe deterministic node model and reclaim handoff coordinator."""

    def __init__(self, config: ReclaimConfig | None = None, budget: MemoryBudget | None = None):
        self.config = config or ReclaimConfig()
        self.config.validate()
        self.lock = threading.RLock()
        self.budget = budget or MemoryBudget(self.config.max_metadata_bytes)

        self.generations = BoundedMap(
            "cgroup_generations", self.config.max_cgroup_generations, self.budget
        )
        self.processes = BoundedMap("processes", self.config.max_processes, self.budget)
        self.pages = BoundedMap("pages", self.config.max_pages, self.budget)
        self.requests = BoundedMap(
            "reclaim_requests", self.config.max_queued_requests, self.budget
        )
        self.operations = BoundedMap(
            "reclaim_operations", self.config.max_operations, self.budget
        )
        self.migrations = BoundedMap(
            "page_migrations", self.config.max_migrations, self.budget
        )
        self.request_queue = BoundedQueue(
            "reclaim_request_queue", self.config.max_queued_requests, self.budget
        )
        self.writeback_queue = BoundedQueue(
            "writeback_ids", self.config.max_writeback_in_flight, self.budget
        )

        self.ledger = ReclaimLedger(self.config, self.budget)
        self.event_log = BoundedRing(self.config.max_event_log)
        self.alerts = BoundedRing(self.config.max_event_log)
        self.pressure_history = BoundedRing(self.config.max_event_log)

        self.cgroup_tokens: dict[str, list[str]] = {}
        self.metrics: dict[str, int] = {}
        self.now = 0.0
        self.tick_count = 0
        self._sequence = 0
        self.swap_total_pages = self.config.swap_total_pages
        self.swap_used_pages = 0
        self.unreclaimable_pages = 0
        self.unreclaimable_bytes = 0
        self.state = PressureState.NORMAL
        self.incident_started_at: float | None = None
        self.pressure_started_at: float | None = None
        self.recovery_time_s: float | None = None
        self.unreclaimable_pressure = False
        self.last_snapshot: PressureSnapshot | None = None

    def _next_id(self, prefix: str) -> str:
        self._sequence += 1
        return f"{prefix}-{self._sequence:06d}"

    def _metric(self, name: str, increment: int = 1) -> None:
        self.metrics[name] = self.metrics.get(name, 0) + increment

    def record_event(self, event_type: str, **payload: Any) -> dict[str, Any]:
        event = {"time": self.now, "tick": self.tick_count, "type": event_type, **payload}
        self.event_log.append(event)
        return event

    def add_alert(
        self,
        kind: str,
        severity: str,
        message: str,
        *,
        cgroup_id: str | None = None,
        token: str | None = None,
        count: int = 1,
    ) -> AlertEvent:
        alert = AlertEvent(
            alert_id=self._next_id("alert"),
            time=self.now,
            kind=kind,
            severity=severity,
            message=message,
            cgroup_id=cgroup_id,
            token=token,
            count=count,
        )
        self.alerts.append(alert)
        self._metric(f"alerts_{kind}")
        return alert

    def metadata_usage(self) -> dict[str, Any]:
        return {
            "limit_bytes": self.budget.limit_bytes,
            "used_bytes": self.budget.used_bytes,
            "peak_bytes": self.budget.peak_bytes,
            "generations": len(self.generations),
            "processes": len(self.processes),
            "pages": len(self.pages),
            "requests": len(self.requests),
            "operations": len(self.operations),
            "migrations": len(self.migrations),
            "request_queue": len(self.request_queue),
            "writeback_queue": len(self.writeback_queue),
            "event_log": len(self.event_log),
            "alerts": len(self.alerts),
            "pressure_history": len(self.pressure_history),
        }

    # ---------- topology and generation handoff ----------

    def add_cgroup(
        self,
        cgroup_id: str,
        tier: Tier | str,
        *,
        epoch: int = 1,
        protected: bool = False,
        parent: str | None = None,
        limit_pages: int | None = None,
        config_version: int = 1,
        created_at: float | None = None,
    ) -> CgroupGeneration:
        tier = Tier(tier)
        token = f"{cgroup_id}#gen-{epoch}"
        if token in self.generations:
            raise InvariantViolation(f"duplicate generation token: {token}")
        generation = CgroupGeneration(
            cgroup_id=cgroup_id,
            epoch=epoch,
            token=token,
            tier=tier,
            protected=protected,
            parent=parent,
            limit_pages=limit_pages,
            config_version=config_version,
            created_at=self.now if created_at is None else created_at,
        )
        self.generations.put(token, generation)
        self.cgroup_tokens.setdefault(cgroup_id, []).append(token)
        return generation

    def latest_token(self, cgroup_id: str) -> str:
        tokens = self.cgroup_tokens.get(cgroup_id)
        if not tokens:
            raise KeyError(f"unknown cgroup: {cgroup_id}")
        return tokens[-1]

    def begin_config_reload(
        self,
        cgroup_ids: list[str],
        *,
        at_time: float | None = None,
        config_version: int = 2,
    ) -> HotReloadPlan:
        with self.lock:
            if at_time is not None:
                self.now = float(at_time)
            old_tokens: list[str] = []
            new_generations: list[CgroupGeneration] = []
            new_tokens: dict[str, str] = {}
            for cgroup_id in cgroup_ids:
                old_token = self.latest_token(cgroup_id)
                old = self.generations[old_token]
                old.status = GenerationStatus.DRAINING
                old_tokens.append(old_token)
                next_epoch = max(item.epoch for item in self.generations.values()
                                 if item.cgroup_id == cgroup_id) + 1
                new = self.add_cgroup(
                    cgroup_id,
                    old.tier,
                    epoch=next_epoch,
                    protected=old.protected,
                    parent=old.parent,
                    limit_pages=old.limit_pages,
                    config_version=config_version,
                    created_at=self.now,
                )
                new_generations.append(new)
                new_tokens[cgroup_id] = new.token
            self._metric("config_reloads")
            self.record_event(
                "config_generation_reload",
                config_version=config_version,
                old_tokens=old_tokens,
                new_tokens=new_tokens,
            )
            return HotReloadPlan(
                at_time=self.now,
                config_version=config_version,
                cgroup_ids=list(cgroup_ids),
                old_tokens=old_tokens,
                new_generations=new_generations,
                new_tokens_by_cgroup=new_tokens,
            )

    def add_process(
        self,
        pid: int,
        name: str,
        cgroup_id: str,
        token: str,
    ) -> ProcessRecord:
        with self.lock:
            if pid in self.processes:
                raise InvariantViolation(f"duplicate process pid: {pid}")
            generation = self.generations.get(token)
            if generation is None:
                raise KeyError(f"unknown generation token: {token}")
            if generation.cgroup_id != cgroup_id:
                raise CrossGenerationAttribution(
                    f"process {pid} cgroup {cgroup_id} does not match token {token}"
                )
            process = ProcessRecord(
                pid=pid,
                name=name,
                cgroup_id=cgroup_id,
                token=token,
                tier=generation.tier,
                protected=generation.protected,
            )
            self.processes.put(pid, process)
            generation.process_count += 1
            return process

    def retire_generation_handoff(
        self,
        old_token: str,
        new_token: str,
    ) -> dict[str, Any]:
        """Move terminal or unreclaimable residual ownership to the active generation.

        In-flight reclaim/migration pages are not moved. Callers must drain those
        operations first; otherwise the old generation remains DRAINING.
        """
        with self.lock:
            old = self.generations.get(old_token)
            new = self.generations.get(new_token)
            if old is None or new is None:
                raise KeyError("generation handoff retirement references missing generation")
            if new.status != GenerationStatus.ACTIVE:
                raise InvariantViolation(f"target generation {new_token} is not active")
            if old_token == new_token:
                raise InvariantViolation("cannot retire a generation onto itself")

            pending_pages: list[int] = []
            transferred_pages = 0
            for page in self.pages.values():
                if page.owner_token != old_token or page.state == PageState.RECLAIMED:
                    continue
                if page.state in {
                    PageState.MIGRATING,
                    PageState.WRITING_BACK,
                    PageState.RECLAIM_QUEUED,
                }:
                    pending_pages.append(page.page_id)
                    continue
                page.owner_token = new.token
                page.owner_cgroup_id = new.cgroup_id
                old.resident_pages = max(0, old.resident_pages - 1)
                new.resident_pages += 1
                transferred_pages += 1

            active_processes = [
                process.pid
                for process in self.processes.values()
                if process.token == old_token and process.state == ProcessState.ACTIVE
            ]
            if active_processes:
                raise InvariantViolation(
                    f"old generation {old_token} still has active processes: {active_processes}"
                )
            if not pending_pages:
                old.status = GenerationStatus.RETIRED
                self._metric("cgroup_generations_retired")
                self.record_event(
                    "cgroup_generation_retired",
                    old_token=old_token,
                    new_token=new_token,
                    transferred_pages=transferred_pages,
                )
            return {
                "old_token": old_token,
                "new_token": new_token,
                "transferred_pages": transferred_pages,
                "pending_pages": pending_pages,
                "retired": not pending_pages,
            }

    def add_page(
        self,
        page_id: int,
        kind: PageKind | str,
        cgroup_id: str,
        token: str,
        *,
        owner_pid: int | None = None,
        dirty: bool = False,
        checksum: int | None = None,
        pinned_reason: str | None = None,
    ) -> PageRecord:
        kind = PageKind(kind)
        with self.lock:
            if page_id in self.pages:
                raise InvariantViolation(f"duplicate page id: {page_id}")
            generation = self.generations.get(token)
            if generation is None:
                raise KeyError(f"unknown generation token: {token}")
            if generation.cgroup_id != cgroup_id:
                raise CrossGenerationAttribution(
                    f"page {page_id} cgroup {cgroup_id} does not match token {token}"
                )
            if checksum is None:
                checksum = (page_id * 1103515245 + 12345) & 0xFFFFFFFF
            page = PageRecord(
                page_id=page_id,
                kind=kind,
                owner_cgroup_id=cgroup_id,
                owner_token=token,
                bytes=self.config.page_size_bytes,
                owner_pid=owner_pid,
                dirty=dirty,
                checksum=checksum,
                pinned_reason=pinned_reason,
                state=PageState.RESIDENT,
            )
            self.pages.put(page_id, page)
            generation.resident_pages += 1
            return page

    def move_process(self, pid: int, target_token: str, *, at_time: float | None = None) -> tuple[ProcessRecord, bool]:
        """Atomically move a process to one authoritative generation."""
        with self.lock:
            if at_time is not None:
                self.now = float(at_time)
            process = self.processes.get(pid)
            if process is None:
                raise KeyError(f"unknown process pid: {pid}")
            target = self.generations.get(target_token)
            if target is None:
                raise KeyError(f"unknown target generation: {target_token}")
            if target.status != GenerationStatus.ACTIVE:
                raise InvariantViolation(
                    f"target generation {target_token} is {target.status.value}, not active"
                )
            if process.token == target_token and process.cgroup_id == target.cgroup_id:
                return process, False

            source = self.generations.get(process.token)
            old_token = process.token
            if source is not None:
                source.process_count = max(0, source.process_count - 1)

            process.cgroup_id = target.cgroup_id
            process.token = target.token
            process.tier = target.tier
            process.protected = target.protected
            process.state = ProcessState.ACTIVE
            process.moved_at = self.now
            process.handoff_count += 1
            target.process_count += 1
            self._metric("process_generation_handoffs")
            self.record_event(
                "process_generation_committed",
                pid=pid,
                old_token=old_token,
                new_token=target.token,
            )
            return process, True

    def reconcile_membership(self, observations: list[MembershipObservation]) -> dict[str, Any]:
        """Fence stale cgroupfs/accounting observations without dual ownership."""
        result = {"valid": 0, "stale": 0, "unknown": 0, "corrections": []}
        with self.lock:
            for observation in observations:
                process = self.processes.get(observation.pid)
                if process is None:
                    result["unknown"] += 1
                    self._metric("unknown_membership_observations")
                    self.record_event(
                        "unknown_membership_observation",
                        pid=observation.pid,
                        cgroup_id=observation.cgroup_id,
                        token=observation.token,
                        source=observation.source,
                    )
                    continue
                if (
                    process.token == observation.token
                    and process.cgroup_id == observation.cgroup_id
                ):
                    result["valid"] += 1
                    continue
                result["stale"] += 1
                self.ledger.record_stale_membership(
                    observation.pid, process.token, observation.token
                )
                result["corrections"].append(
                    {
                        "pid": observation.pid,
                        "authoritative_cgroup_id": process.cgroup_id,
                        "authoritative_token": process.token,
                        "observed_cgroup_id": observation.cgroup_id,
                        "observed_token": observation.token,
                    }
                )
                self.add_alert(
                    "stale_membership",
                    "warning",
                    f"pid {observation.pid} still reported by old generation "
                    f"{observation.token}; fenced to {process.token}",
                    cgroup_id=process.cgroup_id,
                    token=process.token,
                )
        return result

    # ---------- page migration with one committed authority ----------

    def start_page_migration(
        self,
        page_id: int,
        target_token: str,
        *,
        fault_checksum: bool = False,
    ) -> PageMigration:
        with self.lock:
            page = self.pages.get(page_id)
            if page is None:
                raise KeyError(f"unknown page: {page_id}")
            if page.state != PageState.RESIDENT:
                raise PageBusyError(
                    f"page {page_id} state {page.state.value} cannot migrate"
                )
            target = self.generations.get(target_token)
            if target is None:
                raise KeyError(f"unknown target generation: {target_token}")
            if target.status != GenerationStatus.ACTIVE:
                raise InvariantViolation(
                    f"target generation {target_token} is {target.status.value}"
                )
            source = self.generations.get(page.owner_token)
            if source is None:
                raise InvariantViolation(f"missing owner generation {page.owner_token}")
            if page.owner_token == target_token:
                raise InvariantViolation(f"page {page_id} already owned by {target_token}")

            migration = PageMigration(
                migration_id=self._next_id("mig"),
                page_id=page_id,
                source_cgroup_id=page.owner_cgroup_id,
                source_token=page.owner_token,
                target_cgroup_id=target.cgroup_id,
                target_token=target.token,
                state=MigrationState.PENDING_COPY,
                created_at=self.now,
                fault_checksum=fault_checksum,
            )
            self.migrations.put(migration.migration_id, migration)
            page.state = PageState.MIGRATING
            page.migration_id = migration.migration_id
            self._metric("page_migrations_started")
            return migration

    def copy_page_migration(self, migration_id: str) -> PageMigration:
        with self.lock:
            migration = self.migrations[migration_id]
            if migration.state != MigrationState.PENDING_COPY:
                raise InvariantViolation(
                    f"migration {migration_id} state {migration.state.value}"
                )
            page = self.pages[migration.page_id]
            migration.copied_bytes = page.bytes
            migration.target_checksum = page.checksum
            if migration.fault_checksum:
                migration.target_checksum = (page.checksum ^ 0xDEADBEEF) & 0xFFFFFFFF
            migration.state = MigrationState.COPIED
            return migration

    def verify_page_migration(self, migration_id: str) -> PageMigration:
        with self.lock:
            migration = self.migrations[migration_id]
            if migration.state != MigrationState.COPIED:
                raise InvariantViolation(
                    f"migration {migration_id} state {migration.state.value}"
                )
            page = self.pages[migration.page_id]
            if migration.target_checksum != page.checksum:
                migration.state = MigrationState.FAILED
                page.state = PageState.RESIDENT
                page.migration_id = None
                self._metric("page_migration_verification_failures")
                self.add_alert(
                    "migration_checksum_failed",
                    "critical",
                    f"migration {migration_id} page {page.page_id} checksum mismatch",
                    cgroup_id=migration.target_cgroup_id,
                    token=migration.target_token,
                )
                from .errors import MigrationVerificationFailed

                raise MigrationVerificationFailed(
                    f"migration {migration_id} checksum verification failed"
                )
            migration.state = MigrationState.VERIFIED
            return migration

    def commit_page_migration(self, migration_id: str) -> PageRecord:
        with self.lock:
            migration = self.migrations[migration_id]
            if migration.state != MigrationState.VERIFIED:
                raise InvariantViolation(
                    f"migration {migration_id} is not verified: {migration.state.value}"
                )
            page = self.pages[migration.page_id]
            if page.state != PageState.MIGRATING or page.migration_id != migration_id:
                raise InvariantViolation(
                    f"page {page.page_id} is not bound to migration {migration_id}"
                )
            source = self.generations[migration.source_token]
            target = self.generations[migration.target_token]

            page.owner_cgroup_id = migration.target_cgroup_id
            page.owner_token = migration.target_token
            page.state = PageState.RESIDENT
            page.migration_id = None
            source.resident_pages = max(0, source.resident_pages - 1)
            target.resident_pages += 1
            migration.state = MigrationState.COMMITTED
            migration.committed_at = self.now
            self._metric("page_migrations_committed")
            self.record_event(
                "page_migration_committed",
                migration_id=migration.migration_id,
                page_id=page.page_id,
                old_token=migration.source_token,
                new_token=migration.target_token,
            )
            return page

    def migrate_page_now(
        self,
        page_id: int,
        target_token: str,
        *,
        fault_checksum: bool = False,
    ) -> PageRecord:
        migration = self.start_page_migration(
            page_id, target_token, fault_checksum=fault_checksum
        )
        self.copy_page_migration(migration.migration_id)
        self.verify_page_migration(migration.migration_id)
        return self.commit_page_migration(migration.migration_id)

    def swap_free_pages(self) -> int:
        return max(0, self.swap_total_pages - self.swap_used_pages)

    def submit_reclaim_request(
        self,
        cgroup_id: str,
        token: str,
        requested_pages: int,
        *,
        request_id: str | None = None,
    ) -> ReclaimRequest:
        if requested_pages <= 0:
            raise ValueError("requested_pages must be positive")
        with self.lock:
            generation = self.generations.get(token)
            if generation is None:
                raise KeyError(f"unknown generation token: {token}")
            if generation.cgroup_id != cgroup_id:
                raise CrossGenerationAttribution(
                    f"reclaim request cgroup {cgroup_id} does not own token {token}"
                )
            if generation.status == GenerationStatus.RETIRED:
                raise InvariantViolation(f"generation {token} is retired")
            rid = request_id or self._next_id("req")
            existing = self.requests.get(rid)
            if existing is not None:
                return existing
            request = ReclaimRequest(
                request_id=rid,
                cgroup_id=cgroup_id,
                token=token,
                tier=generation.tier,
                requested_pages=requested_pages,
                created_at=self.now,
            )
            self.requests.put(rid, request)
            self.request_queue.push(request)
            self._metric("reclaim_requests_submitted")
            return request

    def schedule_reclaim(self, budget_pages: int | None = None) -> int:
        """Select globally ordered candidates but never cross generation ownership."""
        budget = self.config.max_reclaim_candidates_per_tick if budget_pages is None else budget_pages
        started = 0
        with self.lock:
            requests = self.request_queue.snapshot()
            candidates: list[tuple[tuple[int, int, int], ReclaimRequest, PageRecord]] = []
            seen_pages: set[int] = set()
            for request in requests:
                if self.requests.get(request.request_id) is None:
                    continue
                for page in self.pages.values():
                    if page.owner_token != request.token:
                        continue
                    if page.state != PageState.RESIDENT:
                        continue
                    if page.page_id in seen_pages:
                        continue
                    seen_pages.add(page.page_id)
                    rank = (
                        PAGE_KIND_RECLAIM_ORDER[page.kind],
                        TIER_RECLAIM_ORDER[request.tier],
                        page.page_id,
                    )
                    candidates.append((rank, request, page))

            candidates.sort(key=lambda item: item[0])
            for _, request, page in candidates:
                if started >= budget:
                    break
                operation = self._start_reclaim(request, page)
                if operation is not None:
                    started += 1
                    request.accepted_pages += 1

            for request in requests:
                if request.accepted_pages >= request.requested_pages:
                    self._complete_request(request)
                    continue
                has_resident_candidate = any(
                    page.owner_token == request.token and page.state == PageState.RESIDENT
                    for page in self.pages.values()
                )
                if not has_resident_candidate:
                    request.completed_pages = request.accepted_pages
                    self._complete_request(request)
            return started

    def _complete_request(self, request: ReclaimRequest) -> None:
        try:
            self.request_queue.remove(request)
        except ValueError:
            pass
        self._metric("reclaim_requests_completed")

    def _start_reclaim(self, request: ReclaimRequest, page: PageRecord) -> ReclaimOperation | None:
        if page.state != PageState.RESIDENT or page.owner_token != request.token:
            return None

        if page.kind in (PageKind.CLEAN_FILE, PageKind.SLAB_RECLAIMABLE):
            operation = ReclaimOperation(
                op_id=self._next_id("op"),
                request_id=request.request_id,
                page_id=page.page_id,
                cgroup_id=request.cgroup_id,
                token=request.token,
                kind=page.kind,
                bytes=page.bytes,
                created_at=self.now,
                state=OperationState.COMPLETED,
                completed_at=self.now,
                reason="clean_reclaim",
            )
            self.operations.put(operation.op_id, operation)
            self._free_page(page, operation)
            return operation

        if page.kind in (PageKind.DIRTY_FILE, PageKind.ANON):
            if page.kind == PageKind.ANON and self.swap_free_pages() <= 0:
                return self._classify_unreclaimable(
                    page, request, "anonymous_page_without_swap_capacity"
                )
            if len(self.writeback_queue) >= self.config.max_writeback_in_flight:
                self._metric("writeback_queue_backpressure")
                return None
            if page.kind == PageKind.ANON:
                self.swap_used_pages += 1
            operation_id = self._next_id("op")
            writeback_id = self._next_id("wb")
            operation = ReclaimOperation(
                op_id=operation_id,
                request_id=request.request_id,
                page_id=page.page_id,
                cgroup_id=request.cgroup_id,
                token=request.token,
                kind=page.kind,
                bytes=page.bytes,
                created_at=self.now,
                state=OperationState.WRITEBACK_PENDING,
                ready_at=self.now
                + self.config.writeback_latency_ticks * self.config.tick_seconds,
                writeback_id=writeback_id,
                reason="dirty_writeback" if page.kind == PageKind.DIRTY_FILE else "swap_writeback",
            )
            self.operations.put(operation.op_id, operation)
            self.writeback_queue.push(operation.op_id)
            page.state = PageState.WRITING_BACK
            page.writeback_id = operation.op_id
            page.dirty = True
            self._metric("writeback_started")
            return operation

        return self._classify_unreclaimable(
            page, request, page.pinned_reason or f"unreclaimable_{page.kind.value}"
        )

    def _classify_unreclaimable(
        self,
        page: PageRecord,
        request: ReclaimRequest,
        reason: str,
    ) -> ReclaimOperation:
        page.reclaim_attempts += 1
        page.state = PageState.UNRECLAIMABLE
        page.pinned_reason = reason
        self.unreclaimable_pages += 1
        self.unreclaimable_bytes += page.bytes
        operation = ReclaimOperation(
            op_id=self._next_id("op"),
            request_id=request.request_id,
            page_id=page.page_id,
            cgroup_id=request.cgroup_id,
            token=request.token,
            kind=page.kind,
            bytes=page.bytes,
            created_at=self.now,
            state=OperationState.UNRECLAIMABLE,
            completed_at=self.now,
            reason=reason,
        )
        self.operations.put(operation.op_id, operation)
        self.ledger.record_unreclaimable(page.page_id, request.token, reason, page.bytes)
        self.add_alert(
            "unreclaimable_memory",
            "warning",
            f"page {page.page_id} ({page.kind.value}) is not reclaimable: {reason}",
            cgroup_id=request.cgroup_id,
            token=request.token,
        )
        self._metric("unreclaimable_classified")
        return operation

    def _free_page(self, page: PageRecord, operation: ReclaimOperation) -> None:
        generation = self.generations.get(page.owner_token)
        page.state = PageState.RECLAIMED
        page.last_reclaim_id = operation.op_id
        page.writeback_id = None
        if generation is not None:
            generation.resident_pages = max(0, generation.resident_pages - 1)
        operation.state = OperationState.COMPLETED
        operation.completed_at = self.now
        self.ledger.charge_completed(operation)

    def complete_writeback(
        self,
        operation_id: str,
        *,
        success: bool = True,
        at_time: float | None = None,
    ) -> tuple[ReclaimOperation, bool]:
        with self.lock:
            if at_time is not None:
                self.now = float(at_time)
            operation = self.operations.get(operation_id)
            if operation is None:
                raise KeyError(f"unknown writeback operation: {operation_id}")
            if operation.state == OperationState.COMPLETED:
                self.ledger.record_duplicate_completion(operation)
                return operation, False
            if operation.state != OperationState.WRITEBACK_PENDING:
                raise InvariantViolation(
                    f"operation {operation_id} is not writeback pending: {operation.state.value}"
                )

            if not success:
                operation.attempts += 1
                if operation.attempts <= self.config.max_writeback_retries:
                    operation.ready_at = self.now + self.config.tick_seconds
                    self._metric("writeback_retry_scheduled")
                    return operation, False
                operation.state = OperationState.FAILED
                page = self.pages[operation.page_id]
                page.state = PageState.RESIDENT
                page.writeback_id = None
                self._remove_writeback_queue(operation.op_id)
                if operation.kind == PageKind.ANON:
                    self.swap_used_pages = max(0, self.swap_used_pages - 1)
                self._metric("writeback_failed_terminal")
                return operation, False

            operation.state = OperationState.COMPLETED
            operation.completed_at = self.now
            self._remove_writeback_queue(operation.op_id)
            page = self.pages[operation.page_id]
            if page.state != PageState.WRITING_BACK or page.writeback_id != operation.op_id:
                raise InvariantViolation(
                    f"page {page.page_id} writeback binding does not match {operation.op_id}"
                )
            self._free_page(page, operation)
            self._metric("writeback_completed")
            return operation, True

    def _remove_writeback_queue(self, operation_id: str) -> None:
        try:
            self.writeback_queue.remove(operation_id)
        except ValueError:
            pass

    def complete_due_writebacks(self) -> int:
        completed = 0
        with self.lock:
            due = [
                operation.op_id
                for operation in self.operations.values()
                if operation.state == OperationState.WRITEBACK_PENDING
                and operation.ready_at is not None
                and operation.ready_at <= self.now
            ]
        for operation_id in due:
            _, changed = self.complete_writeback(operation_id)
            if changed:
                completed += 1
        return completed

    def ingest_writeback_observation(self, observation: WritebackObservation) -> dict[str, Any]:
        with self.lock:
            operation = self.operations.get(observation.op_id)
            if operation is None:
                self._metric("unknown_writeback_observations")
                return {"accepted": False, "reason": "unknown_operation"}
            if operation.token != observation.token or operation.cgroup_id != observation.cgroup_id:
                self.ledger.record_cross_generation_report(
                    op_id=observation.op_id,
                    source_token=operation.token,
                    reported_token=observation.token,
                    cgroup_id=observation.cgroup_id,
                )
                self.add_alert(
                    "cross_generation_writeback",
                    "critical",
                    f"writeback {observation.op_id} owned by {operation.token} "
                    f"was reported to {observation.token}; billing rejected",
                    cgroup_id=observation.cgroup_id,
                    token=observation.token,
                )
                return {
                    "accepted": False,
                    "reason": "generation_mismatch",
                    "source_token": operation.token,
                    "reported_token": observation.token,
                }
            self._metric("matching_writeback_observations")
            return {"accepted": True, "reason": "generation_match"}

    # ---------- OOM protection and bounded unreclaimable pressure ----------

    def select_oom_victim(self) -> dict[str, Any] | None:
        with self.lock:
            candidates: list[tuple[int, int, str]] = []
            for process in self.processes.values():
                if process.state != ProcessState.ACTIVE or process.protected:
                    continue
                generation = self.generations.get(process.token)
                if generation is not None and generation.protected:
                    continue
                resident_bytes = sum(
                    page.bytes
                    for page in self.pages.values()
                    if page.owner_pid == process.pid and page.state in OCCUPIED_PAGE_STATES
                )
                candidates.append((resident_bytes, process.pid, process.name))
            if not candidates:
                return None
            candidates.sort(reverse=True)
            resident_bytes, pid, name = candidates[0]
            return {"pid": pid, "name": name, "resident_bytes": resident_bytes}

    def oom_decision(self) -> dict[str, Any]:
        victim = self.select_oom_victim()
        if victim is not None:
            return {"action": "kill_unprotected_process", "victim": victim}
        if self.unreclaimable_pages > 0:
            return {
                "action": "emit_unreclaimable_pressure_and_call_external_orchestrator",
                "protected_processes_skipped": self._protected_process_count(),
                "unreclaimable_pages": self.unreclaimable_pages,
                "unreclaimable_bytes": self.unreclaimable_bytes,
            }
        return {"action": "continue_reclaim"}

    def _protected_process_count(self) -> int:
        return sum(
            1
            for process in self.processes.values()
            if process.state == ProcessState.ACTIVE and process.protected
        )

    def kill_process(self, pid: int) -> ProcessRecord:
        with self.lock:
            process = self.processes.get(pid)
            if process is None:
                raise KeyError(f"unknown process pid: {pid}")
            generation = self.generations.get(process.token)
            if process.protected or (generation is not None and generation.protected):
                self._metric("protected_oom_kills_blocked")
                self.add_alert(
                    "protected_oom_blocked",
                    "critical",
                    f"OOM kill of protected process {pid} ({process.name}) was denied",
                    cgroup_id=process.cgroup_id,
                    token=process.token,
                )
                raise ProtectedOOMDenied(
                    f"protected process {pid} in {process.token} cannot be OOM killed"
                )
            process.state = ProcessState.KILLED
            if generation is not None:
                generation.process_count = max(0, generation.process_count - 1)
            for page in list(self.pages.values()):
                if page.owner_pid != pid or page.state not in {
                    PageState.RESIDENT,
                    PageState.UNRECLAIMABLE,
                }:
                    continue
                operation = ReclaimOperation(
                    op_id=self._next_id("op"),
                    request_id="oom-kill",
                    page_id=page.page_id,
                    cgroup_id=process.cgroup_id,
                    token=process.token,
                    kind=page.kind,
                    bytes=page.bytes,
                    created_at=self.now,
                    state=OperationState.COMPLETED,
                    completed_at=self.now,
                    reason="oom_process_release",
                )
                self.operations.put(operation.op_id, operation)
                self._free_page(page, operation)
            self._metric("unprotected_processes_killed")
            self.record_event("process_oom_killed", pid=pid, name=process.name)
            return process

    # ---------- deterministic time and pressure ----------

    def mark_incident_started(self, at_time: float = 0.0) -> None:
        self.incident_started_at = at_time
        self.now = at_time
        self.pressure_started_at = None
        self.recovery_time_s = None
        self.state = PressureState.SOFT

    def occupied_page_count(self) -> int:
        return sum(
            1 for page in self.pages.values() if page.state in OCCUPIED_PAGE_STATES
        )

    def occupied_bytes(self) -> int:
        return sum(
            page.bytes for page in self.pages.values() if page.state in OCCUPIED_PAGE_STATES
        )

    def update_pressure(self) -> PressureSnapshot:
        occupied_pages = self.occupied_page_count()
        total_pages = self.config.node_total_pages
        free_pages = max(0, total_pages - occupied_pages)
        ratio = occupied_pages / total_pages if total_pages else 1.0

        if (
            self.incident_started_at is not None
            and self.pressure_started_at is None
            and ratio >= self.config.pressure_high_ratio
        ):
            self.pressure_started_at = self.now

        if free_pages >= self.config.recovery_target_pages:
            if self.incident_started_at is not None and self.recovery_time_s is None:
                self.recovery_time_s = max(0.0, self.now - self.incident_started_at)
                self.record_event(
                    "pressure_recovered",
                    recovery_time_s=self.recovery_time_s,
                    free_pages=free_pages,
                )
                self.add_alert(
                    "pressure_recovered",
                    "info",
                    f"node recovered in {self.recovery_time_s:.3f}s; free={free_pages}",
                )
            self.state = PressureState.RECOVERED
        elif self.unreclaimable_pages > 0 and ratio >= self.config.pressure_high_ratio:
            self.state = PressureState.UNRECLAIMABLE_PRESSURE
        elif ratio >= self.config.pressure_critical_ratio:
            self.state = PressureState.HARD
        elif ratio >= self.config.pressure_high_ratio:
            self.state = PressureState.SOFT
        else:
            self.state = PressureState.NORMAL

        if self.unreclaimable_pages > 0:
            self.unreclaimable_pressure = True

        snapshot = PressureSnapshot(
            time=self.now,
            total_pages=total_pages,
            occupied_pages=occupied_pages,
            free_pages=free_pages,
            pressure_ratio=ratio,
            unreclaimable_pages=self.unreclaimable_pages,
            unreclaimable_bytes=self.unreclaimable_bytes,
            active_writeback=len(self.writeback_queue),
            queued_requests=len(self.request_queue),
            state=self.state,
        )
        self.last_snapshot = snapshot
        self.pressure_history.append(snapshot)
        return snapshot

    def tick(self, dt_seconds: float | None = None) -> PressureSnapshot:
        self.now += self.config.tick_seconds if dt_seconds is None else dt_seconds
        self.tick_count += 1
        self.complete_due_writebacks()
        self.schedule_reclaim()
        return self.update_pressure()

    def pressure_report(self) -> dict[str, Any]:
        snapshot = self.last_snapshot or self.update_pressure()
        return {
            "time": self.now,
            "tick": self.tick_count,
            "state": self.state.value,
            "recovery_time_s": self.recovery_time_s,
            "unreclaimable_pressure": self.unreclaimable_pressure,
            "snapshot": snapshot.to_dict(),
            "metadata": self.metadata_usage(),
            "metrics": dict(self.metrics),
            "ledger": self.ledger.snapshot(),
        }
