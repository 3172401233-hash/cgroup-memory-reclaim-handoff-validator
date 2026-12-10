from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ReclaimConfig:
    """Hard budgets and SLA thresholds for the deterministic validator."""

    page_size_bytes: int = 4096
    tick_seconds: float = 0.1
    incident_deadline_seconds: float = 10.0
    throughput_floor_ratio: float = 0.75
    p99_increase_ceiling_ratio: float = 1.20

    node_total_pages: int = 6144
    recovery_target_pages: int = 1536
    pressure_high_ratio: float = 0.90
    pressure_critical_ratio: float = 0.96

    max_queued_requests: int = 1024
    max_reclaim_candidates_per_tick: int = 128
    max_writeback_in_flight: int = 256
    max_writeback_retries: int = 1
    writeback_latency_ticks: int = 2

    process_handoff_batch: int = 32
    migration_batch_pages: int = 128
    max_unreclaimable_attempts: int = 1
    max_reclaim_ticks: int = 120

    max_cgroup_generations: int = 64
    max_processes: int = 4096
    max_pages: int = 12288
    max_migrations: int = 2048
    max_operations: int = 8192
    max_charge_keys: int = 12288
    max_event_log: int = 2000
    max_terminal_records: int = 512
    max_metadata_bytes: int = 64 * 1024 * 1024

    swap_total_pages: int = 1024
    foreground_operations: int = 20000
    benchmark_window_seconds: float = 10.0
    background_cpu_budget_fraction: float = 0.15
    foreground_validation_overhead_us: float = 4.0
    benchmark_seed: int = 76620

    def validate(self) -> None:
        positive_int = {
            "page_size_bytes": self.page_size_bytes,
            "node_total_pages": self.node_total_pages,
            "recovery_target_pages": self.recovery_target_pages,
            "max_queued_requests": self.max_queued_requests,
            "max_reclaim_candidates_per_tick": self.max_reclaim_candidates_per_tick,
            "max_writeback_in_flight": self.max_writeback_in_flight,
            "writeback_latency_ticks": self.writeback_latency_ticks,
            "max_cgroup_generations": self.max_cgroup_generations,
            "max_processes": self.max_processes,
            "max_pages": self.max_pages,
            "max_metadata_bytes": self.max_metadata_bytes,
        }
        for name, value in positive_int.items():
            if value <= 0:
                raise ValueError(f"{name} must be positive, got {value}")
        if not 0 < self.tick_seconds <= 1:
            raise ValueError("tick_seconds must be in (0, 1]")
        if not 0 < self.throughput_floor_ratio <= 1:
            raise ValueError("throughput_floor_ratio must be in (0, 1]")
        if self.p99_increase_ceiling_ratio < 1:
            raise ValueError("p99_increase_ceiling_ratio must be >= 1")
        if self.recovery_target_pages > self.node_total_pages:
            raise ValueError("recovery_target_pages cannot exceed node_total_pages")
        if self.max_unreclaimable_attempts < 1:
            raise ValueError("max_unreclaimable_attempts must be >= 1")
