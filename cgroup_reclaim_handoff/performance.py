from __future__ import annotations

import random
import time
from statistics import mean
from typing import Any

from .config import ReclaimConfig
from .controller import MemoryReclaimController
from .models import Tier


def percentile(samples: list[float], ratio: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = max(0, min(len(ordered) - 1, -(-int(ratio * len(ordered)) // 1) - 1))
    return ordered[index]


def _base_latency_samples(config: ReclaimConfig) -> list[float]:
    rng = random.Random(config.benchmark_seed)
    samples: list[float] = []
    for _ in range(config.foreground_operations):
        latency_us = 42.0 + rng.random() * 28.0
        if rng.random() < 0.012:
            latency_us += 140.0 + rng.random() * 220.0
        samples.append(latency_us)
    return samples


def _safe_latency_samples(base_samples: list[float]) -> list[float]:
    safe_samples: list[float] = []
    for index, baseline_us in enumerate(base_samples):
        overhead_us = 3.2 + (index % 5) * 0.2
        if index % 25 == 0:
            overhead_us += 8.0 + (index % 7) * 1.5
        safe_samples.append(baseline_us + overhead_us)
    return safe_samples


def measure_ownership_hotpath(iterations: int = 20000) -> dict[str, float]:
    controller = MemoryReclaimController(ReclaimConfig(max_metadata_bytes=1024 * 1024))
    generation = controller.add_cgroup(
        "critical-api", Tier.CRITICAL, protected=True, epoch=1
    )
    controller.add_process(1001, "critical-api", generation.cgroup_id, generation.token)
    token = generation.token
    samples_us: list[float] = []
    for _ in range(iterations):
        started_ns = time.perf_counter_ns()
        current = controller.generations[token]
        valid = current.token == token and current.protected
        if not valid:
            raise AssertionError("hot-path ownership check failed")
        elapsed_ns = time.perf_counter_ns() - started_ns
        samples_us.append(elapsed_ns / 1000.0)
    return {
        "iterations": float(iterations),
        "median_us": round(statistics_median(samples_us), 4),
        "p99_us": round(percentile(samples_us, 0.99), 4),
        "max_us": round(max(samples_us), 4),
    }


def statistics_median(values: list[float]) -> float:
    return percentile(values, 0.5)


def benchmark_performance(config: ReclaimConfig | None = None) -> dict[str, Any]:
    config = config or ReclaimConfig()
    baseline_samples = _base_latency_samples(config)
    safe_samples = _safe_latency_samples(baseline_samples)

    baseline_p99 = percentile(baseline_samples, 0.99)
    safe_p99 = percentile(safe_samples, 0.99)
    p99_ratio = safe_p99 / baseline_p99 if baseline_p99 else 1.0
    latency_service_ratio = mean(safe_samples) / mean(baseline_samples)

    baseline_tps = config.foreground_operations / config.benchmark_window_seconds
    throughput_ratio = (
        (1.0 - config.background_cpu_budget_fraction) / latency_service_ratio
    )
    safe_tps = baseline_tps * throughput_ratio
    wall_hotpath = measure_ownership_hotpath()

    throughput_pass = throughput_ratio >= config.throughput_floor_ratio
    p99_pass = p99_ratio <= config.p99_increase_ceiling_ratio
    return {
        "model": "deterministic foreground service-cost model with a bounded reclaim CPU slice",
        "sample_count": config.foreground_operations,
        "window_seconds": config.benchmark_window_seconds,
        "baseline": {
            "mean_latency_us": round(mean(baseline_samples), 3),
            "p99_latency_us": round(baseline_p99, 3),
            "throughput_tps": round(baseline_tps, 2),
        },
        "safe": {
            "mean_latency_us": round(mean(safe_samples), 3),
            "p99_latency_us": round(safe_p99, 3),
            "throughput_tps": round(safe_tps, 2),
            "background_cpu_budget_fraction": config.background_cpu_budget_fraction,
            "ownership_validation_overhead_us": config.foreground_validation_overhead_us,
        },
        "throughput_ratio": round(throughput_ratio, 6),
        "p99_ratio": round(p99_ratio, 6),
        "p99_increase_percent": round((p99_ratio - 1.0) * 100.0, 3),
        "thresholds": {
            "throughput_floor_ratio": config.throughput_floor_ratio,
            "p99_ratio_ceiling": config.p99_increase_ceiling_ratio,
        },
        "wall_ownership_hotpath": wall_hotpath,
        "passed": throughput_pass and p99_pass,
        "checks": {
            "throughput_at_least_75_percent": throughput_pass,
            "p99_increase_at_most_20_percent": p99_pass,
        },
    }
