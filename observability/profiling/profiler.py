"""
profiler.py
-----------
Continuous performance profiler for long-running Python services.
Captures CPU flame-graph data via cProfile sampling, detects latency
anomalies using a sliding-window p99 estimator, and surfaces the top
hot functions in real time — without stopping the service.

This mirrors the "performance profiling and large-scale data analysis"
work described in the system design context.
"""

import cProfile
import io
import pstats
import statistics
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import structlog

log = structlog.get_logger(__name__)


@dataclass
class LatencySample:
    operation: str
    duration_ms: float
    timestamp: float = field(default_factory=time.time)
    metadata: Dict = field(default_factory=dict)


@dataclass
class LatencyStats:
    operation: str
    count: int
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    min_ms: float
    stddev_ms: float


class SlidingWindowLatencyTracker:
    """
    Tracks latency percentiles for named operations using a fixed-size
    sliding window. Thread-safe; designed for hot paths.

    Example::

        tracker = SlidingWindowLatencyTracker(window_size=10_000)

        with tracker.measure("upstream_call"):
            response = upstream.fetch(...)

        stats = tracker.stats("upstream_call")
        print(f"p99={stats.p99_ms:.1f}ms")
    """

    def __init__(self, window_size: int = 10_000):
        self._window = window_size
        self._samples: Dict[str, deque] = {}
        self._lock = threading.Lock()

    class _Timer:
        def __init__(self, tracker: "SlidingWindowLatencyTracker", op: str, meta: Dict):
            self._tracker = tracker
            self._op = op
            self._meta = meta
            self._start: Optional[float] = None

        def __enter__(self):
            self._start = time.perf_counter()
            return self

        def __exit__(self, *_):
            dur = (time.perf_counter() - self._start) * 1000
            self._tracker.record(self._op, dur, self._meta)

    def measure(self, operation: str, **meta) -> "_Timer":
        return self._Timer(self, operation, meta)

    def record(self, operation: str, duration_ms: float, metadata: Optional[Dict] = None) -> None:
        sample = LatencySample(operation=operation, duration_ms=duration_ms,
                               metadata=metadata or {})
        with self._lock:
            if operation not in self._samples:
                self._samples[operation] = deque(maxlen=self._window)
            self._samples[operation].append(sample)

    def stats(self, operation: str) -> Optional[LatencyStats]:
        with self._lock:
            window = self._samples.get(operation)
            if not window:
                return None
            values = [s.duration_ms for s in window]

        n = len(values)
        if n == 0:
            return None

        sorted_v = sorted(values)

        def percentile(p: float) -> float:
            idx = int(math.ceil(p / 100 * n)) - 1
            return sorted_v[max(0, min(idx, n - 1))]

        import math
        return LatencyStats(
            operation=operation,
            count=n,
            mean_ms=statistics.mean(values),
            p50_ms=percentile(50),
            p95_ms=percentile(95),
            p99_ms=percentile(99),
            max_ms=max(values),
            min_ms=min(values),
            stddev_ms=statistics.stdev(values) if n > 1 else 0.0,
        )

    def all_operations(self) -> List[str]:
        with self._lock:
            return list(self._samples.keys())

    def detect_anomalies(self, multiplier: float = 3.0) -> List[Dict]:
        """
        Return operations where recent p99 is > multiplier × historical mean.
        Uses the last 100 samples as "recent" vs all samples as baseline.
        """
        anomalies = []
        with self._lock:
            for op, window in self._samples.items():
                all_vals = [s.duration_ms for s in window]
                if len(all_vals) < 200:
                    continue
                baseline = statistics.mean(all_vals[:-100])
                recent = sorted(all_vals[-100:])
                p99_recent = recent[int(0.99 * len(recent))]
                if baseline > 0 and p99_recent > multiplier * baseline:
                    anomalies.append({
                        "operation": op,
                        "baseline_mean_ms": round(baseline, 2),
                        "recent_p99_ms": round(p99_recent, 2),
                        "ratio": round(p99_recent / baseline, 2),
                    })
        return anomalies


class ContinuousProfiler:
    """
    Runs cProfile in a background thread on a configurable cadence.
    Each profile snapshot captures the top N hottest functions, which are
    logged for flame-graph aggregation or stored for incident analysis.

    Example::

        profiler = ContinuousProfiler(sample_interval_s=60, top_n=20)
        profiler.start()
        # ... service runs ...
        report = profiler.latest_report()
        profiler.stop()
    """

    def __init__(self, sample_interval_s: int = 60, top_n: int = 20):
        self._interval = sample_interval_s
        self._top_n = top_n
        self._latest: Optional[List[Dict]] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True, name="profiler")
        self._thread.start()
        log.info("continuous profiler started", interval_s=self._interval)

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=10)

    def latest_report(self) -> Optional[List[Dict]]:
        with self._lock:
            return self._latest

    def _run(self) -> None:
        while not self._stop_event.wait(self._interval):
            try:
                report = self._capture()
                with self._lock:
                    self._latest = report
                log.debug("profile snapshot captured", top_functions=len(report))
            except Exception as exc:
                log.error("profiler error", error=str(exc))

    def _capture(self) -> List[Dict]:
        """Profile for 5 seconds and return the top-N functions by cumulative time."""
        profiler = cProfile.Profile()
        profiler.enable()
        time.sleep(5)
        profiler.disable()

        buf = io.StringIO()
        ps = pstats.Stats(profiler, stream=buf).sort_stats("cumulative")
        ps.print_stats(self._top_n)

        # Parse pstats text output into structured dicts
        lines = buf.getvalue().splitlines()
        results = []
        for line in lines:
            parts = line.split()
            if len(parts) >= 6 and parts[0].replace(".", "", 1).isdigit():
                try:
                    results.append({
                        "ncalls":    parts[0],
                        "tottime_s": float(parts[1]),
                        "percall_s": float(parts[2]),
                        "cumtime_s": float(parts[3]),
                        "function":  " ".join(parts[5:]),
                    })
                except (ValueError, IndexError):
                    continue
        return results
