"""
prometheus_collector.py
-----------------------
Scrapes Prometheus /metrics endpoints from all registered services and
stores the latest samples in-memory for downstream use (CloudWatch export,
alerting, dashboard). Uses async HTTP for concurrent scraping.
"""

import asyncio
import re
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import httpx
import structlog

log = structlog.get_logger(__name__)


@dataclass
class MetricSample:
    """A single time-series data point from a Prometheus scrape."""
    name: str
    labels: Dict[str, str]
    value: float
    timestamp: float = field(default_factory=time.time)


@dataclass
class ScrapeResult:
    """The outcome of scraping one target."""
    target: str
    service: str
    success: bool
    duration_ms: float
    samples: List[MetricSample] = field(default_factory=list)
    error: Optional[str] = None


class PrometheusCollector:
    """
    Concurrently scrapes Prometheus targets on a configurable interval.

    Usage::

        collector = PrometheusCollector(targets={
            "api-gateway": "http://api-gateway:8080/metrics",
            "compute-svc": "http://compute:8001/metrics",
        }, interval_seconds=15)

        async with collector:
            await asyncio.sleep(60)  # collect for a minute
            samples = collector.get_latest("gateway_http_requests_total")
    """

    def __init__(
        self,
        targets: Dict[str, str],
        interval_seconds: int = 15,
        timeout_seconds: float = 10.0,
        max_retries: int = 3,
    ):
        self._targets = targets          # service_name → scrape URL
        self._interval = interval_seconds
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._latest: Dict[str, List[MetricSample]] = {}  # service → samples
        self._lock = asyncio.Lock()
        self._task: Optional[asyncio.Task] = None
        self._scrape_errors: Dict[str, int] = {}          # consecutive failures

    async def __aenter__(self):
        self._task = asyncio.create_task(self._scrape_loop())
        return self

    async def __aexit__(self, *_):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _scrape_loop(self) -> None:
        async with httpx.AsyncClient(timeout=self._timeout) as client:
            while True:
                start = time.monotonic()
                results = await self._scrape_all(client)
                await self._store(results)
                elapsed = time.monotonic() - start
                sleep_for = max(0.0, self._interval - elapsed)
                await asyncio.sleep(sleep_for)

    async def _scrape_all(self, client: httpx.AsyncClient) -> List[ScrapeResult]:
        coros = [
            self._scrape_one(client, service, url)
            for service, url in self._targets.items()
        ]
        return await asyncio.gather(*coros, return_exceptions=False)

    async def _scrape_one(
        self, client: httpx.AsyncClient, service: str, url: str
    ) -> ScrapeResult:
        t0 = time.monotonic()
        for attempt in range(1, self._max_retries + 1):
            try:
                resp = await client.get(url)
                resp.raise_for_status()
                samples = parse_text_format(resp.text, service)
                dur_ms = (time.monotonic() - t0) * 1000
                self._scrape_errors[service] = 0
                log.debug("scrape ok", service=service, samples=len(samples), dur_ms=round(dur_ms, 1))
                return ScrapeResult(
                    target=url, service=service, success=True,
                    duration_ms=dur_ms, samples=samples,
                )
            except Exception as exc:
                if attempt == self._max_retries:
                    self._scrape_errors[service] = self._scrape_errors.get(service, 0) + 1
                    dur_ms = (time.monotonic() - t0) * 1000
                    log.warning("scrape failed", service=service, error=str(exc),
                                consecutive=self._scrape_errors[service])
                    return ScrapeResult(
                        target=url, service=service, success=False,
                        duration_ms=dur_ms, error=str(exc),
                    )
                await asyncio.sleep(0.5 * attempt)

    async def _store(self, results: List[ScrapeResult]) -> None:
        async with self._lock:
            for r in results:
                if r.success:
                    self._latest[r.service] = r.samples

    async def get_latest(self, metric_name: str) -> List[MetricSample]:
        """Return the most recent samples across all services for a given metric."""
        async with self._lock:
            out = []
            for samples in self._latest.values():
                out.extend(s for s in samples if s.name == metric_name)
            return out

    async def get_all(self) -> Dict[str, List[MetricSample]]:
        async with self._lock:
            return {svc: list(samples) for svc, samples in self._latest.items()}

    def consecutive_failures(self, service: str) -> int:
        return self._scrape_errors.get(service, 0)


# ---------------------------------------------------------------------------
# Prometheus text-format parser
# Handles: counter, gauge, histogram (bucket/sum/count), summary, untyped
# ---------------------------------------------------------------------------

_SAMPLE_RE = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{(?P<labels>[^}]*)\})?'
    r'\s+(?P<value>[-+]?(?:inf|nan|\d+(?:\.\d+)?(?:[eE][-+]?\d+)?))'
    r'(?:\s+(?P<ts>\d+))?$'
)

_LABEL_RE = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def parse_text_format(text: str, service: str) -> List[MetricSample]:
    """
    Parse Prometheus text exposition format into a flat list of MetricSample.
    Comments and empty lines are skipped. Label sets are decoded into dicts.
    """
    samples: List[MetricSample] = []
    now = time.time()

    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        m = _SAMPLE_RE.match(line)
        if not m:
            continue

        name = m.group('name')
        raw_labels = m.group('labels') or ''
        labels: Dict[str, str] = {'__service__': service}
        for lm in _LABEL_RE.finditer(raw_labels):
            labels[lm.group(1)] = lm.group(2)

        raw_value = m.group('value')
        try:
            value = float(raw_value)
        except ValueError:
            continue

        ts_raw = m.group('ts')
        ts = float(ts_raw) / 1000.0 if ts_raw else now

        samples.append(MetricSample(name=name, labels=labels, value=value, timestamp=ts))

    return samples
