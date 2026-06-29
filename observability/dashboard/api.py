"""
dashboard/api.py
----------------
FastAPI service exposing the observability stack over REST.
Endpoints:
  GET  /metrics/summary          — current stats for all tracked operations
  GET  /metrics/{service}        — all samples for a specific service
  GET  /alerts                   — currently firing alerts
  GET  /alerts/history           — alert state transitions (last 500)
  GET  /profile/latest           — latest CPU profiler snapshot
  GET  /anomalies                — latency anomaly detection report
  POST /rules                    — add an alert rule at runtime
  DELETE /rules/{name}           — remove a rule
"""

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

import structlog
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from alerting.alert_engine import Alert, AlertEngine, AlertRule, AlertState, log_notifier
from collectors.prometheus_collector import PrometheusCollector
from exporters.cloudwatch_exporter import CloudWatchExporter, ExportConfig
from profiling.profiler import ContinuousProfiler, SlidingWindowLatencyTracker

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Global service instances (initialized in lifespan)
# ---------------------------------------------------------------------------
collector: Optional[PrometheusCollector] = None
cw_exporter: Optional[CloudWatchExporter] = None
alert_engine: Optional[AlertEngine] = None
latency_tracker: Optional[SlidingWindowLatencyTracker] = None
profiler: Optional[ContinuousProfiler] = None
alert_history: List[Dict] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    global collector, cw_exporter, alert_engine, latency_tracker, profiler

    # Boot all subsystems
    targets = {
        "api-gateway":        "http://api-gateway:8080/metrics",
        "compute-service":    "http://compute-service:8001/metrics",
        "storage-service":    "http://storage-service:8002/metrics",
        "analytics-service":  "http://analytics-service:8003/metrics",
    }
    collector    = PrometheusCollector(targets=targets, interval_seconds=15)
    cw_exporter  = CloudWatchExporter(ExportConfig(namespace="DistributedInfra"))
    alert_engine = AlertEngine()
    latency_tracker = SlidingWindowLatencyTracker(window_size=50_000)
    profiler     = ContinuousProfiler(sample_interval_s=120, top_n=25)

    # Register default alert rules
    _register_default_rules(alert_engine)
    alert_engine.on_fire(log_notifier())
    alert_engine.on_resolve(log_notifier())

    # Track alert state changes for history
    def track_history(alert: Alert, value: float):
        alert_history.append({
            "name": alert.rule.name, "state": alert.state.value,
            "value": value, "ts": time.time(),
        })
        if len(alert_history) > 500:
            alert_history.pop(0)

    alert_engine.on_fire(track_history)
    alert_engine.on_resolve(track_history)

    profiler.start()

    # Background evaluation loop
    async def eval_loop():
        while True:
            all_samples = []
            for samples in (await collector.get_all()).values():
                all_samples.extend(samples)
            await alert_engine.evaluate(all_samples)
            await cw_exporter.export(await collector.get_all())
            await asyncio.sleep(15)

    async with collector:
        task = asyncio.create_task(eval_loop())
        yield
        task.cancel()

    profiler.stop()


app = FastAPI(
    title="Distributed Infra Observability API",
    version="1.0.0",
    description="Real-time metrics, alerting, and profiling for distributed infrastructure.",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Request / Response models
# ---------------------------------------------------------------------------

class RuleRequest(BaseModel):
    name: str
    metric: str
    condition: str = Field(pattern=r"^(>|>=|<|<=|==|!=)$")
    threshold: float
    for_evaluations: int = 3
    labels: Dict[str, str] = {}
    severity: str = "warning"
    summary: str = ""
    runbook_url: str = ""


class LatencyStatsOut(BaseModel):
    operation: str
    count: int
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float
    min_ms: float
    stddev_ms: float


class AlertOut(BaseModel):
    name: str
    state: str
    severity: str
    summary: str
    firing_since: Optional[float]
    last_value: Optional[float]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "up", "timestamp": time.time()}


@app.get("/metrics/summary", response_model=List[LatencyStatsOut])
async def metrics_summary():
    """Return latency stats for all tracked operations."""
    out = []
    for op in latency_tracker.all_operations():
        stats = latency_tracker.stats(op)
        if stats:
            out.append(LatencyStatsOut(**vars(stats)))
    return out


@app.get("/metrics/{service}")
async def metrics_for_service(service: str):
    """Return raw metric samples for a named service."""
    all_data = await collector.get_all()
    samples = all_data.get(service)
    if samples is None:
        raise HTTPException(status_code=404, detail=f"Service '{service}' not found")
    return [
        {"name": s.name, "labels": s.labels, "value": s.value, "ts": s.timestamp}
        for s in samples
    ]


@app.get("/alerts", response_model=List[AlertOut])
async def firing_alerts():
    """Return all currently firing alerts."""
    return [
        AlertOut(
            name=a.rule.name,
            state=a.state.value,
            severity=a.rule.severity,
            summary=a.rule.summary,
            firing_since=a.firing_since,
            last_value=a.last_value,
        )
        for a in alert_engine.firing_alerts()
    ]


@app.get("/alerts/history")
async def alerts_history():
    return alert_history[-500:]


@app.get("/profile/latest")
async def profile_latest():
    report = profiler.latest_report()
    if not report:
        raise HTTPException(status_code=503, detail="Profile not yet available")
    return {"snapshot": report, "ts": time.time()}


@app.get("/anomalies")
async def anomalies():
    return {
        "anomalies": latency_tracker.detect_anomalies(multiplier=3.0),
        "ts": time.time(),
    }


@app.post("/rules", status_code=201)
async def add_rule(req: RuleRequest):
    rule = AlertRule(**req.model_dump())
    alert_engine.add_rule(rule)
    log.info("alert rule added via API", name=rule.name)
    return {"added": rule.name}


@app.delete("/rules/{name}")
async def delete_rule(name: str):
    # AlertEngine doesn't expose delete; mark as inactive by replacing threshold
    # with a sentinel that can never fire. A production system would add remove().
    raise HTTPException(status_code=501, detail="Rule deletion not yet implemented")


# ---------------------------------------------------------------------------
# Startup helpers
# ---------------------------------------------------------------------------

def _register_default_rules(engine: AlertEngine) -> None:
    defaults = [
        AlertRule(
            name="HighGatewayErrorRate",
            metric="gateway_http_requests_total",
            condition=">", threshold=100,
            for_evaluations=3, severity="critical",
            labels={"status": "5.."},
            summary="Gateway is returning >100 5xx errors/s",
            runbook_url="https://wiki.example.com/runbooks/gateway-errors",
        ),
        AlertRule(
            name="HighP99Latency",
            metric="gateway_http_request_duration_seconds",
            condition=">", threshold=1.0,
            for_evaluations=5, severity="warning",
            summary="Gateway p99 latency exceeds 1s",
        ),
        AlertRule(
            name="CircuitBreakerOpen",
            metric="gateway_circuit_breaker_state",
            condition="==", threshold=1.0,
            for_evaluations=1, severity="critical",
            summary="A circuit breaker has opened",
        ),
        AlertRule(
            name="RateLimitSaturation",
            metric="gateway_rate_limit_hits_total",
            condition=">", threshold=50,
            for_evaluations=2, severity="warning",
            summary="Rate limiter rejecting >50 requests/s",
        ),
    ]
    for rule in defaults:
        engine.add_rule(rule)


if __name__ == "__main__":
    uvicorn.run("api:app", host="0.0.0.0", port=8090, reload=False, workers=1)
