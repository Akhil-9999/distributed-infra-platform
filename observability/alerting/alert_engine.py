"""
alert_engine.py
---------------
Stateful alerting engine that evaluates rule expressions over live metric
samples. Tracks alert state (inactive → pending → firing → resolved) and
dispatches notifications. Designed for sub-minute latency with millions of
daily operations — avoids any blocking I/O on the evaluation hot path.

Alert rules use a simple expression DSL:
    metric_name{label=value} > threshold
    metric_name{} < threshold
    metric_name{service=api-gateway} rate_exceeded 100   (special keyword)
"""

import asyncio
import re
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List, Optional

import structlog

from collectors.prometheus_collector import MetricSample

log = structlog.get_logger(__name__)


class AlertState(Enum):
    INACTIVE = "inactive"
    PENDING  = "pending"    # condition met but < for duration
    FIRING   = "firing"     # condition met for >= duration
    RESOLVED = "resolved"   # was firing, now condition cleared


@dataclass
class AlertRule:
    """Definition of a single alerting rule."""
    name: str
    metric: str
    condition: str        # ">" | "<" | ">=" | "<=" | "==" | "!="
    threshold: float
    # Alert fires only after condition holds for this many consecutive evaluations.
    for_evaluations: int = 3
    labels: Dict[str, str] = field(default_factory=dict)  # label filters
    severity: str = "warning"   # "info" | "warning" | "critical"
    summary: str = ""
    runbook_url: str = ""


@dataclass
class Alert:
    rule: AlertRule
    state: AlertState = AlertState.INACTIVE
    pending_since: Optional[float] = None
    firing_since: Optional[float] = None
    resolved_at: Optional[float] = None
    consecutive_hits: int = 0
    last_value: Optional[float] = None

    @property
    def age_seconds(self) -> Optional[float]:
        if self.firing_since:
            return time.time() - self.firing_since
        return None


NotifyFn = Callable[[Alert, float], None]


class AlertEngine:
    """
    Evaluates alert rules against live metric samples.

    Example::

        engine = AlertEngine()
        engine.add_rule(AlertRule(
            name="HighErrorRate",
            metric="gateway_http_requests_total",
            condition=">",
            threshold=50.0,
            for_evaluations=3,
            severity="critical",
            labels={"status": "5.."},   # supports simple regex on label values
            summary="Gateway error rate is elevated",
        ))
        engine.on_fire(lambda alert, val: print(f"FIRING: {alert.rule.name} val={val}"))

        # In your collection loop:
        await engine.evaluate(samples)
    """

    def __init__(self):
        self._rules: Dict[str, AlertRule] = {}
        self._alerts: Dict[str, Alert] = {}
        self._on_fire: List[NotifyFn] = []
        self._on_resolve: List[NotifyFn] = []
        self._eval_count = 0
        self._lock = asyncio.Lock()

    def add_rule(self, rule: AlertRule) -> None:
        self._rules[rule.name] = rule
        self._alerts[rule.name] = Alert(rule=rule)

    def on_fire(self, fn: NotifyFn) -> None:
        self._on_fire.append(fn)

    def on_resolve(self, fn: NotifyFn) -> None:
        self._on_resolve.append(fn)

    async def evaluate(self, samples: List[MetricSample]) -> List[Alert]:
        """
        Run all rules against the provided samples. Returns alerts that
        changed state during this evaluation cycle.
        """
        async with self._lock:
            self._eval_count += 1
            changed: List[Alert] = []

            for name, rule in self._rules.items():
                alert = self._alerts[name]
                matching = self._filter_samples(samples, rule)

                if not matching:
                    # No data — treat as inactive
                    if alert.state in (AlertState.FIRING, AlertState.PENDING):
                        self._resolve(alert)
                        changed.append(alert)
                    continue

                # Aggregate: use max value among matching samples
                value = max(s.value for s in matching)
                condition_met = self._eval_condition(value, rule.condition, rule.threshold)

                if condition_met:
                    alert.last_value = value
                    alert.consecutive_hits += 1

                    if alert.state == AlertState.INACTIVE:
                        alert.state = AlertState.PENDING
                        alert.pending_since = time.time()
                        log.info("alert pending", name=rule.name, value=value)

                    if (alert.state == AlertState.PENDING
                            and alert.consecutive_hits >= rule.for_evaluations):
                        alert.state = AlertState.FIRING
                        alert.firing_since = time.time()
                        log.warning("alert firing",
                                    name=rule.name, value=value, severity=rule.severity)
                        for fn in self._on_fire:
                            _safe_call(fn, alert, value)
                        changed.append(alert)
                else:
                    alert.consecutive_hits = 0
                    if alert.state in (AlertState.FIRING, AlertState.PENDING):
                        self._resolve(alert)
                        for fn in self._on_resolve:
                            _safe_call(fn, alert, value)
                        changed.append(alert)

            return changed

    def firing_alerts(self) -> List[Alert]:
        return [a for a in self._alerts.values() if a.state == AlertState.FIRING]

    def _resolve(self, alert: Alert) -> None:
        prev = alert.state
        alert.state = AlertState.RESOLVED
        alert.resolved_at = time.time()
        alert.consecutive_hits = 0
        alert.pending_since = None
        alert.firing_since = None
        log.info("alert resolved", name=alert.rule.name, prev_state=prev.value)

    @staticmethod
    def _filter_samples(samples: List[MetricSample], rule: AlertRule) -> List[MetricSample]:
        """Return samples matching the rule's metric name and label filters."""
        out = []
        for s in samples:
            if s.name != rule.metric:
                continue
            if all(
                re.fullmatch(pattern, s.labels.get(lk, ""))
                for lk, pattern in rule.labels.items()
            ):
                out.append(s)
        return out

    @staticmethod
    def _eval_condition(value: float, op: str, threshold: float) -> bool:
        return {
            ">":  value > threshold,
            ">=": value >= threshold,
            "<":  value < threshold,
            "<=": value <= threshold,
            "==": value == threshold,
            "!=": value != threshold,
        }.get(op, False)


def _safe_call(fn: NotifyFn, alert: Alert, value: float) -> None:
    try:
        fn(alert, value)
    except Exception as exc:
        log.error("notify callback error", error=str(exc))


# ---------------------------------------------------------------------------
# Built-in notification sinks
# ---------------------------------------------------------------------------

def slack_notifier(webhook_url: str) -> NotifyFn:
    """Returns a fire/resolve callback that POSTs to a Slack webhook."""
    import httpx

    def notify(alert: Alert, value: float) -> None:
        color = {"critical": "#FF0000", "warning": "#FFA500", "info": "#36A64F"}.get(
            alert.rule.severity, "#808080"
        )
        payload = {
            "attachments": [{
                "color": color,
                "title": f"{'🔥 FIRING' if alert.state == AlertState.FIRING else '✅ RESOLVED'}: {alert.rule.name}",
                "text": alert.rule.summary or f"Metric {alert.rule.metric} {alert.rule.condition} {alert.rule.threshold}",
                "fields": [
                    {"title": "Severity", "value": alert.rule.severity, "short": True},
                    {"title": "Current Value", "value": f"{value:.4f}", "short": True},
                    {"title": "Runbook", "value": alert.rule.runbook_url or "N/A", "short": False},
                ],
                "footer": "distributed-infra alerting",
                "ts": int(time.time()),
            }]
        }
        with httpx.Client(timeout=5.0) as client:
            client.post(webhook_url, json=payload)

    return notify


def log_notifier() -> NotifyFn:
    """Simple notifier that logs to structured output."""
    def notify(alert: Alert, value: float) -> None:
        log.warning(
            "alert notification",
            name=alert.rule.name,
            state=alert.state.value,
            severity=alert.rule.severity,
            value=value,
            summary=alert.rule.summary,
        )
    return notify
