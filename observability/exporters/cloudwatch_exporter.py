"""
cloudwatch_exporter.py
----------------------
Exports Prometheus metrics to AWS CloudWatch as custom metrics.
Batches PutMetricData calls (max 1000 metric data points per request)
and handles throttling with exponential back-off via tenacity.
"""

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

import boto3
import structlog
from botocore.exceptions import ClientError
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from collectors.prometheus_collector import MetricSample

log = structlog.get_logger(__name__)

# CloudWatch API limits
_MAX_BATCH_SIZE = 1000        # metric data points per PutMetricData call
_MAX_DIMENSIONS = 30          # dimensions per metric


@dataclass
class ExportConfig:
    namespace: str = "DistributedInfra"
    region: str = "us-east-1"
    # How many of the most recent samples to export per metric per service.
    # Prevents unbounded CloudWatch costs.
    max_samples_per_metric: int = 20
    # Metrics whose names match any of these prefixes are skipped.
    exclude_prefixes: tuple = ("go_", "process_")


class CloudWatchExporter:
    """
    Reads samples from PrometheusCollector and publishes them to CloudWatch.

    Example::

        exporter = CloudWatchExporter(config=ExportConfig(namespace="MyApp"))
        await exporter.export(await collector.get_all())
    """

    def __init__(self, config: Optional[ExportConfig] = None):
        self._cfg = config or ExportConfig()
        self._client = boto3.client("cloudwatch", region_name=self._cfg.region)
        self._export_count = 0
        self._error_count = 0

    async def export(self, samples_by_service: Dict[str, List[MetricSample]]) -> None:
        """Convert Prometheus samples to CloudWatch MetricData and flush."""
        metric_data = []

        for service, samples in samples_by_service.items():
            for sample in samples:
                if self._should_skip(sample.name):
                    continue
                datum = self._to_datum(sample, service)
                if datum:
                    metric_data.append(datum)

        if not metric_data:
            return

        # Batch into chunks of _MAX_BATCH_SIZE
        batches = [
            metric_data[i:i + _MAX_BATCH_SIZE]
            for i in range(0, len(metric_data), _MAX_BATCH_SIZE)
        ]

        tasks = [self._put_batch(batch) for batch in batches]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for r in results:
            if isinstance(r, Exception):
                self._error_count += 1
                log.error("cloudwatch export batch failed", error=str(r))
            else:
                self._export_count += len(metric_data)

        log.info(
            "cloudwatch export complete",
            total=len(metric_data),
            batches=len(batches),
            cumulative_exported=self._export_count,
            cumulative_errors=self._error_count,
        )

    async def _put_batch(self, batch: List[dict]) -> None:
        """Async wrapper around the synchronous boto3 call."""
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, self._put_batch_sync, batch)

    @retry(
        retry=retry_if_exception_type(ClientError),
        wait=wait_exponential(multiplier=1, min=2, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    def _put_batch_sync(self, batch: List[dict]) -> None:
        self._client.put_metric_data(
            Namespace=self._cfg.namespace,
            MetricData=batch,
        )

    def _to_datum(self, sample: MetricSample, service: str) -> Optional[dict]:
        """Convert a MetricSample to a CloudWatch MetricDatum dict."""
        value = sample.value
        if math.isnan(value) or math.isinf(value):
            return None

        # Build dimensions from labels (max _MAX_DIMENSIONS, skip internal ones)
        dimensions = [{"Name": "Service", "Value": service}]
        for k, v in sample.labels.items():
            if k.startswith("__"):
                continue
            if len(dimensions) >= _MAX_DIMENSIONS:
                break
            dimensions.append({"Name": k[:256], "Value": str(v)[:256]})

        return {
            "MetricName": sample.name[:256],
            "Dimensions": dimensions,
            "Value": value,
            "Timestamp": sample.timestamp,
            "Unit": self._infer_unit(sample.name),
            "StorageResolution": 1,  # high-resolution (1-second granularity)
        }

    def _should_skip(self, name: str) -> bool:
        return any(name.startswith(p) for p in self._cfg.exclude_prefixes)

    @staticmethod
    def _infer_unit(name: str) -> str:
        """Guess a CloudWatch Unit string from the metric name suffix."""
        if name.endswith("_seconds") or name.endswith("_duration"):
            return "Seconds"
        if name.endswith("_bytes"):
            return "Bytes"
        if name.endswith("_total") or name.endswith("_count"):
            return "Count"
        if name.endswith("_ratio") or name.endswith("_percent"):
            return "Percent"
        return "None"


# ---------------------------------------------------------------------------
# CloudWatch Alarm provisioner
# Creates/updates alarms alongside metric exports to keep them in sync.
# ---------------------------------------------------------------------------

@dataclass
class AlarmSpec:
    name: str
    metric_name: str
    namespace: str
    threshold: float
    comparison: str = "GreaterThanThreshold"  # or LessThanThreshold
    evaluation_periods: int = 3
    period_seconds: int = 60
    statistic: str = "Average"
    alarm_actions: List[str] = None   # SNS ARNs
    service: Optional[str] = None


class AlarmProvisioner:
    """
    Idempotently creates/updates CloudWatch alarms.

    Example::

        provisioner = AlarmProvisioner(region="us-east-1")
        provisioner.ensure_alarm(AlarmSpec(
            name="HighErrorRate",
            metric_name="gateway_http_requests_total",
            namespace="DistributedInfra",
            threshold=0.05,
        ))
    """

    def __init__(self, region: str = "us-east-1"):
        self._client = boto3.client("cloudwatch", region_name=region)

    @retry(
        retry=retry_if_exception_type(ClientError),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(3),
        reraise=True,
    )
    def ensure_alarm(self, spec: AlarmSpec) -> None:
        dimensions = []
        if spec.service:
            dimensions.append({"Name": "Service", "Value": spec.service})

        kwargs = dict(
            AlarmName=spec.name,
            MetricName=spec.metric_name,
            Namespace=spec.namespace,
            Threshold=spec.threshold,
            ComparisonOperator=spec.comparison,
            EvaluationPeriods=spec.evaluation_periods,
            Period=spec.period_seconds,
            Statistic=spec.statistic,
            TreatMissingData="notBreaching",
        )
        if dimensions:
            kwargs["Dimensions"] = dimensions
        if spec.alarm_actions:
            kwargs["AlarmActions"] = spec.alarm_actions
            kwargs["OKActions"] = spec.alarm_actions

        self._client.put_metric_alarm(**kwargs)
        log.info("alarm provisioned", name=spec.name, threshold=spec.threshold)
