from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

import psutil
from opentelemetry import metrics, trace
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
    OTLPMetricExporter,
)
from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    OTLPSpanExporter,
)
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.metrics import Observation
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind
from starlette.applications import Starlette

from lab.metrics import (
    process_cpu_seconds,
    process_memory_samples_bytes,
    process_resident_memory_bytes,
)
from lab.settings import settings


_configured = False
_logger_provider: LoggerProvider | None = None
_meter_provider: MeterProvider | None = None
_tracer_provider: TracerProvider | None = None
_process = psutil.Process()


def _process_cpu_observation(_options: object) -> list[Observation]:
    cpu_times = _process.cpu_times()
    return [
        Observation(
            cpu_times.user + cpu_times.system,
            {"service.name": settings.service_name},
        )
    ]


def _process_memory_observation(_options: object) -> list[Observation]:
    return [
        Observation(
            _process.memory_info().rss,
            {"service.name": settings.service_name},
        )
    ]


_http_request_counter = metrics.get_meter("verification-lab").create_counter(
    "verification.http.server.requests",
    description="HTTP requests served by the verification workload.",
)
_http_request_duration = metrics.get_meter("verification-lab").create_histogram(
    "verification.http.server.duration",
    unit="s",
    description="HTTP request latency.",
)
_error_counter = metrics.get_meter("verification-lab").create_counter(
    "verification.errors",
    description="HTTP, database, and dependency errors.",
)
_database_duration = metrics.get_meter("verification-lab").create_histogram(
    "verification.database.operation.duration",
    unit="s",
    description="Database operation latency.",
)
_dependency_duration = metrics.get_meter("verification-lab").create_histogram(
    "verification.dependency.request.duration",
    unit="s",
    description="Internal service request latency.",
)
_dependency_counter = metrics.get_meter("verification-lab").create_counter(
    "verification.dependency.requests",
    description="Internal service request outcomes.",
)
_process_cpu_time = metrics.get_meter("verification-lab").create_observable_counter(
    "process.cpu.time",
    callbacks=[_process_cpu_observation],
    unit="s",
    description="Cumulative user and system CPU time for the service process.",
)
_process_memory = metrics.get_meter("verification-lab").create_observable_gauge(
    "process.memory.usage",
    callbacks=[_process_memory_observation],
    unit="By",
    description="Resident memory used by the service process.",
)


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        span_context = trace.get_current_span().get_span_context()
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "severity": record.levelname,
            "message": record.getMessage(),
            "service.name": settings.service_name,
            "deployment.environment": settings.environment,
            "trace_id": (
                f"{span_context.trace_id:032x}" if span_context.is_valid else None
            ),
            "span_id": (
                f"{span_context.span_id:016x}" if span_context.is_valid else None
            ),
        }
        for key in ("order_id", "job_id", "experiment_id", "error_type"):
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        if record.exc_info:
            payload["exception.type"] = record.exc_info[0].__name__
        return json.dumps(payload, separators=(",", ":"), default=str)


def configure_telemetry(app: Starlette | None = None) -> None:
    global _configured, _logger_provider, _meter_provider, _tracer_provider
    if not _configured:
        resource = Resource.create(
            {
                "service.name": settings.service_name,
                "service.version": "0.1.0",
                "deployment.environment": settings.environment,
                "app.namespace": "opspilot-verification-lab",
            }
        )
        _tracer_provider = TracerProvider(resource=resource)
        _logger_provider = LoggerProvider(resource=resource)
        if settings.otlp_endpoint:
            endpoint = settings.otlp_endpoint.rstrip("/")
            _tracer_provider.add_span_processor(
                BatchSpanProcessor(
                    OTLPSpanExporter(endpoint=f"{endpoint}/v1/traces")
                )
            )
            reader = PeriodicExportingMetricReader(
                OTLPMetricExporter(endpoint=f"{endpoint}/v1/metrics"),
                export_interval_millis=5000,
            )
            _meter_provider = MeterProvider(
                resource=resource,
                metric_readers=[reader],
            )
            _logger_provider.add_log_record_processor(
                BatchLogRecordProcessor(
                    OTLPLogExporter(endpoint=f"{endpoint}/v1/logs")
                )
            )
        else:
            _meter_provider = MeterProvider(resource=resource)
        trace.set_tracer_provider(_tracer_provider)
        metrics.set_meter_provider(_meter_provider)

        root_logger = logging.getLogger()
        root_logger.setLevel(logging.INFO)
        if not any(
            isinstance(handler.formatter, JsonLogFormatter)
            for handler in root_logger.handlers
        ):
            stream_handler = logging.StreamHandler(sys.stdout)
            stream_handler.setFormatter(JsonLogFormatter())
            root_logger.addHandler(stream_handler)
        if settings.otlp_endpoint:
            root_logger.addHandler(
                LoggingHandler(
                    level=logging.INFO,
                    logger_provider=_logger_provider,
                )
            )
        _configured = True
    if app is not None:
        FastAPIInstrumentor.instrument_app(app)


def tracer(name: str) -> trace.Tracer:
    return trace.get_tracer(name)


def record_http_metrics(
    *,
    service: str,
    method: str,
    route: str,
    status_code: int,
    duration_seconds: float,
) -> None:
    attributes = {
        "service.name": service,
        "http.request.method": method,
        "http.route": route,
        "http.response.status_code": status_code,
    }
    _http_request_counter.add(1, attributes)
    _http_request_duration.record(duration_seconds, attributes)
    if status_code >= 500:
        _error_counter.add(
            1,
            {
                "service.name": service,
                "error.type": "http_server_error",
                "http.route": route,
            },
        )


def record_dependency_error(service: str, dependency: str, error_type: str) -> None:
    _error_counter.add(
        1,
        {
            "service.name": service,
            "dependency.name": dependency,
            "error.type": error_type,
        },
    )


def record_database_operation(
    operation: str,
    duration_seconds: float,
) -> None:
    _database_duration.record(
        duration_seconds,
        {
            "service.name": settings.service_name,
            "db.operation.name": operation,
        },
    )


def record_dependency_request(
    service: str,
    dependency: str,
    outcome: str,
    duration_seconds: float,
) -> None:
    attributes = {
        "service.name": service,
        "dependency.name": dependency,
        "outcome": outcome,
    }
    _dependency_counter.add(1, attributes)
    _dependency_duration.record(duration_seconds, attributes)


def record_process_resources(sample_type: str = "runtime") -> None:
    cpu_times = _process.cpu_times()
    memory_bytes = _process.memory_info().rss
    process_cpu_seconds.labels(settings.service_name).set(
        cpu_times.user + cpu_times.system
    )
    process_resident_memory_bytes.labels(settings.service_name).set(memory_bytes)
    process_memory_samples_bytes.labels(settings.service_name, sample_type).observe(
        memory_bytes
    )


def start_internal_span(name: str):
    return tracer(settings.service_name).start_as_current_span(
        name,
        kind=SpanKind.INTERNAL,
    )


def shutdown_telemetry() -> None:
    if _logger_provider is not None:
        _logger_provider.shutdown()
    if _meter_provider is not None:
        _meter_provider.shutdown()
    if _tracer_provider is not None:
        _tracer_provider.shutdown()
