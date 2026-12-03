from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, generate_latest

http_requests_total = Counter(
    "verification_http_requests_total",
    "HTTP requests served by the verification workload.",
    ("service", "method", "route", "status"),
)
http_request_duration_seconds = Histogram(
    "verification_http_request_duration_seconds",
    "HTTP request latency.",
    ("service", "method", "route"),
)
http_errors_total = Counter(
    "verification_http_errors_total",
    "HTTP requests and dependencies that failed.",
    ("service", "dependency", "error_type"),
)
dependency_requests_total = Counter(
    "verification_dependency_requests_total",
    "Internal service requests by bounded outcome.",
    ("service", "dependency", "outcome"),
)
dependency_request_duration_seconds = Histogram(
    "verification_dependency_request_duration_seconds",
    "Internal service request latency.",
    ("service", "dependency"),
)
database_operation_seconds = Histogram(
    "verification_database_operation_seconds",
    "Database operation latency.",
    ("service", "operation"),
)
order_status_transitions_total = Counter(
    "verification_order_status_transitions_total",
    "Order creations and status transitions.",
    ("outcome",),
)
inventory_reservations_total = Counter(
    "verification_inventory_reservations_total",
    "Inventory reservation transitions.",
    ("outcome",),
)
payment_attempts_total = Counter(
    "verification_payment_attempts_total",
    "Simulated payment outcomes.",
    ("outcome",),
)
notification_attempts_total = Counter(
    "verification_notification_attempts_total",
    "Synthetic notification outcomes.",
    ("outcome",),
)
jobs_processed_total = Counter(
    "verification_jobs_processed_total",
    "Fulfillment jobs reaching terminal outcomes.",
    ("outcome",),
)
job_processing_seconds = Histogram(
    "verification_job_processing_seconds",
    "Fulfillment job processing duration.",
    ("stage",),
)
queue_depth = Gauge(
    "verification_queue_depth",
    "Ready or retryable fulfillment jobs.",
)
queue_oldest_age_seconds = Gauge(
    "verification_queue_oldest_age_seconds",
    "Age of the oldest ready or retryable fulfillment job.",
)
worker_heartbeat_timestamp = Gauge(
    "verification_worker_heartbeat_timestamp_seconds",
    "Unix timestamp of the most recent worker heartbeat.",
)
process_cpu_seconds = Gauge(
    "verification_process_cpu_seconds",
    "Cumulative user and system CPU time for the service process.",
    ("service",),
)
process_resident_memory_bytes = Gauge(
    "verification_process_resident_memory_bytes",
    "Resident memory used by the service process.",
    ("service",),
)
process_memory_samples_bytes = Histogram(
    "verification_process_memory_samples_bytes",
    "Process resident memory samples, including bounded fault probes.",
    ("service", "sample_type"),
    buckets=(
        1_000_000,
        2_500_000,
        5_000_000,
        10_000_000,
        20_000_000,
        50_000_000,
        100_000_000,
        250_000_000,
        500_000_000,
    ),
)


def metrics_payload() -> bytes:
    return generate_latest()
