from __future__ import annotations

import os
from dataclasses import dataclass


def _as_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL",
        "sqlite+aiosqlite:///./verification-lab.db",
    )
    service_name: str = os.getenv("SERVICE_NAME", "verification-order-api")
    environment: str = os.getenv("DEPLOYMENT_ENVIRONMENT", "local")
    otlp_endpoint: str | None = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    faults_enabled: bool = _as_bool("FAULT_INJECTION_ENABLED")
    fault_token: str | None = os.getenv("FAULT_INJECTION_TOKEN")
    inventory_url: str = os.getenv("INVENTORY_URL", "http://inventory:8080")
    payment_url: str = os.getenv("PAYMENT_URL", "http://payment:8080")
    notification_url: str = os.getenv(
        "NOTIFICATION_URL",
        "http://notification:8080",
    )
    worker_poll_seconds: float = float(os.getenv("WORKER_POLL_SECONDS", "1"))
    worker_lease_seconds: int = int(os.getenv("WORKER_LEASE_SECONDS", "30"))
    worker_max_attempts: int = int(os.getenv("WORKER_MAX_ATTEMPTS", "5"))
    service_timeout_seconds: float = float(
        os.getenv("SERVICE_TIMEOUT_SECONDS", "2")
    )


settings = Settings()
