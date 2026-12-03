from __future__ import annotations

import asyncio
import hmac
import time
import uuid
from datetime import UTC, datetime, timedelta

from fastapi import HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from lab.models import FaultExperiment
from lab.schemas import FaultCreate, FaultView
from lab.settings import settings
from lab.telemetry import record_process_resources


_FAILURE_EXPECTATIONS = {
    "http_500": (
        "The targeted request returns HTTP 500.",
        "The fault expires and the next request succeeds.",
    ),
    "latency": (
        "The targeted dependency span exceeds its baseline latency.",
        "Latency returns to baseline after the delay expires.",
    ),
    "downstream_timeout": (
        "The caller times out and records a retryable dependency error.",
        "The dependency recovers and the idempotent job completes.",
    ),
    "payment_failure": (
        "Payment is deterministically declined for the targeted order.",
        "Clear the fault and submit a new order; declined orders stay terminal.",
    ),
    "worker_stopped": (
        "Ready job age and queue depth increase while the worker is paused.",
        "The worker resumes and drains the bounded backlog.",
    ),
    "processing_backlog": (
        "A bounded queue backlog raises queue depth and oldest-job age.",
        "Resume processing and observe the queue return below its threshold.",
    ),
    "cpu_saturation": (
        "A short bounded CPU workload raises CPU and latency measurements.",
        "The one-shot workload exits within its cap and CPU returns to baseline.",
    ),
    "memory_growth": (
        "A capped one-shot allocation raises process memory measurements.",
        "The allocation is released and memory returns near baseline.",
    ),
}


async def require_fault_authorization(request: Request) -> None:
    if not settings.faults_enabled or not settings.fault_token:
        raise HTTPException(status_code=404, detail="Not found")
    supplied = request.headers.get("x-lab-fault-token", "")
    if not hmac.compare_digest(supplied, settings.fault_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Fault experiment authorization required",
        )


async def create_experiment(
    session: AsyncSession,
    payload: FaultCreate,
    actor_label: str,
) -> FaultExperiment:
    current = await active_experiment(session, payload.target)
    if current is not None:
        raise HTTPException(
            status_code=409,
            detail="An active experiment already targets this service",
        )
    expected, recovery = _FAILURE_EXPECTATIONS[payload.kind]
    experiment = FaultExperiment(
        kind=payload.kind,
        target=payload.target,
        value=payload.value,
        expected_failure=expected,
        recovery_condition=recovery,
        expires_at=datetime.now(UTC) + timedelta(seconds=payload.ttl_seconds),
        actor_label=actor_label[:64],
    )
    session.add(experiment)
    await session.commit()
    await session.refresh(experiment)
    return experiment


async def active_experiment(
    session: AsyncSession,
    target: str,
    kind: str | None = None,
) -> FaultExperiment | None:
    statement = select(FaultExperiment).where(
        FaultExperiment.target == target,
        FaultExperiment.state == "active",
        FaultExperiment.expires_at > datetime.now(UTC),
    )
    if kind is not None:
        statement = statement.where(FaultExperiment.kind == kind)
    return await session.scalar(
        statement.order_by(FaultExperiment.created_at.desc()).limit(1)
    )


async def apply_request_fault(
    session: AsyncSession,
    target: str,
    service_timeout_seconds: float,
) -> None:
    experiment = await active_experiment(session, target)
    if experiment is None:
        return
    if experiment.kind == "http_500":
        raise HTTPException(status_code=500, detail="Injected lab failure")
    if experiment.kind == "latency":
        delay_ms = min(max(experiment.value, 1), 3000)
        await asyncio.sleep(delay_ms / 1000)
    if experiment.kind == "downstream_timeout":
        raise HTTPException(
            status_code=504,
            detail="Injected downstream timeout",
        )


async def fault_payload(session: AsyncSession, experiment_id: uuid.UUID) -> FaultView:
    experiment = await session.get(FaultExperiment, experiment_id)
    if experiment is None:
        raise HTTPException(status_code=404, detail="Experiment not found")
    expires_at = experiment.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if experiment.state == "active" and expires_at <= datetime.now(UTC):
        experiment.state = "expired"
        await session.commit()
    return FaultView(
        id=experiment.id,
        kind=experiment.kind,
        target=experiment.target,
        state=experiment.state,
        value=experiment.value,
        expected_failure=experiment.expected_failure,
        recovery_condition=experiment.recovery_condition,
        expires_at=experiment.expires_at,
        observed_result=experiment.observed_result,
    )


def run_cpu_probe(duration_seconds: float) -> None:
    deadline = time.perf_counter() + min(max(duration_seconds, 0.1), 2.0)
    value = 0
    while time.perf_counter() < deadline:
        value = (value * 33 + 17) % 1_000_003
    record_process_resources("fault_probe")


async def run_memory_probe(megabytes: int) -> None:
    bounded_mb = min(max(megabytes, 1), 16)
    allocation = bytearray(bounded_mb * 1024 * 1024)
    for offset in range(0, len(allocation), 4096):
        allocation[offset] = 1
    record_process_resources("fault_probe")
    await asyncio.sleep(0.25)
    allocation.clear()


async def trigger_one_shot(
    session: AsyncSession,
    experiment: FaultExperiment,
    current_target: str,
) -> None:
    if experiment.target != current_target:
        raise HTTPException(status_code=409, detail="Experiment targets another service")
    expires_at = experiment.expires_at
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if experiment.state != "active" or expires_at <= datetime.now(UTC):
        raise HTTPException(status_code=410, detail="Experiment is no longer active")
    if experiment.triggered_at is not None:
        raise HTTPException(status_code=409, detail="Experiment was already triggered")
    if experiment.kind not in {"cpu_saturation", "memory_growth"}:
        raise HTTPException(status_code=409, detail="Experiment is not a one-shot workload")
    experiment.triggered_at = datetime.now(UTC)
    await session.commit()
    if experiment.kind == "cpu_saturation":
        import asyncio

        await asyncio.to_thread(run_cpu_probe, min(experiment.value or 1, 2))
        observed = "bounded CPU workload completed"
    else:
        await run_memory_probe(experiment.value or 1)
        observed = "bounded memory allocation released"
    experiment.observed_result = observed
    experiment.state = "completed"
    await session.commit()
