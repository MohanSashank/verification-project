from __future__ import annotations

import asyncio
import logging
import os
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from opentelemetry import propagate, trace
from opentelemetry.trace import Link, SpanKind, Status, StatusCode
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from lab.database import SessionFactory
from lab.faults import active_experiment
from lab.metrics import (
    dependency_request_duration_seconds,
    dependency_requests_total,
    http_errors_total,
    job_processing_seconds,
    jobs_processed_total,
    order_status_transitions_total,
    queue_depth,
    queue_oldest_age_seconds,
    worker_heartbeat_timestamp,
)
from lab.models import (
    FulfillmentJob,
    Order,
    OrderItem,
)
from lab.settings import settings
from lab.telemetry import (
    record_dependency_error,
    record_dependency_request,
    record_process_resources,
    tracer,
)

logger = logging.getLogger("verification_lab.worker")
_worker_id = f"worker-{uuid.uuid4().hex[:12]}"


async def _claim_job() -> uuid.UUID | None:
    now = datetime.now(UTC)
    async with SessionFactory() as session:
        async with session.begin():
            pause = await active_experiment(session, "worker")
            if pause is not None and pause.kind in {
                "worker_stopped",
                "processing_backlog",
            }:
                return None
            statement = (
                select(FulfillmentJob)
                .where(
                    or_(
                        (
                            FulfillmentJob.state.in_(("ready", "retry"))
                            & (FulfillmentJob.available_at <= now)
                        ),
                        (
                            (FulfillmentJob.state == "running")
                            & (FulfillmentJob.lease_expires_at < now)
                        ),
                    )
                )
                .order_by(FulfillmentJob.available_at, FulfillmentJob.created_at)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            job = await session.scalar(statement)
            if job is None:
                return None
            job.state = "running"
            job.attempt_count += 1
            job.lease_owner = _worker_id
            job.lease_expires_at = now + timedelta(
                seconds=settings.worker_lease_seconds
            )
            return job.id


async def _job_snapshot(job_id: uuid.UUID) -> tuple[FulfillmentJob, Order, list[OrderItem]]:
    async with SessionFactory() as session:
        job = await session.get(FulfillmentJob, job_id)
        if job is None:
            raise RuntimeError("claimed_job_missing")
        order = await session.scalar(
            select(Order)
            .options(selectinload(Order.items))
            .where(Order.id == job.order_id)
        )
        if order is None:
            raise RuntimeError("job_order_missing")
        return job, order, list(order.items)


def _trace_links(traceparent: str | None) -> list[Link]:
    if not traceparent:
        return []
    context = propagate.extract({"traceparent": traceparent})
    span_context = trace.get_current_span(context).get_span_context()
    return [Link(span_context)] if span_context.is_valid else []


async def _post(
    client: httpx.AsyncClient,
    url: str,
    body: dict[str, Any],
    dependency: str,
) -> dict[str, Any]:
    headers: dict[str, str] = {}
    propagate.inject(headers)
    started = asyncio.get_running_loop().time()
    outcome = "error"
    with tracer(settings.service_name).start_as_current_span(
        f"HTTP POST {dependency}",
        kind=SpanKind.CLIENT,
    ) as span:
        span.set_attribute("server.address", dependency)
        try:
            response = await client.post(url, json=body, headers=headers)
            span.set_attribute("http.response.status_code", response.status_code)
            response.raise_for_status()
            payload = response.json()
            outcome = "success"
            return payload
        except httpx.TimeoutException:
            http_errors_total.labels(
                settings.service_name,
                dependency,
                "timeout",
            ).inc()
            record_dependency_error(settings.service_name, dependency, "timeout")
            span.set_attribute("error.type", "timeout")
            span.set_status(Status(StatusCode.ERROR))
            raise
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in {408, 504}:
                outcome = "timeout"
                http_errors_total.labels(
                    settings.service_name,
                    dependency,
                    "timeout",
                ).inc()
                record_dependency_error(
                    settings.service_name,
                    dependency,
                    "timeout",
                )
                span.set_attribute("error.type", "timeout")
                span.set_status(Status(StatusCode.ERROR))
            else:
                outcome = "http_error"
                http_errors_total.labels(
                    settings.service_name,
                    dependency,
                    "http_error",
                ).inc()
                record_dependency_error(
                    settings.service_name,
                    dependency,
                    "http_error",
                )
                span.set_attribute("error.type", "http_error")
                span.set_status(Status(StatusCode.ERROR))
            raise
        except httpx.RequestError:
            http_errors_total.labels(
                settings.service_name,
                dependency,
                "unavailable",
            ).inc()
            record_dependency_error(settings.service_name, dependency, "unavailable")
            span.set_attribute("error.type", "unavailable")
            span.set_status(Status(StatusCode.ERROR))
            raise
        finally:
            duration = asyncio.get_running_loop().time() - started
            dependency_requests_total.labels(
                settings.service_name,
                dependency,
                outcome,
            ).inc()
            dependency_request_duration_seconds.labels(
                settings.service_name,
                dependency,
            ).observe(duration)
            record_dependency_request(
                settings.service_name,
                dependency,
                outcome,
                duration,
            )


async def _set_job(
    job_id: uuid.UUID,
    *,
    stage: str | None = None,
    state: str | None = None,
    error_category: str | None = None,
) -> None:
    async with SessionFactory() as session:
        job = await session.get(FulfillmentJob, job_id)
        if job is None:
            return
        if stage is not None:
            job.stage = stage
        if state is not None:
            job.state = state
            if state in {"retry", "completed", "failed"}:
                job.lease_owner = None
                job.lease_expires_at = None
        if error_category is not None:
            job.last_error_category = error_category
        job.updated_at = datetime.now(UTC)
        await session.commit()


async def _set_order(
    order_id: uuid.UUID,
    *,
    status: str | None = None,
    failure_category: str | None = None,
) -> None:
    async with SessionFactory() as session:
        order = await session.get(Order, order_id)
        if order is None:
            return
        if status is not None:
            if order.status != status:
                order.status = status
                order_status_transitions_total.labels(status).inc()
        order.failure_category = failure_category
        order.updated_at = datetime.now(UTC)
        await session.commit()


async def _release_reservations(
    client: httpx.AsyncClient,
    order_id: uuid.UUID,
    items: list[OrderItem],
) -> None:
    for item in items:
        try:
            await _post(
                client,
                f"{settings.inventory_url}/internal/reservations/"
                f"{order_id}/{item.sku}/release",
                {},
                "inventory",
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code != 404:
                raise


async def _process_job(
    job_id: uuid.UUID,
    client: httpx.AsyncClient,
) -> None:
    job, order, items = await _job_snapshot(job_id)
    links = _trace_links(job.traceparent)
    started = asyncio.get_running_loop().time()
    try:
        with tracer(settings.service_name).start_as_current_span(
            "fulfillment.process_job",
            links=links,
        ) as span:
            span.set_attribute("job.stage", job.stage)
            span.set_attribute("order.status", order.status)
            if job.stage == "inventory":
                for item in items:
                    try:
                        await _post(
                            client,
                            f"{settings.inventory_url}/internal/reservations",
                            {
                                "order_id": str(order.id),
                                "sku": item.sku,
                                "quantity": item.quantity,
                            },
                            "inventory",
                        )
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code != 409:
                            raise
                        await _release_reservations(
                            client,
                            order.id,
                            items,
                        )
                        await _set_order(
                            order.id,
                            status="inventory_failed",
                            failure_category="insufficient_inventory",
                        )
                        await _set_job(
                            job_id,
                            state="failed",
                            error_category="insufficient_inventory",
                        )
                        jobs_processed_total.labels("inventory_failed").inc()
                        return
                await _set_job(job_id, stage="payment")
                await _set_order(order.id, status="payment_pending")
                job.stage = "payment"

            if job.stage == "payment":
                result = await _post(
                    client,
                    f"{settings.payment_url}/internal/payments/authorize",
                    {
                        "order_id": str(order.id),
                        "idempotency_key": str(order.id),
                    },
                    "payment",
                )
                if result["outcome"] == "declined":
                    await _release_reservations(client, order.id, items)
                    await _set_order(
                        order.id,
                        status="payment_failed",
                        failure_category=result.get("failure_category")
                        or "payment_declined",
                    )
                    await _set_job(
                        job_id,
                        state="failed",
                        error_category=result.get("failure_category")
                        or "payment_declined",
                    )
                    jobs_processed_total.labels("payment_failed").inc()
                    return
                await _set_order(order.id, status="fulfillment_pending")
                await _set_job(job_id, stage="fulfillment")
                job.stage = "fulfillment"

            if job.stage == "fulfillment":
                for item in items:
                    await _post(
                        client,
                        f"{settings.inventory_url}/internal/reservations/"
                        f"{order.id}/{item.sku}/consume",
                        {},
                        "inventory",
                    )
                await _set_order(order.id, status="fulfilled")
                await _set_job(job_id, stage="notification")
                job.stage = "notification"

            if job.stage == "notification":
                await _post(
                    client,
                    f"{settings.notification_url}/internal/notifications",
                    {
                        "order_id": str(order.id),
                        "idempotency_key": f"{order.id}:fulfilled",
                    },
                    "notification",
                )
                await _set_job(job_id, state="completed")
                jobs_processed_total.labels("completed").inc()
    except Exception as exc:
        category = _safe_error_category(exc)
        with tracer(settings.service_name).start_as_current_span(
            "fulfillment.retry",
            links=links,
        ) as error_span:
            error_span.record_exception(exc)
            error_span.set_status(Status(StatusCode.ERROR))
            logger.exception(
                "fulfillment job attempt failed",
                extra={
                    "order_id": str(order.id),
                    "job_id": str(job_id),
                    "error_type": category,
                },
            )
        await _retry_or_fail(job_id, order.id, items, client, category)
    finally:
        job_processing_seconds.labels("job_attempt").observe(
            asyncio.get_running_loop().time() - started
        )


def _safe_error_category(error: Exception) -> str:
    if isinstance(error, httpx.TimeoutException):
        return "dependency_timeout"
    if isinstance(error, httpx.HTTPStatusError):
        if error.response.status_code in {408, 504}:
            return "dependency_timeout"
        return "dependency_http_error"
    if isinstance(error, httpx.RequestError):
        return "dependency_unavailable"
    return "worker_processing_error"


async def _retry_or_fail(
    job_id: uuid.UUID,
    order_id: uuid.UUID,
    items: list[OrderItem],
    client: httpx.AsyncClient,
    category: str,
) -> None:
    release_reservations = False
    async with SessionFactory() as session:
        job = await session.get(FulfillmentJob, job_id)
        order = await session.get(Order, order_id)
        if job is None or order is None:
            return
        job.last_error_category = category
        job.lease_owner = None
        job.lease_expires_at = None
        if job.attempt_count >= settings.worker_max_attempts:
            job.state = "failed"
            if job.stage == "inventory":
                if order.status != "inventory_failed":
                    order.status = "inventory_failed"
                    order_status_transitions_total.labels(
                        "inventory_failed"
                    ).inc()
                release_reservations = True
            order.failure_category = category
            jobs_processed_total.labels("failed").inc()
        else:
            job.state = "retry"
            delay = min(2 ** max(job.attempt_count - 1, 0), 30)
            job.available_at = datetime.now(UTC) + timedelta(seconds=delay)
        await session.commit()
    if release_reservations:
        try:
            await _release_reservations(client, order_id, items)
        except Exception:
            logger.exception(
                "inventory compensation failed",
                extra={"order_id": str(order_id), "job_id": str(job_id)},
            )


async def process_next_job(client: httpx.AsyncClient | None = None) -> bool:
    own_client = client is None
    active_client = client or httpx.AsyncClient(
        timeout=settings.service_timeout_seconds
    )
    try:
        worker_heartbeat_timestamp.set(datetime.now(UTC).timestamp())
        record_process_resources()
        job_id = await _claim_job()
        async with SessionFactory() as session:
            ready_count = await session.scalar(
                select(func.count())
                .select_from(FulfillmentJob)
                .where(FulfillmentJob.state.in_(("ready", "retry")))
            )
            oldest_created = await session.scalar(
                select(func.min(FulfillmentJob.created_at)).where(
                    FulfillmentJob.state.in_(("ready", "retry"))
                )
            )
            queue_depth.set(int(ready_count or 0))
            if oldest_created is None:
                queue_oldest_age_seconds.set(0)
            else:
                if oldest_created.tzinfo is None:
                    oldest_created = oldest_created.replace(tzinfo=UTC)
                queue_oldest_age_seconds.set(
                    max((datetime.now(UTC) - oldest_created).total_seconds(), 0)
                )
        if job_id is None:
            return False
        await _process_job(job_id, active_client)
        return True
    finally:
        if own_client:
            await active_client.aclose()


async def run_worker_loop() -> None:
    async with httpx.AsyncClient(
        timeout=settings.service_timeout_seconds
    ) as client:
        while True:
            try:
                did_work = await process_next_job(client)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker iteration failed")
                did_work = False
            if not did_work:
                await asyncio.sleep(settings.worker_poll_seconds)


from lab.apps import create_service_app

worker_app = create_service_app("worker")
