from __future__ import annotations

import logging
import time
import uuid
import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import AsyncIterator, Literal

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response, status
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from lab.database import SessionFactory, close_database, get_session
from lab.faults import (
    active_experiment,
    apply_request_fault,
    create_experiment,
    fault_payload,
    require_fault_authorization,
    trigger_one_shot,
)
from lab.metrics import (
    http_errors_total,
    http_request_duration_seconds,
    http_requests_total,
    inventory_reservations_total,
    metrics_payload,
    notification_attempts_total,
    order_status_transitions_total,
    payment_attempts_total,
)
from lab.models import (
    FaultExperiment,
    FulfillmentJob,
    InventoryItem,
    InventoryReservation,
    NotificationAttempt,
    Order,
    OrderItem,
    PaymentAttempt,
)
from lab.schemas import (
    FaultCreate,
    FaultView,
    NotificationRequest,
    NotificationView,
    OrderCreate,
    OrderView,
    PaymentRequest,
    PaymentView,
    ReservationRequest,
    ReservationView,
    StockView,
)
from lab.settings import settings
from lab.telemetry import (
    configure_telemetry,
    record_http_metrics,
    record_process_resources,
    shutdown_telemetry,
)

logger = logging.getLogger("verification_lab")


class RequestMetricsMiddleware(BaseHTTPMiddleware):
    async def dispatch(
        self,
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception as exc:
            elapsed = time.perf_counter() - started
            route = getattr(request.scope.get("route"), "path", "unmatched")
            http_errors_total.labels(
                settings.service_name,
                "http",
                type(exc).__name__,
            ).inc()
            http_request_duration_seconds.labels(
                settings.service_name,
                request.method,
                route,
            ).observe(elapsed)
            http_requests_total.labels(
                settings.service_name,
                request.method,
                route,
                "500",
            ).inc()
            record_http_metrics(
                service=settings.service_name,
                method=request.method,
                route=route,
                status_code=500,
                duration_seconds=elapsed,
            )
            raise
        elapsed = time.perf_counter() - started
        route = getattr(request.scope.get("route"), "path", "unmatched")
        http_request_duration_seconds.labels(
            settings.service_name,
            request.method,
            route,
        ).observe(elapsed)
        http_requests_total.labels(
            settings.service_name,
            request.method,
            route,
            str(response.status_code),
        ).inc()
        record_http_metrics(
            service=settings.service_name,
            method=request.method,
            route=route,
            status_code=response.status_code,
            duration_seconds=elapsed,
        )
        record_process_resources()
        if response.status_code >= 500:
            http_errors_total.labels(
                settings.service_name,
                "http",
                f"status_{response.status_code}",
            ).inc()
        return response


def _payment_outcome(value: str) -> Literal["authorized", "declined"]:
    if value in {"authorized", "declined"}:
        return value
    raise HTTPException(status_code=500, detail="Invalid persisted payment outcome")


def _notification_state(value: str) -> Literal["sent", "failed"]:
    if value in {"sent", "failed"}:
        return value
    raise HTTPException(status_code=500, detail="Invalid persisted notification state")


def _fault_experiment_routes(
    app: FastAPI,
    target: str,
) -> None:
    @app.post("/__dev/experiments", response_model=FaultView, status_code=201)
    async def create_fault(
        payload: FaultCreate,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> FaultView:
        await require_fault_authorization(request)
        experiment = await create_experiment(session, payload, "local-operator")
        return await fault_payload(session, experiment.id)

    @app.get("/__dev/experiments/{experiment_id}", response_model=FaultView)
    async def get_fault(
        experiment_id: uuid.UUID,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> FaultView:
        await require_fault_authorization(request)
        return await fault_payload(session, experiment_id)

    @app.delete("/__dev/experiments/{experiment_id}", status_code=204)
    async def cancel_fault(
        experiment_id: uuid.UUID,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> Response:
        await require_fault_authorization(request)
        experiment = await session.get(FaultExperiment, experiment_id)
        if experiment is None:
            raise HTTPException(status_code=404, detail="Experiment not found")
        experiment.state = "cancelled"
        await session.commit()
        return Response(status_code=204)

    @app.post("/__dev/experiments/{experiment_id}/trigger", status_code=202)
    async def trigger_fault(
        experiment_id: uuid.UUID,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> dict[str, str]:
        await require_fault_authorization(request)
        experiment = await session.get(FaultExperiment, experiment_id)
        if experiment is None:
            raise HTTPException(status_code=404, detail="Experiment not found")
        await trigger_one_shot(session, experiment, target)
        return {"result": experiment.observed_result or "completed"}


def create_service_app(service: str) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        worker_task: asyncio.Task[None] | None = None
        if service == "worker":
            from lab.worker import run_worker_loop

            worker_task = asyncio.create_task(run_worker_loop())
            _app.state.worker_task = worker_task
        try:
            yield
        finally:
            if worker_task is not None:
                worker_task.cancel()
                try:
                    await worker_task
                except asyncio.CancelledError:
                    pass
            await close_database()
            shutdown_telemetry()

    app = FastAPI(
        title=f"OpsPilot Verification Lab — {service}",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.add_middleware(RequestMetricsMiddleware)
    configure_telemetry(app)

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "live", "service": service}

    @app.get("/health/ready")
    async def ready() -> dict[str, str]:
        try:
            async with SessionFactory() as session:
                await session.execute(text("SELECT 1"))
        except SQLAlchemyError as error:
            raise HTTPException(
                status_code=503,
                detail="Lab database is unavailable",
            ) from error
        if service == "worker":
            worker_task = getattr(app.state, "worker_task", None)
            if worker_task is None or worker_task.done():
                raise HTTPException(status_code=503, detail="Worker loop is not running")
        return {"status": "ready", "service": service}

    @app.get("/metrics", include_in_schema=False)
    async def metrics() -> Response:
        return Response(
            content=metrics_payload(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    if service == "order-api":
        _register_order_routes(app)
        _fault_experiment_routes(app, "order-api")
        _register_stock_seed_route(app)
    elif service == "inventory":
        _register_inventory_routes(app)
    elif service == "payment":
        _register_payment_routes(app)
    elif service == "notification":
        _register_notification_routes(app)
    return app


def _register_order_routes(app: FastAPI) -> None:
    @app.post(
        "/api/orders",
        response_model=OrderView,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def create_order(
        payload: OrderCreate,
        request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        session: AsyncSession = Depends(get_session),
    ) -> Order:
        await apply_request_fault(session, "order-api", settings.service_timeout_seconds)
        items = [item.model_dump() for item in payload.items]
        if len({item["sku"] for item in items}) != len(items):
            raise HTTPException(status_code=422, detail="Duplicate SKU lines are not allowed")
        existing = await session.scalar(
            select(Order)
            .options(selectinload(Order.items))
            .where(Order.idempotency_key == idempotency_key)
        )
        if existing is not None:
            old_items = sorted((item.sku, item.quantity) for item in existing.items)
            new_items = sorted((item["sku"], item["quantity"]) for item in items)
            if old_items != new_items:
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency key was already used with a different order",
                )
            return existing

        order = Order(
            idempotency_key=idempotency_key,
            status="inventory_pending",
            items=[OrderItem(**item) for item in items],
        )
        carrier: dict[str, str] = {}
        from opentelemetry.propagate import inject

        inject(carrier)
        job = FulfillmentJob(stage="inventory", traceparent=carrier.get("traceparent"))
        session.add(order)
        try:
            await session.flush()
            job.order_id = order.id
            session.add(job)
            await session.commit()
        except IntegrityError:
            await session.rollback()
            duplicate = await session.scalar(
                select(Order)
                .options(selectinload(Order.items))
                .where(Order.idempotency_key == idempotency_key)
            )
            if duplicate is None:
                raise
            old_items = sorted((item.sku, item.quantity) for item in duplicate.items)
            new_items = sorted((item["sku"], item["quantity"]) for item in items)
            if old_items != new_items:
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency key was already used with a different order",
                )
            return duplicate
        order_status_transitions_total.labels("inventory_pending").inc()
        logger.info("order accepted", extra={"order_id": str(order.id)})
        await session.refresh(order)
        return order

    @app.get("/api/orders/{order_id}", response_model=OrderView)
    async def get_order(
        order_id: uuid.UUID,
        session: AsyncSession = Depends(get_session),
    ) -> Order:
        order = await session.scalar(
            select(Order)
            .options(selectinload(Order.items))
            .where(Order.id == order_id)
        )
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        return order


def _register_stock_seed_route(app: FastAPI) -> None:
    @app.put("/__dev/inventory/{sku}", response_model=StockView)
    async def set_stock(
        sku: str,
        on_hand: int,
        request: Request,
        session: AsyncSession = Depends(get_session),
    ) -> StockView:
        await require_fault_authorization(request)
        if on_hand < 0 or on_hand > 10000:
            raise HTTPException(status_code=422, detail="Stock must be between 0 and 10000")
        item = await session.get(InventoryItem, sku)
        if item is None:
            item = InventoryItem(sku=sku, on_hand=on_hand, reserved=0)
            session.add(item)
        else:
            if item.reserved > on_hand:
                raise HTTPException(
                    status_code=409,
                    detail="Cannot set stock below the currently reserved quantity",
                )
            item.on_hand = on_hand
        await session.commit()
        return StockView(
            sku=sku,
            on_hand=item.on_hand,
            reserved=item.reserved,
            available=item.on_hand - item.reserved,
        )


def _register_inventory_routes(app: FastAPI) -> None:
    @app.get("/internal/inventory/{sku}", response_model=StockView)
    async def stock(
        sku: str,
        session: AsyncSession = Depends(get_session),
    ) -> StockView:
        item = await session.get(InventoryItem, sku)
        if item is None:
            raise HTTPException(status_code=404, detail="SKU not found")
        return StockView(
            sku=sku,
            on_hand=item.on_hand,
            reserved=item.reserved,
            available=item.on_hand - item.reserved,
        )

    @app.post("/internal/reservations", response_model=ReservationView)
    async def reserve(
        payload: ReservationRequest,
        session: AsyncSession = Depends(get_session),
    ) -> InventoryReservation:
        await apply_request_fault(session, "inventory", settings.service_timeout_seconds)
        expected = await session.scalar(
            select(OrderItem).where(
                OrderItem.order_id == payload.order_id,
                OrderItem.sku == payload.sku,
            )
        )
        if expected is None or expected.quantity != payload.quantity:
            raise HTTPException(status_code=404, detail="Order item not found")
        existing = await session.scalar(
            select(InventoryReservation).where(
                InventoryReservation.order_id == payload.order_id,
                InventoryReservation.sku == payload.sku,
            )
        )
        if existing is not None:
            if existing.status == "released":
                raise HTTPException(status_code=409, detail="Reservation was released")
            return existing
        item = await session.scalar(
            select(InventoryItem)
            .where(InventoryItem.sku == payload.sku)
            .with_for_update()
        )
        if item is None:
            raise HTTPException(status_code=404, detail="SKU not found")
        existing = await session.scalar(
            select(InventoryReservation)
            .where(
                InventoryReservation.order_id == payload.order_id,
                InventoryReservation.sku == payload.sku,
            )
            .with_for_update()
        )
        if existing is not None:
            if existing.status == "released":
                raise HTTPException(status_code=409, detail="Reservation was released")
            return existing
        if item.on_hand - item.reserved < payload.quantity:
            raise HTTPException(status_code=409, detail="Insufficient inventory")
        item.reserved += payload.quantity
        reservation = InventoryReservation(
            order_id=payload.order_id,
            sku=payload.sku,
            quantity=payload.quantity,
            status="reserved",
        )
        session.add(reservation)
        await session.commit()
        await session.refresh(reservation)
        inventory_reservations_total.labels("reserved").inc()
        return reservation

    @app.post(
        "/internal/reservations/{order_id}/{sku}/release",
        response_model=ReservationView,
    )
    async def release(
        order_id: uuid.UUID,
        sku: str,
        session: AsyncSession = Depends(get_session),
    ) -> InventoryReservation:
        reservation = await session.scalar(
            select(InventoryReservation)
            .where(
                InventoryReservation.order_id == order_id,
                InventoryReservation.sku == sku,
            )
            .with_for_update()
        )
        if reservation is None:
            raise HTTPException(status_code=404, detail="Reservation not found")
        transitioned = False
        if reservation.status == "reserved":
            item = await session.scalar(
                select(InventoryItem)
                .where(InventoryItem.sku == sku)
                .with_for_update()
            )
            if item is not None:
                item.reserved -= reservation.quantity
            reservation.status = "released"
            transitioned = True
        await session.commit()
        if transitioned:
            inventory_reservations_total.labels("released").inc()
        return reservation

    @app.post(
        "/internal/reservations/{order_id}/{sku}/consume",
        response_model=ReservationView,
    )
    async def consume(
        order_id: uuid.UUID,
        sku: str,
        session: AsyncSession = Depends(get_session),
    ) -> InventoryReservation:
        reservation = await session.scalar(
            select(InventoryReservation)
            .where(
                InventoryReservation.order_id == order_id,
                InventoryReservation.sku == sku,
            )
            .with_for_update()
        )
        if reservation is None:
            raise HTTPException(status_code=404, detail="Reservation not found")
        transitioned = False
        if reservation.status == "reserved":
            item = await session.scalar(
                select(InventoryItem)
                .where(InventoryItem.sku == sku)
                .with_for_update()
            )
            if item is None:
                raise HTTPException(status_code=404, detail="SKU not found")
            item.reserved -= reservation.quantity
            item.on_hand -= reservation.quantity
            reservation.status = "consumed"
            transitioned = True
        await session.commit()
        if transitioned:
            inventory_reservations_total.labels("consumed").inc()
        return reservation


def _register_payment_routes(app: FastAPI) -> None:
    @app.post("/internal/payments/authorize", response_model=PaymentView)
    async def authorize(
        payload: PaymentRequest,
        session: AsyncSession = Depends(get_session),
    ) -> PaymentView:
        await apply_request_fault(session, "payment", settings.service_timeout_seconds)
        experiment = await active_experiment(session, "payment", "payment_failure")
        order = await session.scalar(
            select(Order)
            .where(Order.id == payload.order_id)
            .with_for_update()
        )
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        existing = await session.scalar(
            select(PaymentAttempt).where(
                PaymentAttempt.order_id == payload.order_id,
                PaymentAttempt.idempotency_key == payload.idempotency_key,
            )
        )
        if existing is not None:
            return PaymentView(
                order_id=payload.order_id,
                outcome=_payment_outcome(existing.outcome),
                failure_category=existing.failure_category,
            )
        outcome = "declined" if experiment is not None else "authorized"
        attempt = PaymentAttempt(
            order_id=payload.order_id,
            idempotency_key=payload.idempotency_key,
            outcome=outcome,
            failure_category="injected_decline" if experiment is not None else None,
        )
        session.add(attempt)
        await session.commit()
        payment_attempts_total.labels(outcome).inc()
        return PaymentView(
            order_id=payload.order_id,
            outcome=_payment_outcome(outcome),
            failure_category=attempt.failure_category,
        )

    @app.get("/internal/payments/{order_id}", response_model=PaymentView)
    async def get_payment(
        order_id: uuid.UUID,
        session: AsyncSession = Depends(get_session),
    ) -> PaymentView:
        attempt = await session.scalar(
            select(PaymentAttempt)
            .where(PaymentAttempt.order_id == order_id)
            .order_by(PaymentAttempt.created_at.desc())
            .limit(1)
        )
        if attempt is None:
            raise HTTPException(status_code=404, detail="Payment attempt not found")
        return PaymentView(
            order_id=order_id,
            outcome=_payment_outcome(attempt.outcome),
            failure_category=attempt.failure_category,
        )


def _register_notification_routes(app: FastAPI) -> None:
    @app.post("/internal/notifications", response_model=NotificationView)
    async def notify(
        payload: NotificationRequest,
        session: AsyncSession = Depends(get_session),
    ) -> NotificationView:
        order = await session.scalar(
            select(Order)
            .where(Order.id == payload.order_id)
            .with_for_update()
        )
        if order is None:
            raise HTTPException(status_code=404, detail="Order not found")
        existing = await session.scalar(
            select(NotificationAttempt).where(
                NotificationAttempt.order_id == payload.order_id,
                NotificationAttempt.idempotency_key == payload.idempotency_key,
            )
        )
        if existing is not None and existing.state == "sent":
            return NotificationView(
                order_id=payload.order_id,
                state=_notification_state(existing.state),
                failure_category=existing.failure_category,
            )
        try:
            await apply_request_fault(
                session,
                "notification",
                settings.service_timeout_seconds,
            )
        except HTTPException as error:
            if existing is None:
                existing = NotificationAttempt(
                    order_id=payload.order_id,
                    idempotency_key=payload.idempotency_key,
                    state="failed",
                    failure_category="injected_failure",
                )
                session.add(existing)
            else:
                existing.attempt_number += 1
                existing.failure_category = "injected_failure"
            await session.commit()
            notification_attempts_total.labels("failed").inc()
            raise error
        attempt = existing or NotificationAttempt(
            order_id=payload.order_id,
            idempotency_key=payload.idempotency_key,
            state="sent",
        )
        if existing is not None:
            attempt.attempt_number += 1
            attempt.state = "sent"
            attempt.failure_category = None
        session.add(attempt)
        await session.commit()
        notification_attempts_total.labels("sent").inc()
        return NotificationView(order_id=payload.order_id, state="sent")

    @app.get(
        "/internal/notifications/{order_id}",
        response_model=NotificationView,
    )
    async def get_notification(
        order_id: uuid.UUID,
        session: AsyncSession = Depends(get_session),
    ) -> NotificationView:
        attempt = await session.scalar(
            select(NotificationAttempt)
            .where(NotificationAttempt.order_id == order_id)
            .order_by(NotificationAttempt.created_at.desc())
            .limit(1)
        )
        if attempt is None:
            raise HTTPException(status_code=404, detail="Notification not found")
        return NotificationView(
            order_id=order_id,
            state=_notification_state(attempt.state),
            failure_category=attempt.failure_category,
        )


async def initialize_database() -> None:
    from lab import models  # noqa: F401

    from lab.database import create_schema

    await create_schema()
    async with SessionFactory() as session:
        for sku, quantity in (("SKU-ALPHA", 20), ("SKU-BETA", 10)):
            if await session.get(InventoryItem, sku) is None:
                session.add(InventoryItem(sku=sku, on_hand=quantity, reserved=0))
        await session.commit()
