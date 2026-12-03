from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from dataclasses import replace

import httpx
import pytest
from httpx import ASGITransport
from sqlalchemy import select

from lab.apps import (
    create_service_app,
    initialize_database,
)
from lab.database import Base, SessionFactory, engine
from lab import faults
from lab.models import (
    FaultExperiment,
    FulfillmentJob,
    InventoryItem,
    InventoryReservation,
    NotificationAttempt,
    Order,
    PaymentAttempt,
)
from lab.worker import process_next_job

order_app = create_service_app("order-api")
inventory_app = create_service_app("inventory")
payment_app = create_service_app("payment")
notification_app = create_service_app("notification")


@pytest.fixture(autouse=True)
async def reset_database():
    await engine.dispose()
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with SessionFactory() as session:
        session.add_all(
            [
                InventoryItem(sku="SKU-ALPHA", on_hand=20, reserved=0),
                InventoryItem(sku="SKU-BETA", on_hand=10, reserved=0),
            ]
        )
        await session.commit()
    yield
    await engine.dispose()


class ServiceDispatchTransport(httpx.AsyncBaseTransport):
    def __init__(self) -> None:
        self.services = {
            "inventory": inventory_app,
            "payment": payment_app,
            "notification": notification_app,
        }

    async def handle_async_request(
        self,
        request: httpx.Request,
    ) -> httpx.Response:
        app = self.services.get(request.url.host)
        if app is None:
            raise RuntimeError(f"Unknown lab service: {request.url.host}")
        return await ASGITransport(app=app).handle_async_request(request)


async def make_order(
    client: httpx.AsyncClient,
    key: str | None = None,
    quantity: int = 2,
) -> httpx.Response:
    return await client.post(
        "/api/orders",
        headers={"Idempotency-Key": key or str(uuid.uuid4())},
        json={"items": [{"sku": "SKU-ALPHA", "quantity": quantity}]},
    )


@pytest.mark.asyncio
async def test_order_creation_is_idempotent_and_payload_bound() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        first = await make_order(client, "same-key", 2)
        repeated = await make_order(client, "same-key", 2)
        conflicting = await make_order(client, "same-key", 3)

    assert first.status_code == 202
    assert repeated.status_code == 202
    assert first.json()["id"] == repeated.json()["id"]
    assert conflicting.status_code == 409
    async with SessionFactory() as session:
        assert await session.scalar(select(Order.id)) is not None
        assert await session.scalar(select(FulfillmentJob.id)) is not None


@pytest.mark.asyncio
async def test_worker_completes_order_and_consumes_reserved_stock() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "happy-path", 3)
    assert response.status_code == 202

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        order = await session.get(Order, uuid.UUID(response.json()["id"]))
        job = await session.scalar(select(FulfillmentJob))
        stock = await session.get(InventoryItem, "SKU-ALPHA")
        reservation = await session.scalar(select(InventoryReservation))
        payment = await session.scalar(select(PaymentAttempt))
        notification = await session.scalar(select(NotificationAttempt))

    assert order is not None and order.status == "fulfilled"
    assert job is not None and job.state == "completed"
    assert stock is not None and stock.on_hand == 17 and stock.reserved == 0
    assert reservation is not None and reservation.status == "consumed"
    assert payment is not None and payment.outcome == "authorized"
    assert notification is not None and notification.state == "sent"


@pytest.mark.asyncio
async def test_payment_decline_releases_inventory_without_duplicate_attempts() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "declined-order", 4)
    order_id = uuid.UUID(response.json()["id"])
    async with SessionFactory() as session:
        session.add(
            FaultExperiment(
                kind="payment_failure",
                target="payment",
                value=0,
                expected_failure="Payment declines.",
                recovery_condition="Submit a new order after clearing the fault.",
                expires_at=datetime.now(UTC) + timedelta(seconds=30),
                actor_label="test",
            )
        )
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        order = await session.get(Order, order_id)
        stock = await session.get(InventoryItem, "SKU-ALPHA")
        reservation = await session.scalar(select(InventoryReservation))
        payments = list((await session.scalars(select(PaymentAttempt))).all())
        job = await session.scalar(select(FulfillmentJob))

    assert order is not None and order.status == "payment_failed"
    assert stock is not None and stock.on_hand == 20 and stock.reserved == 0
    assert reservation is not None and reservation.status == "released"
    assert len(payments) == 1 and payments[0].outcome == "declined"
    assert job is not None and job.state == "failed"


@pytest.mark.asyncio
async def test_fault_control_is_hidden_when_disabled() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await client.post(
            "/__dev/experiments",
            headers={"x-lab-fault-token": "anything"},
            json={
                "kind": "http_500",
                "target": "order-api",
                "ttl_seconds": 5,
                "value": 0,
            },
        )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_database_initializer_seeds_only_missing_inventory() -> None:
    await initialize_database()
    await initialize_database()
    async with SessionFactory() as session:
        rows = list((await session.scalars(select(InventoryItem))).all())
    assert {row.sku for row in rows} == {"SKU-ALPHA", "SKU-BETA"}


@pytest.mark.asyncio
async def test_insufficient_inventory_is_terminal_and_does_not_charge() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await client.post(
            "/api/orders",
            headers={"Idempotency-Key": "not-enough-stock"},
            json={"items": [{"sku": "SKU-BETA", "quantity": 12}]},
        )
    order_id = uuid.UUID(response.json()["id"])

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        order = await session.get(Order, order_id)
        job = await session.scalar(select(FulfillmentJob))
        payment = await session.scalar(select(PaymentAttempt))
    assert order is not None and order.status == "inventory_failed"
    assert job is not None and job.state == "failed"
    assert payment is None


@pytest.mark.asyncio
async def test_notification_error_retries_without_undoing_fulfillment() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "notification-retry", 1)
    order_id = uuid.UUID(response.json()["id"])

    async with SessionFactory() as session:
        session.add(
            FaultExperiment(
                kind="http_500",
                target="notification",
                value=0,
                expected_failure="Notification endpoint returns HTTP 500.",
                recovery_condition="Cancel the fault and retry the job.",
                expires_at=datetime.now(UTC) + timedelta(seconds=30),
                actor_label="test",
            )
        )
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is True

        async with SessionFactory() as session:
            order = await session.get(Order, order_id)
            job = await session.scalar(select(FulfillmentJob))
            fault = await session.scalar(select(FaultExperiment))
            notification = await session.scalar(select(NotificationAttempt))
            assert order is not None and order.status == "fulfilled"
            assert job is not None and job.state == "retry"
            assert fault is not None and notification is not None
            fault.state = "cancelled"
            job.available_at = datetime.now(UTC)
            await session.commit()

        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
        notification = await session.scalar(select(NotificationAttempt))
        order = await session.get(Order, order_id)
    assert order is not None and order.status == "fulfilled"
    assert job is not None and job.state == "completed"
    assert notification is not None
    assert notification.state == "sent"
    assert notification.attempt_number == 2


@pytest.mark.asyncio
async def test_fault_controls_require_the_configured_random_token(monkeypatch) -> None:
    monkeypatch.setattr(
        faults,
        "settings",
        replace(faults.settings, faults_enabled=True, fault_token="test-only-secret"),
    )
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        denied = await client.post(
            "/__dev/experiments",
            headers={"x-lab-fault-token": "wrong"},
            json={
                "kind": "latency",
                "target": "order-api",
                "ttl_seconds": 5,
                "value": 20,
            },
        )
        accepted = await client.post(
            "/__dev/experiments",
            headers={"x-lab-fault-token": "test-only-secret"},
            json={
                "kind": "latency",
                "target": "order-api",
                "ttl_seconds": 5,
                "value": 20,
            },
        )
    assert denied.status_code == 403
    assert accepted.status_code == 201
    assert "test-only-secret" not in accepted.text


@pytest.mark.asyncio
async def test_inventory_reservation_is_idempotent() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        order_response = await make_order(client, "reservation-idempotency", 2)
    order_id = order_response.json()["id"]
    reservation_payload = {
        "order_id": order_id,
        "sku": "SKU-ALPHA",
        "quantity": 2,
    }

    async with httpx.AsyncClient(
        transport=ASGITransport(app=inventory_app),
        base_url="http://inventory",
    ) as client:
        first = await client.post(
            "/internal/reservations",
            json=reservation_payload,
        )
        repeated = await client.post(
            "/internal/reservations",
            json=reservation_payload,
        )

    async with SessionFactory() as session:
        stock = await session.get(InventoryItem, "SKU-ALPHA")
        reservations = list((await session.scalars(select(InventoryReservation))).all())

    assert first.status_code == repeated.status_code == 200
    assert first.json() == repeated.json()
    assert stock is not None and stock.reserved == 2
    assert len(reservations) == 1


@pytest.mark.asyncio
async def test_payment_authorization_is_idempotent() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        order_response = await make_order(client, "payment-idempotency", 1)
    order_id = order_response.json()["id"]

    async with httpx.AsyncClient(
        transport=ASGITransport(app=payment_app),
        base_url="http://payment",
    ) as client:
        first = await client.post(
            "/internal/payments/authorize",
            json={"order_id": order_id, "idempotency_key": "stable-payment-key"},
        )
        repeated = await client.post(
            "/internal/payments/authorize",
            json={"order_id": order_id, "idempotency_key": "stable-payment-key"},
        )

    async with SessionFactory() as session:
        attempts = list((await session.scalars(select(PaymentAttempt))).all())

    assert first.status_code == repeated.status_code == 200
    assert first.json() == repeated.json()
    assert len(attempts) == 1


@pytest.mark.asyncio
async def test_worker_retries_transient_dependency_error_and_recovers() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "worker-retry-recovery", 1)
    order_id = uuid.UUID(response.json()["id"])

    async with SessionFactory() as session:
        fault = FaultExperiment(
            kind="http_500",
            target="inventory",
            value=0,
            expected_failure="Inventory endpoint returns HTTP 500.",
            recovery_condition="Cancel the fault and retry the job.",
            expires_at=datetime.now(UTC) + timedelta(seconds=30),
            actor_label="test",
        )
        session.add(fault)
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is True
        async with SessionFactory() as session:
            job = await session.scalar(select(FulfillmentJob))
            stored_fault = await session.get(FaultExperiment, fault.id)
            assert job is not None and job.state == "retry"
            assert job.last_error_category == "dependency_http_error"
            assert stored_fault is not None
            stored_fault.state = "cancelled"
            job.available_at = datetime.now(UTC)
            await session.commit()

        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
        order = await session.get(Order, order_id)
    assert job is not None and job.state == "completed" and job.attempt_count == 2
    assert order is not None and order.status == "fulfilled"


@pytest.mark.asyncio
async def test_worker_reclaims_only_expired_job_leases() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "worker-lease-recovery", 1)
    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
        assert job is not None
        job.state = "running"
        job.attempt_count = 1
        job.lease_owner = "stale-worker"
        job.lease_expires_at = datetime.now(UTC) + timedelta(seconds=30)
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is False
        async with SessionFactory() as session:
            job = await session.scalar(select(FulfillmentJob))
            assert job is not None and job.attempt_count == 1
            job.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
            await session.commit()
        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
    assert job is not None and job.state == "completed" and job.attempt_count == 2


@pytest.mark.asyncio
async def test_expired_fault_is_marked_and_process_metrics_are_exposed(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        faults,
        "settings",
        replace(faults.settings, faults_enabled=True, fault_token="test-only-secret"),
    )
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        created = await client.post(
            "/__dev/experiments",
            headers={"x-lab-fault-token": "test-only-secret"},
            json={
                "kind": "latency",
                "target": "order-api",
                "ttl_seconds": 5,
                "value": 20,
            },
        )
        experiment_id = created.json()["id"]
        async with SessionFactory() as session:
            experiment = await session.get(FaultExperiment, uuid.UUID(experiment_id))
            assert experiment is not None
            experiment.expires_at = datetime.now(UTC) - timedelta(seconds=1)
            await session.commit()

        expired = await client.get(
            f"/__dev/experiments/{experiment_id}",
            headers={"x-lab-fault-token": "test-only-secret"},
        )
        await client.get("/health/live")
        metrics_response = await client.get("/metrics")

    assert expired.status_code == 200
    assert expired.json()["state"] == "expired"
    assert b"verification_process_cpu_seconds" in metrics_response.content
    assert b"verification_process_resident_memory_bytes" in metrics_response.content


@pytest.mark.asyncio
async def test_worker_stop_fault_pauses_and_clears() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "worker-pause-recovery", 1)
    async with SessionFactory() as session:
        session.add(
            FaultExperiment(
                kind="worker_stopped",
                target="worker",
                value=0,
                expected_failure="Ready job age and queue depth increase.",
                recovery_condition="Cancel the fault and drain the queue.",
                expires_at=datetime.now(UTC) + timedelta(seconds=30),
                actor_label="test",
            )
        )
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is False
        async with SessionFactory() as session:
            job = await session.scalar(select(FulfillmentJob))
            fault = await session.scalar(
                select(FaultExperiment).where(FaultExperiment.kind == "worker_stopped")
            )
            assert job is not None and job.state == "ready"
            assert fault is not None
            fault.state = "cancelled"
            await session.commit()

        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
        order = await session.get(Order, uuid.UUID(response.json()["id"]))
    assert job is not None and job.state == "completed"
    assert order is not None and order.status == "fulfilled"


@pytest.mark.asyncio
async def test_processing_backlog_fault_pauses_claims() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        await make_order(client, "backlog-recovery", 1)
    async with SessionFactory() as session:
        session.add(
            FaultExperiment(
                kind="processing_backlog",
                target="worker",
                value=0,
                expected_failure="Ready queue is held while backlog fault is active.",
                recovery_condition="Cancel the fault and process queued jobs.",
                expires_at=datetime.now(UTC) + timedelta(seconds=30),
                actor_label="test",
            )
        )
        await session.commit()

    async with httpx.AsyncClient(transport=ServiceDispatchTransport()) as service_client:
        assert await process_next_job(service_client) is False
        async with SessionFactory() as session:
            fault = await session.scalar(
                select(FaultExperiment).where(
                    FaultExperiment.kind == "processing_backlog"
                )
            )
            assert fault is not None
            fault.state = "cancelled"
            await session.commit()
        assert await process_next_job(service_client) is True


@pytest.mark.asyncio
async def test_downstream_timeout_retries_then_recovers() -> None:
    async with httpx.AsyncClient(
        transport=ASGITransport(app=order_app),
        base_url="http://order-api",
    ) as client:
        response = await make_order(client, "downstream-timeout-recovery", 1)
    async with SessionFactory() as session:
        session.add(
            FaultExperiment(
                kind="downstream_timeout",
                target="notification",
                value=0,
                expected_failure="Caller observes a retryable dependency timeout.",
                recovery_condition="Cancel the fault and retry the notification.",
                expires_at=datetime.now(UTC) + timedelta(seconds=30),
                actor_label="test",
            )
        )
        await session.commit()

    async with httpx.AsyncClient(
        transport=ServiceDispatchTransport(),
        timeout=2,
    ) as service_client:
        assert await process_next_job(service_client) is True
        async with SessionFactory() as session:
            job = await session.scalar(select(FulfillmentJob))
            fault = await session.scalar(
                select(FaultExperiment).where(
                    FaultExperiment.kind == "downstream_timeout"
                )
            )
            assert job is not None and job.state == "retry"
            assert job.last_error_category == "dependency_timeout"
            assert fault is not None
            fault.state = "cancelled"
            job.available_at = datetime.now(UTC)
            await session.commit()

        assert await process_next_job(service_client) is True

    async with SessionFactory() as session:
        job = await session.scalar(select(FulfillmentJob))
        order = await session.get(Order, uuid.UUID(response.json()["id"]))
    assert job is not None and job.state == "completed"
    assert order is not None and order.status == "fulfilled"
