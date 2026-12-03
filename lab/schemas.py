from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class OrderItemInput(BaseModel):
    sku: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    quantity: int = Field(gt=0, le=20)


class OrderCreate(BaseModel):
    items: list[OrderItemInput] = Field(min_length=1, max_length=10)


class OrderItemView(BaseModel):
    sku: str
    quantity: int


class OrderView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    status: str
    failure_category: str | None
    created_at: datetime
    items: list[OrderItemView]


class StockView(BaseModel):
    sku: str
    on_hand: int
    reserved: int
    available: int


class ReservationRequest(BaseModel):
    order_id: uuid.UUID
    sku: str = Field(min_length=1, max_length=64)
    quantity: int = Field(gt=0, le=20)


class ReservationView(BaseModel):
    order_id: uuid.UUID
    sku: str
    quantity: int
    status: Literal["reserved", "released", "consumed"]


class PaymentRequest(BaseModel):
    order_id: uuid.UUID
    idempotency_key: str = Field(min_length=1, max_length=128)


class PaymentView(BaseModel):
    order_id: uuid.UUID
    outcome: Literal["authorized", "declined"]
    failure_category: str | None = None


class NotificationRequest(BaseModel):
    order_id: uuid.UUID
    idempotency_key: str = Field(min_length=1, max_length=128)


class NotificationView(BaseModel):
    order_id: uuid.UUID
    state: Literal["sent", "failed"]
    failure_category: str | None = None


FaultKind = Literal[
    "http_500",
    "latency",
    "downstream_timeout",
    "payment_failure",
    "worker_stopped",
    "processing_backlog",
    "cpu_saturation",
    "memory_growth",
]
FaultTarget = Literal[
    "order-api",
    "inventory",
    "payment",
    "worker",
    "notification",
]


class FaultCreate(BaseModel):
    kind: FaultKind
    target: FaultTarget
    ttl_seconds: int = Field(ge=1, le=60)
    value: int = Field(default=0, ge=0, le=10000)

    @model_validator(mode="after")
    def validate_target_and_value(self) -> FaultCreate:
        allowed_targets = {
            "http_500": {"order-api", "inventory", "payment", "notification"},
            "latency": {"order-api", "inventory", "payment", "notification"},
            "downstream_timeout": {"inventory", "payment", "notification"},
            "payment_failure": {"payment"},
            "worker_stopped": {"worker"},
            "processing_backlog": {"worker"},
            "cpu_saturation": {"order-api"},
            "memory_growth": {"order-api"},
        }
        if self.target not in allowed_targets[self.kind]:
            raise ValueError("Fault kind is not supported for the selected target")
        if self.kind == "latency" and not 1 <= self.value <= 3000:
            raise ValueError("Latency value must be between 1 and 3000 milliseconds")
        if self.kind == "cpu_saturation" and not 1 <= self.value <= 2:
            raise ValueError("CPU probe duration must be 1 or 2 seconds")
        if self.kind == "memory_growth" and not 1 <= self.value <= 16:
            raise ValueError("Memory probe size must be between 1 and 16 MB")
        return self


class FaultView(BaseModel):
    id: uuid.UUID
    kind: str
    target: str
    state: str
    value: int
    expected_failure: str
    recovery_condition: str
    expires_at: datetime
    observed_result: str | None
