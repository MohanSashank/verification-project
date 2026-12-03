from __future__ import annotations

import time
from collections.abc import AsyncIterator

from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode
from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from lab.metrics import database_operation_seconds
from lab.settings import settings
from lab.telemetry import record_database_operation, record_dependency_error


class Base(DeclarativeBase):
    pass


engine_options: dict[str, object] = {"pool_pre_ping": True}
if settings.database_url.startswith("sqlite"):
    engine_options["connect_args"] = {"check_same_thread": False}
    if ":memory:" in settings.database_url:
        from sqlalchemy.pool import StaticPool

        engine_options["poolclass"] = StaticPool

engine = create_async_engine(settings.database_url, **engine_options)
SessionFactory = async_sessionmaker(engine, expire_on_commit=False)


@event.listens_for(engine.sync_engine, "before_cursor_execute")
def _before_cursor_execute(
    _connection: object,
    _cursor: object,
    statement: str,
    _parameters: object,
    context: object,
    _executemany: bool,
) -> None:
    operation = statement.lstrip().split(maxsplit=1)[0].upper() if statement else "OTHER"
    setattr(context, "_lab_db_started_at", time.perf_counter())
    setattr(context, "_lab_db_operation", operation)
    span = trace.get_tracer("verification-lab.database").start_span("db.query")
    span.set_attribute(
        "db.system",
        "postgresql" if settings.database_url.startswith("postgresql") else "sqlite",
    )
    span.set_attribute("db.operation.name", operation)
    setattr(context, "_lab_db_span", span)


@event.listens_for(engine.sync_engine, "after_cursor_execute")
def _after_cursor_execute(
    _connection: object,
    _cursor: object,
    _statement: str,
    _parameters: object,
    context: object,
    _executemany: bool,
) -> None:
    started_at = getattr(context, "_lab_db_started_at", None)
    if started_at is not None:
        duration = time.perf_counter() - started_at
        operation = getattr(context, "_lab_db_operation", "OTHER")
        database_operation_seconds.labels(
            settings.service_name,
            operation,
        ).observe(duration)
        record_database_operation(operation, duration)
    span = getattr(context, "_lab_db_span", None)
    if span is not None:
        span.end()


@event.listens_for(engine.sync_engine, "handle_error")
def _database_error(error_context: object) -> None:
    execution_context = getattr(error_context, "execution_context", None)
    span = getattr(execution_context, "_lab_db_span", None)
    if span is not None:
        span.set_status(Status(StatusCode.ERROR))
        span.end()
    original = getattr(error_context, "original_exception", None)
    record_dependency_error(
        settings.service_name,
        "database",
        type(original).__name__ if original is not None else "database_error",
    )


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionFactory() as session:
        yield session


async def create_schema() -> None:
    from lab import models  # noqa: F401

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)


async def close_database() -> None:
    await engine.dispose()
