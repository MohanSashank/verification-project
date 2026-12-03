from __future__ import annotations

import asyncio
import sys

import uvicorn

def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(
            "Usage: python -m lab "
            "{init-db|order-api|inventory|payment|notification|worker}"
        )
    command = sys.argv[1]
    if command == "init-db":
        from lab.apps import initialize_database
        from lab.telemetry import shutdown_telemetry

        asyncio.run(initialize_database())
        shutdown_telemetry()
        return
    if command == "worker":
        from lab.worker import worker_app

        uvicorn.run(worker_app, host="0.0.0.0", port=8080, log_config=None)
        return
    if command not in {"order-api", "inventory", "payment", "notification"}:
        raise SystemExit(f"Unknown service: {command}")
    from lab.apps import create_service_app

    app = create_service_app(command)
    uvicorn.run(app, host="0.0.0.0", port=8080, log_config=None)


if __name__ == "__main__":
    main()
