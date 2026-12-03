# OpsPilot Verification Lab

This directory is intentionally excluded from the parent repository. It
contains the separately approved lab implementation, not OpsPilot application
code.

The order-processing simulation uses one PostgreSQL database and a
PostgreSQL-backed durable job table. Payment and notifications are simulated.
Only the Order API is published to host loopback. It is the only service on
the dedicated ingress bridge; the backend network remains internal. Fault
injection is disabled unless explicitly enabled with a local random token.

## Implementation and verification status

The isolated Compose stack is implemented and has been started locally. The
Order API is available at `http://127.0.0.1:18080`; its PostgreSQL-backed
order-to-fulfillment path has been exercised live.

Verified:

- All six long-running services reached healthy status; only the Order API is
  published, bound to host loopback.
- A live order completed through inventory, payment, fulfillment, and
  notification using Docker service DNS.
- Idempotent order requests, protected fault authorization, HTTP 500 injection
  and recovery, and bounded CPU/memory probes worked.
- A queued job completed after a worker stop/start; a completed order remained
  readable after PostgreSQL restarted, using the lab's named volume.
- Local Prometheus metrics include process CPU and resident-memory samples.
- `pytest`: 16 passed; Python compilation and Compose configuration validation
  passed.
- Shared OTLP traces, metrics, and logs are live through the dedicated
  `opspilot-telemetry` network. Tempo returned lab traces, Prometheus
  received lab HTTP/process metrics through `otel-collector:8889`, and Loki
  received lab JSON/access logs.

Fault injection is disabled in the local `.env` after the live experiments.
Generated local credentials stay in that ignored file and are not included
here.

The lab exports OTLP traces, metrics, and logs only through the dedicated
`opspilot-telemetry` internal network. It is not attached to the OpsPilot
default network or Docker-control network. The main Collector and Prometheus
configuration has been live-verified.

## Run and test

From this directory, start the lab and inspect its services with:

```text
docker compose --profile lab up --build -d
docker compose --profile lab ps
```

The local `.env` must contain a random PostgreSQL password; `.env.example` is
only a template. The API remains available at `http://127.0.0.1:18080`.

Run unit/workflow tests with `python -m pytest -q`. To stop the lab without
deleting its persistent database volume, run:

```text
docker compose --profile lab down
```

Do not add `-v` unless you intend to delete lab data.
