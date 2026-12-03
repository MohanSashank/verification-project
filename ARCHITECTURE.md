# OpsPilot Verification Lab — Architecture

## Status and scope

The architecture was reviewed and approved for implementation in the ignored
`verification-lab/` folder. No OpsPilot application code or runtime
configuration is changed by the lab. Shared Collector/network changes remain
separate and require approval.

The verification lab is a small, disposable order-and-fulfillment workload for
testing OpsPilot. It is not a production commerce system. Test data is
synthetic; payment is simulated; no real customer notification or payment
provider is called.

## 1. Architecture diagram

```mermaid
flowchart LR
  Client["Local test client"]

  subgraph Lab["Verification Lab Compose project"]
    API["Order API / coordinator"]
    INV["Inventory service"]
    PAY["Payment simulator"]
    WORKER["Fulfillment worker"]
    NOTIFY["Notification simulator"]
    DB[("Lab PostgreSQL\norders, stock, jobs, attempts")]
    FAULT["Development fault controls\nbuilt into services; disabled by default"]
    API -->|create order and durable job| DB
    WORKER -->|claim/retry job| DB
    WORKER -->|reserve/release| INV
    INV --> DB
    WORKER -->|authorize idempotently| PAY
    WORKER -->|fulfill and notify| NOTIFY
    Client --> API
    Client -. authorized test controls .-> FAULT
  end

  subgraph Existing["Existing OpsPilot observability stack"]
    COLLECTOR["Existing OTLP Collector"]
    PROM["Prometheus"]
    LOKI["Loki"]
    TEMPO["Tempo"]
    GRAFANA["Grafana"]
    ALERT["Alertmanager"]
    COLLECTOR --> TEMPO
    COLLECTOR --> PROM
    COLLECTOR --> LOKI
    PROM --> GRAFANA
    LOKI --> GRAFANA
    TEMPO --> GRAFANA
    PROM --> ALERT
  end

  API -. OTLP traces, metrics, logs .-> COLLECTOR
  INV -. OTLP traces, metrics, logs .-> COLLECTOR
  PAY -. OTLP traces, metrics, logs .-> COLLECTOR
  WORKER -. OTLP traces, metrics, logs .-> COLLECTOR
  NOTIFY -. OTLP traces, metrics, logs .-> COLLECTOR
```

**Connectivity prerequisite:** the existing Collector configuration currently
accepts OTLP/HTTP traces on port 4318 and exports traces to Tempo. It has no
metrics or logs pipeline, and its port is not published to the host. A
separate Compose project therefore cannot safely reach it using service DNS
today. Before implementation, agree on a dedicated, internal Docker network
shared only by the lab and the Collector. The Collector would be dual-homed:
on its current network for existing backends, and on the dedicated lab
telemetry network for lab ingress. Extend its pipelines for metrics and logs
only after review. Do not join the lab to the broad OpsPilot default network,
publish the Collector publicly, or attach the lab to the Docker socket
network.

## 2. Component responsibilities

| Component | Responsibility | State and boundaries |
| --- | --- | --- |
| Order API / coordinator | Validate requests, create/retrieve orders, coordinate inventory reservation, expose order status and health. | Owns order lifecycle rows. Local-only HTTP API; no payment credentials. |
| Inventory service | Read SKU availability, reserve stock atomically, release reservations on terminal failures, expose database contention. | Owns stock and reservation transitions in the single lab database. Uses row locks and idempotent reservation keys. |
| Payment simulator | Deterministically authorize or decline synthetic payments; optionally simulate timeout or dependency failure. | Owns payment-attempt rows. Accepts an order-scoped idempotency key. Never stores card numbers or contacts a real payment system. |
| Fulfillment worker | Poll durable jobs, claim leases, perform payment and fulfillment steps, retry transient errors, and publish status through the database. | One or a small configurable number of replicas. No broker or Docker socket. |
| Notification simulator | Record synthetic notification attempts and injected downstream errors. | Does not send email, SMS, push notifications, or other external messages. |
| Lab PostgreSQL | Persist orders, inventory, reservations, payment attempts, jobs, notifications, and fault experiment audit records. | One database for the lab only; never reuse OpsPilot application tables or credentials. |
| Existing OTEL Collector | Receive telemetry and route it to the existing observability backends. | Shared through a dedicated internal telemetry network only after the network/pipeline prerequisite is approved. |

Use one small Python image with different service commands. Keep service
boundaries because they create useful network, retry, and dependency failure
scenarios; do not split into further services without a test requirement.

## 3. Service communication and order flow

1. A local client submits `POST /api/orders` with an idempotency key and
   synthetic SKU/quantity items.
2. The Order API validates the request and, in one database transaction,
   creates an order in `inventory_pending` and its durable workflow job. It
   returns `202` without holding the request open for payment or fulfillment.
3. The Fulfillment worker claims the job and asks Inventory to reserve each
   item using the order ID as the reservation idempotency key. Inventory
   locks stock rows, checks availability, and creates reservations
   atomically. Repeated calls return the existing reservation instead of
   subtracting stock twice.
4. If reservation succeeds, the worker advances the order to
   `payment_pending` and authorizes payment with an order-scoped idempotency
   key. A decline releases inventory and moves the order to `payment_failed`;
   a transient timeout retries with bounded backoff.
5. On payment success, the worker marks the order `fulfillment_pending`,
   completes the simulated fulfillment, and requests a notification.
6. Notification failures retry independently. A notification problem does
   not undo a successful payment or completed fulfillment.
7. If the worker crashes after a service commits but before the job advances,
   its lease expires and the retry repeats the idempotent service request.
   The workflow is at-least-once with idempotent effects, not exactly once.
8. The API returns the current persisted status. Clients poll status; no
   websocket or broker is needed for this test workload.

Suggested order states: `inventory_pending`, `payment_pending`,
`fulfillment_pending`, `fulfilled`, `inventory_failed`, `payment_failed`,
`cancelled`. Keep notification delivery state separate from order fulfillment
state.

## 4. Database design

Use one lab-only PostgreSQL database and one migration history. A lab-owned
PostgreSQL container is the safest default because database-outage and restart
experiments must not affect OpsPilot or any developer database. It is the
application's one required database, not an additional broker or analytics
store. Keep its image and data volume within the lab Compose project/profile.

| Table | Important fields and constraints |
| --- | --- |
| `orders` | `id`, unique `idempotency_key`, status, timestamps, failure category; indexes on status and `created_at`. |
| `order_items` | `order_id`, SKU, quantity, unit test price; unique `(order_id, sku)` if duplicate line items are merged at validation. |
| `inventory_items` | SKU primary key, `on_hand`, `reserved`, `updated_at`; checks `on_hand >= 0`, `reserved >= 0`, and `reserved <= on_hand`. |
| `inventory_reservations` | Unique `(order_id, sku)`, quantity, status, timestamps; rows preserve reserve/release history. |
| `payment_attempts` | Unique idempotency key, order ID, outcome, attempt number, safe failure category, timestamps; no payment instrument data. |
| `fulfillment_jobs` | Order ID, state, attempt count, `available_at`, lease owner/expiry, last safe error; indexes for ready-job claims and expired leases. |
| `notification_attempts` | Order ID, channel label (synthetic only), state, attempt count, next retry time, safe failure category. |
| `fault_experiments` | Experiment ID, allowlisted fault kind, target component, start/expiry, actor label, expected failure/recovery, observed result; never store the fault token. |

The worker claims jobs in a short transaction with `FOR UPDATE SKIP LOCKED`,
sets a lease, commits, then performs HTTP calls outside the transaction.
Every side effect uses an idempotency key. Use bounded retries and transition
jobs to a visible terminal/dead-letter state after the retry limit. This is
at-least-once processing with idempotent handlers, not an exactly-once claim.

## 5. API contract outline

### Public-to-lab API

| Method and path | Purpose |
| --- | --- |
| `POST /api/orders` | Create an order. Requires `Idempotency-Key`; returns `202` with order ID and current state. |
| `GET /api/orders/{order_id}` | Retrieve state, item summary, and safe failure reason. |
| `GET /health/live` | Process liveness only. |
| `GET /health/ready` | Readiness including lab database availability. |
| `GET /metrics` | Prometheus exposition endpoint for local fallback/scraping. |

### Internal service APIs

| Service | Example operations |
| --- | --- |
| Inventory | `GET /internal/inventory/{sku}`, `POST /internal/reservations`, `POST /internal/reservations/{order_id}/release` |
| Payment simulator | `POST /internal/payments/authorize`, `GET /internal/payments/{order_id}` |
| Notification simulator | `POST /internal/notifications`, `GET /internal/notifications/{order_id}` |
| Worker | Health and metrics endpoints; no customer-facing mutation API. |

All internal endpoints are bound to the lab network and require service-level
request validation. Only the Order API is published to host loopback.

### Development-only fault controls

`POST /__dev/experiments` accepts a predefined fault name, target, duration,
and optional scenario ID. `GET /__dev/experiments/{id}` reports active/expired
state and observed outcome; `DELETE /__dev/experiments/{id}` clears it.
These routes exist only when an explicit development setting is enabled,
require a separately supplied random token, accept only an allowlist, enforce
a short maximum TTL, and are never exposed on a public interface. Do not put
the token in the repository, logs, traces, or telemetry attributes.

## 6. Asynchronous processing

Use PostgreSQL `fulfillment_jobs` as the durable queue. It avoids adding Redis,
RabbitMQ, Kafka, or another broker and gives the lab realistic locking,
backlog, retry, lease-expiry, and restart behavior.

* Create the initial order and `inventory_pending` job in the same transaction.
  Advance the job's stage only after each idempotent dependency operation has
  succeeded.
* Poll at a modest interval; claim a bounded batch with `SKIP LOCKED`.
* Persist leases and attempt counters so another worker can recover expired
  work after a process restart.
* Apply exponential backoff with a cap and jitter; classify transient versus
  permanent failures. Keep exhausted jobs visible for inspection.
* Keep each network call outside database transactions. Make payment,
  reservation, fulfillment, and notification handling idempotent.
* Expose queue depth, oldest ready-job age, active leases, retries, terminal
  failures, and worker heartbeat.

For the first version, one worker replica is sufficient. Scale to two only
when explicitly testing concurrent claims.

## 7. OpenTelemetry instrumentation

Instrument all services with the same OpenTelemetry SDK conventions and
resource attributes:

* `service.name` (`verification-order-api`, `verification-inventory`,
  `verification-payment`, `verification-fulfillment`,
  `verification-notification`), `service.version`, `deployment.environment`,
  and a lab marker such as `app.namespace=opspilot-verification-lab`.
* FastAPI server spans, SQLAlchemy/driver spans, and HTTP client spans for
  service-to-service requests. Create manual worker/job spans around claim,
  payment, fulfillment, retry, and notification work.
* Propagate W3C `traceparent`/`tracestate` through HTTP calls and persist only
  the trace ID on a job when work crosses the asynchronous boundary; start a
  worker span linked to the originating trace rather than holding an HTTP
  request open.
* Emit structured JSON logs to stdout. Add trace ID and span ID from the
  active OTel context, plus service, environment, order ID, job ID, and
  experiment ID where applicable. Exclude secrets, authorization headers,
  synthetic customer contact details, and full request bodies.
* Record HTTP request count, status/error count, and duration histograms;
  database operation duration/errors; dependency duration/errors/timeouts;
  orders by terminal status; inventory reservation outcomes; job queue depth,
  age, retries, and processing duration; worker heartbeat; and notification
  outcomes. Use bounded labels: do not use order IDs, trace IDs, or arbitrary
  SKU values as metric labels.
* Set sampling and batch limits appropriate for a small local test. Preserve
  all fault-experiment traces during short test windows if tail sampling is
  not available.

## 8. Existing monitoring integration

| Signal | Proposed path | Current constraint |
| --- | --- | --- |
| Traces | Lab services export OTLP/HTTP to `otel-collector:4318`; Collector exports to Tempo. | Implemented with a dedicated internal shared telemetry network and no host-published Collector port. |
| Metrics | Services export OTLP metrics to the Collector; Collector exposes a Prometheus scrape endpoint on the internal network. | Implemented; Prometheus scrapes the Collector on `otel-collector:8889`. |
| Logs | Services emit OTLP logs with trace/span correlation to the Collector; Collector exports to Loki using its OTLP endpoint. | Implemented; Loki remains reachable only through the existing internal Docker network. |
| Dashboards/alerts | Add lab-specific Grafana dashboard panels and Alertmanager rules with `app.namespace`/`service.name` filters. | Do not mix lab alerts with OpsPilot application alerts by default; route lab notifications only to the existing local test receiver. |

Use a unique service-name prefix and namespace on every metric, log, and span.
This keeps the synthetic workload distinguishable in shared Grafana and
prevents test labels from being mistaken for OpsPilot production telemetry.
If the telemetry network/pipeline prerequisite is not approved, the lab can
still expose local `/metrics` and stdout JSON logs, but central collection
acceptance must be marked blocked rather than claimed as working.

## 9. Fault injection and acceptance scenarios

Fault injection is a development-only control plane inside the lab
application, not a feature in OpsPilot. Every experiment has a start time,
fixed TTL, target, known expected failure, and measurable recovery condition.
The control plane never calls the Docker API.

| Fault | Injection boundary | Expected failure | Recovery condition |
| --- | --- | --- | --- |
| HTTP 500 | Allowlisted Order API or internal service request | Client receives safe 5xx; error counter and trace identify failing service. | Disable/expire fault; subsequent request succeeds and error rate returns to baseline. |
| Artificial latency | Delay one named handler within a strict maximum | Latency histogram and dependent span grow; request may exceed client timeout. | Delay expires and latency returns to baseline. |
| Downstream timeout | Payment or notification simulator delays beyond caller timeout | Caller records timeout; job retries without duplicate payment or notification. | Dependency responds; job completes within retry budget. |
| Database unavailable | Stop only the lab-owned DB container, or use a DB failpoint for a narrower test | Readiness fails and requests return bounded errors; no false success is recorded. | Restart lab DB; readiness returns and leased jobs recover. |
| Payment failures | Deterministic decline or bounded transient failure mode | Order moves to payment-failed or remains retryable; stock is released only for terminal decline. | Clear fault; retryable jobs complete exactly once by idempotency. |
| Worker stopped | Operator stops the lab worker service; no API-triggered Docker control | Ready-job age/backlog rises while API remains usable. | Restart worker; backlog drains and lease recovery works. |
| Processing backlog | Pause worker consumption or enqueue a bounded batch | Queue depth/oldest age alert rises without unbounded data generation. | Resume worker; queue returns below threshold within the scenario limit. |
| CPU saturation | Bounded CPU loop in a child task/process with hard duration and CPU limits | Worker/API latency rises and CPU metrics/alerts fire. | Timer kills workload; CPU and latency return to baseline. |
| Memory growth | Bounded, capped allocation in a child process with a strict limit | Memory metric rises; process may be OOM-killed within its own container. | Fault process exits; service restarts if needed and readiness recovers. |
| Container restart | Operator restarts only a named lab service | In-flight work may retry; no job or payment is duplicated. | Health check passes, worker leases recover, scenario reaches a terminal state. |

CPU, memory, and container-restart exercises are operator-invoked scenarios;
they are not callable from an unauthenticated application endpoint. Bound
duration, concurrency, and resource use so one experiment cannot destabilize
OpsPilot or the host.

## 10. Compose project and network isolation

* Give the lab its own Compose project name (for example
  `opspilot-verification-lab`) and its own internal backend network. Attach
  only the Order API to a separate ingress bridge so its loopback-published
  port works while all other services remain isolated. Do not merge Compose
  files or service DNS namespaces with OpsPilot.
* Keep PostgreSQL reachable only from lab services; do not attach it to the
  telemetry network or publish its port to the host.
* Publish only the Order API, bound to `127.0.0.1`; do not publish internal
  services or fault-control routes. The ingress bridge is not shared with
  OpsPilot; no other lab service is attached to it.
* Attach lab services to a dedicated internal telemetry network only after
  the existing Collector is explicitly attached to that same network. Attach
  no lab service to `docker-control`; mount no Docker socket.
* Avoid `container_name` so Compose project scoping and parallel cleanup remain
  predictable. Do not use shared fixed ports except the explicitly chosen
  loopback API port.
* Use project-scoped named volumes for the lab database only. Never mount or
  reuse OpsPilot data volumes.

## 11. Resource-conscious deployment strategy

* Reuse one slim Python image across the five application processes. Keep
  dependencies to FastAPI/Uvicorn, SQLAlchemy/PostgreSQL driver, HTTP client,
  process metrics, and required OpenTelemetry instrumentations/exporter. Pin
  versions during implementation.
* Put the API, inventory, payment simulator, worker, notification simulator,
  and the single lab PostgreSQL service in a `lab` profile. Support explicit
  service targets for smaller runs. Keep observability services out of the lab
  project because they already exist.
* Allow starting only the Order API plus required internal dependencies for
  basic API tests, or include worker/payment/notification for end-to-end
  scenarios. Do not start a second monitoring stack.
* Apply modest per-container CPU and memory limits. Start with one worker;
  use short telemetry retention and bounded database fixtures. Avoid generating
  large trace/log volumes. Use caps for app logs and experiment-generated data.
* The expected always-on lab footprint should be held to a few hundred MB of
  application processes plus the PostgreSQL cache; measure it during
  implementation before increasing limits. Keep several GB of disk free for
  existing Docker images and volumes.
* Provide explicit cleanup for lab data only. Never run broad Docker volume
  deletion commands and never target the OpsPilot Compose project.

## 12. Implementation phases and status

1. **Phase A — Isolation and contracts: complete.** The lab has its own ignored
   folder, Compose project, backend network, database, and synthetic-only
   workflow. The shared Collector network is intentionally separate.
2. **Phase B — Minimal vertical slice: complete.** Order creation, stock
   reservation, durable jobs, idempotency, retries, and worker restart
   recovery have been tested.
3. **Phase C — Simulated dependencies: complete.** Payment and Notification
   simulators are exercised in the live order-to-fulfillment path.
4. **Phase D — Central observability: live-tested.** Traces, JSON logs, local
   metrics, resource measurements, and health checks are present. The lab
   exports through the approved dedicated telemetry network; Tempo, Prometheus,
   and Loki received live lab telemetry.
5. **Phase E — Fault scenarios: implemented and unit-tested.** Fault controls
   are disabled by default, authenticated, bounded, and include HTTP 500,
   latency, downstream 504 timeout, payment decline, worker pause/backlog,
   worker/lease restart, CPU, and memory scenarios. The one-shot CPU and memory
   probes have hard limits.
6. **Phase F — OpsPilot verification: not started.** Connect the lab only
   through existing authorized integration paths after separate approval;
   verify project/environment separation and evidence citations without
   changing OpsPilot behavior.
