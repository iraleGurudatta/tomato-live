# Tomato Live — Architecture

> **Stage:** Foundation only. Business domain features (orders, payments, dispatch, rider telemetry, SSE tracking, AI support, evaluation actors) are **NOT IMPLEMENTED** yet.

For the full design reference inside `docs/`, see:
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- [`docs/API_CONTRACT.md`](docs/API_CONTRACT.md)
- [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md)

## High-Level Approach: Modular Monolith

Tomato Live is structured as a modular monolith targeting ~50,000 orders/day in a single city (~0.6 orders/sec average, bursty during meal peaks). This keeps operational complexity low while preserving strict internal boundaries for testing and the 20-minute technical walkthrough:

```text
HTTP / SSE Clients
        │
        ▼
  FastAPI API Layer (app/api/routes/)          [async I/O]
        │
        ▼
  Future Domain Services (business rules)      [pure Python, no FastAPI imports]
        │
   ┌────┴──────────────────────┐
   ▼                           ▼
PostgreSQL (source of truth)  Redis (hot geo, pub/sub, broker)
   ▲                           ▲
   └──── Celery Worker / Beat ─┘               [sync DB session]
```

## Layer Responsibilities

| Layer | Responsibility |
|---|---|
| `app/main.py` | FastAPI factory, lifespan init/teardown, exception handler registration, OpenAPI at `/docs` |
| `app/core/` | Typed Pydantic `Settings`, structured JSON logging, uniform error envelopes |
| `app/database/` | SQLAlchemy 2.0 `DeclarativeBase` (with deterministic naming conventions), async engine/session (API), sync engine/session (Celery/Alembic) |
| `app/infrastructure/redis/` | Async Redis client lifecycle + readiness probe; placeholders for future GEO & Pub/Sub adapters |
| `app/infrastructure/celery/` | Celery app (Redis broker/backend, JSON serialization, UTC, late ack, retries), Beat process, minimal `health.ping` task |
| `app/api/routes/` | Thin route handlers (`GET /health`, `GET /ready` in this stage) |
| `migrations/` | Alembic environment bound to `Base.metadata` and `DATABASE_URL_SYNC` |

## Async FastAPI vs. Sync Celery Database Boundary

- **FastAPI** uses `create_async_engine` with **`asyncpg`** so concurrent HTTP and SSE requests do not block the event loop.
- **Celery workers** and **Alembic** use `create_engine` with **`psycopg` v3** (synchronous) so worker tasks never create or leak asyncio event loops across preforked worker processes.
- On `worker_process_shutdown`, Celery disposes any opened synchronous engine pool cleanly.

## Backing Service Responsibilities

- **PostgreSQL 16 (System of Record):** Authoritative state for users/actors, orders, payments, rider capacity, offers, status history, and future transactional outbox rows.
- **Redis 7 (Hot State & Messaging):**
  - DB `0`: Application cache, future Redis GEO rider index (`GEOADD`/`GEOSEARCH`), freshness timestamps, Pub/Sub fan-out for SSE.
  - DB `1`: Celery broker.
  - DB `2`: Celery result backend.
- **Celery Worker & Beat:** Asynchronous dispatch execution, offer expiry sweeps (30s TTL), rider staleness checks (60s TTL), and retries. Beat runs as a separate container from workers to guarantee single-scheduler semantics.

## Planned Business Modules & Event/Outbox Architecture (NOT IMPLEMENTED)

1. **Auth & Evaluation Actors:** JWT auth + gated `POST /api/eval/actors` (`ENABLE_EVAL_ENDPOINTS=true`).
2. **Order & Payment Lifecycle:** `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + explicit cancellation rules; HMAC-SHA256 webhook verification (`X-Signature: t=<unix_ts>,v1=<hex>` over `<ts>.<raw_body>`).
3. **Rider Telemetry & Redis GEO:** ~5s heartbeat ingestion, 60s offline cutoff.
4. **Transactional Outbox + Async Dispatch:** Persist order-ready/dispatch events in PostgreSQL within the same transaction as order state changes, then publish asynchronously to Celery so payment/state commits are never lost if Redis blips. Guarantee at-most-one active rider assignment and capacity enforcement via PostgreSQL row-level locking/constraints.
5. **Offer Lifecycle:** 30s expiry, atomic acceptance (`POST /api/riders/{id}/offers/{offerId}/accept`).
6. **Real-Time Tracking (SSE):** `GET /api/orders/{id}/track` backed by Redis Pub/Sub with keepalive heartbeats.
7. **AI Support:** `POST /api/support/ask` retrieving real order data via controlled backend tools with deterministic fallback.

## Security Considerations

- Zero hardcoded secrets in code or Git; secrets use `SecretStr` to prevent accidental `repr()`/log leakage.
- `.env` is excluded via `.gitignore` and `.dockerignore`.
- Readiness endpoint (`/ready`) reports only `ok` / `unavailable` without exposing DSNs, hosts, or exception traces.
- Payment webhook signature checks must use `hmac.compare_digest` over the exact raw request body bytes and validate timestamp tolerance against replay attacks.
- Evaluation endpoints must fail closed unless `ENABLE_EVAL_ENDPOINTS=true`.
- Containers run as non-root `appuser`.
- Database migrations execute as an explicit single-runner release step, never concurrently across API replicas.
