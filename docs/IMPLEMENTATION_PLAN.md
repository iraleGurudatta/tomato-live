# Tomato Live — Implementation Plan

Incremental stages. Each stage requires tests and verification before moving to the next.

| Stage | Scope | Status |
|---|---|---|
| **Stage 0** | Workspace audit & contract capture | DONE |
| **Stage 1** | Foundation (Git, Python 3.12 + uv, FastAPI health/ready/docs, SQLAlchemy 2.0 dual engines, Alembic, Redis lifecycle, Celery config + ping task, Docker Compose, docs, tests) | DONE |
| **Stage 2** | Actors, Auth (JWT), RBAC guards, migration `0001_create_actors_tables`, and gated `POST /api/eval/actors` | DONE |
| **Stage 3** | Orders domain, idempotency, state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`), cancellation rules, `order_status_history`, signed `POST /api/payments/webhook` (`0002_create_orders_and_webhooks`), and `dispatch.enqueue_order` stub | DONE (pending commit) |
| **Stage 4** | Payment webhook HMAC-SHA256 verification (`POST /api/payments/webhook`), idempotency, payment-before-acceptance guard, transactional outbox | NOT STARTED |
| **Stage 5** | Rider location ingestion (`POST /api/riders/{id}/location`), Redis GEO indexing, 60s stale-rider cutoff | NOT STARTED |
| **Stage 6** | Asynchronous Celery dispatch, offer creation, 30s expiry (`Beat` sweep + DB guard), `GET /api/riders/{id}/offers`, atomic `POST /api/riders/{id}/offers/{offerId}/accept` (single-rider & capacity invariants) | NOT STARTED |
| **Stage 7** | Real-time tracking via Redis Pub/Sub + SSE (`GET /api/orders/{id}/track`) and ETA calculation | NOT STARTED |
| **Stage 8** | AI support (`POST /api/support/ask`) with controlled backend tool calls and deterministic fallback | NOT STARTED |
| **Stage 9** | Load testing (50k orders/day bursts), concurrency stress tests (double-accept, capacity overflow, webhook replay), final walkthrough docs | NOT STARTED |
