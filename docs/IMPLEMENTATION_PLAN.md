# Tomato Live — Implementation Plan

Incremental stages. Each stage requires tests and verification before moving to the next.

| Stage | Scope | Status |
|---|---|---|
| **Stage 0** | Workspace audit & contract capture | DONE |
| **Stage 1** | Foundation (Git, Python 3.12 + uv, FastAPI health/ready/docs, SQLAlchemy 2.0 dual engines, Alembic, Redis lifecycle, Celery config + ping task, Docker Compose, docs, tests) | DONE |
| **Stage 2** | Actors, Auth (JWT), RBAC guards, migration `0001_create_actors_tables`, and gated `POST /api/eval/actors` | DONE |
| **Stage 3** | Orders domain, idempotency, state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`), cancellation rules, `order_status_history`, signed `POST /api/payments/webhook` (`0002_create_orders_and_webhooks`), and `dispatch.enqueue_order` stub | DONE |
| **Stage 4** | High-frequency rider location ingestion (`POST/GET /api/riders/{id}/location`, 0 DB queries), Redis GEO (`GEOADD`/`GEOSEARCH`), 60s heartbeat expiry, Pub/Sub fan-out hook, and Celery Beat `locations.prune_stale_riders` (30s) | DONE |
| **Stage 5** | Race-safe async Celery dispatch (`0003_create_dispatch_offers`), Redis distributed lock, partial unique indexes, strict `orders -> riders -> dispatch_offers` lock order, 30s expiry + 5s Beat sweeper, `GET /api/riders/{id}/offers`, atomic accept/decline, and G1 concurrency tests | DONE |
| **Stage 6** | Live SSE tracking (`GET /api/orders/{id}/track`) with Redis Pub/Sub & dynamic Haversine ETA, and tool-grounded AI Support (`POST /api/support/ask`) with Gemini function-calling + deterministic fallback | DONE |
| **Stage 7** | Bonus features (+30 pts: Redis Lua sliding-window rate limiting, spatial surge-aware dispatch + `GET /api/dispatch/surge`, 2-order route batching + migration `0004_surge_and_batching`) and standalone load simulator (`scripts/simulate.py`) | DONE |
| **Stage 8** | Production Docker + Caddy HTTPS config (`Caddyfile`, `docker-compose.prod.yml`), idempotent demo seeder (`scripts/seed_demo.py`), competition `README.md` & `ARCHITECTURE.md`, security & hygiene audit | DONE (pending commit) |
