# Tomato Live

Production-oriented backend for **India AI Open 2026 Round 2 — Software Engineer (Backend)**.

Built with **Python 3.12 · FastAPI · PostgreSQL 16 · SQLAlchemy 2.0 · Alembic · Redis 7 (GEO, Pub/Sub, Locks, Rate Limit) · Celery (Worker + Beat) · Server-Sent Events (SSE) · Docker & Caddy HTTPS**.

## Live Deployment Links

| Resource | URL |
|---|---|
| **Live Base URL** | `https://tomato-live-y4b4.onrender.com` |
| **Interactive API Docs (Swagger)** | `https://tomato-live-y4b4.onrender.com/docs` |
| **OpenAPI JSON** | `https://tomato-live-y4b4.onrender.com/openapi.json` |
| **Health / Readiness** | `https://tomato-live-y4b4.onrender.com/health` · `https://tomato-live-y4b4.onrender.com/ready` |

*(Local dev runs at `http://localhost:8000` and `http://localhost:8000/docs`.)*

---

## Quickstart

### 1. Local Development (Docker Compose)

```powershell
# 1. Create local env file (never commit .env)
Copy-Item .env.example .env

# 2. Build & start db, redis, api, worker, and beat
docker compose up --build -d --wait

# 3. Apply all Alembic migrations (4 revisions -> head)
docker compose exec api alembic upgrade head

# 4. Seed idempotent demo accounts for manual testing
docker compose exec api python scripts/seed_demo.py

# 5. Verify live PostgreSQL, Redis, and Celery worker health
docker compose exec api python scripts/check_services.py
```

Open Swagger UI at **http://localhost:8000/docs**.

### 2. Running Tests & Quality Checks

```powershell
# Lint, formatting, and strict type checks
uv run ruff check .
uv run ruff format --check .
uv run mypy app tests

# Unit tests (no Docker required)
uv run pytest tests/unit -v

# Live integration & concurrency race tests (against local Docker services)
$env:DATABASE_URL_ASYNC = "postgresql+asyncpg://tomato_live:<local-db-password>@127.0.0.1:5432/tomato_live"
$env:DATABASE_URL_SYNC  = "postgresql+psycopg://tomato_live:<local-db-password>@127.0.0.1:5432/tomato_live"
$env:REDIS_URL          = "redis://127.0.0.1:6379/0"
$env:CELERY_BROKER_URL  = "redis://127.0.0.1:6379/1"
$env:CELERY_RESULT_BACKEND = "redis://127.0.0.1:6379/2"
uv run pytest -m integration -v
```

### 3. Load & Concurrency Simulator (`scripts/simulate.py`)

```bash
# Quick local smoke test (50 orders / 25 riders over 20s)
PAYMENT_WEBHOOK_SECRET=<your-webhook-secret> \
DATABASE_URL_SYNC=postgresql+psycopg://tomato_live:<db-password>@127.0.0.1:5432/tomato_live \
uv run python scripts/simulate.py \
  --base-url http://127.0.0.1:8000 \
  --orders 50 --riders 25 --restaurants 5 --customers 25 \
  --duration-seconds 20 --verify-db

# Full competition-scale run (300 orders / 100 riders over 120s)
PAYMENT_WEBHOOK_SECRET=<your-webhook-secret> \
uv run python scripts/simulate.py \
  --base-url https://tomato-live-y4b4.onrender.com \
  --orders 300 --riders 100 --restaurants 20 --customers 100 \
  --duration-seconds 120
```

### 4. Production Deployment (Docker + Caddy Automatic HTTPS)

```bash
# 1. Populate .env with strong secrets & DOMAIN=<your-domain-or-ip.nip.io>
cp .env.example .env

# 2. Validate production compose config
docker compose -f docker-compose.prod.yml config -q

# 3. Build and start all 6 services (db, redis, api, worker, beat, caddy)
docker compose -f docker-compose.prod.yml up --build -d --wait

# 4. Run migrations & seed demo logins once
docker compose -f docker-compose.prod.yml exec api alembic upgrade head
docker compose -f docker-compose.prod.yml exec api python scripts/seed_demo.py
```

Production hardening built into `docker-compose.prod.yml` and `Caddyfile`:
- `restart: always` on all 6 services for unattended uptime.
- PostgreSQL (`5432`) and Redis (`6379`) stay strictly on the internal Docker network (not published publicly).
- Redis runs `--appendonly yes --maxmemory 512mb --maxmemory-policy noeviction` so Celery queues and dispatch locks are never evicted.
- Caddy terminates Let's Encrypt HTTPS with **`flush_interval -1`** so SSE streams flush immediately with zero reverse-proxy buffering.
- Uvicorn runs `--workers 2 --proxy-headers --forwarded-allow-ips=*` with no host bind mounts or `--reload`.

---

## Environment Configuration (`.env.example` Reference)

| Variable | Default / Placeholder | Purpose |
|---|---|---|
| `APP_ENV` | `local` (`production` in prod) | Runtime environment label |
| `DOMAIN` | `localhost` | Domain or `<ip>.nip.io` for Caddy HTTPS |
| `POSTGRES_DB` / `USER` / `PASSWORD` | `tomato_live` / `<your-db-password>` | PostgreSQL credentials |
| `DATABASE_URL_ASYNC` | `postgresql+asyncpg://...` | FastAPI async SQLAlchemy DSN |
| `DATABASE_URL_SYNC` | `postgresql+psycopg://...` | Celery & Alembic sync SQLAlchemy DSN |
| `REDIS_URL` | `redis://redis:6379/0` | GEO index, heartbeats, Pub/Sub, locks, rate limits |
| `CELERY_BROKER_URL` | `redis://redis:6379/1` | Celery task queue |
| `CELERY_RESULT_BACKEND` | `redis://redis:6379/2` | Celery task results |
| `ENABLE_EVAL_ENDPOINTS` | `false` (`true` for eval) | Gates `POST /api/eval/actors` (returns `404` when `false`) |
| `PAYMENT_WEBHOOK_SECRET` | `<your-webhook-secret>` | HMAC-SHA256 secret for `POST /api/payments/webhook` |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | `300` | Replay window skew tolerance (seconds) |
| `JWT_SECRET_KEY` | `<your-jwt-secret>` | Signing secret for Bearer JWTs |
| `JWT_ALGORITHM` | `HS256` | JWT signing algorithm |
| `JWT_ACCESS_TOKEN_EXPIRE_MINUTES` | `60` | Access token TTL |
| `RIDER_LOCATION_STALE_SECONDS` | `60` | Heartbeat TTL marking silent riders offline |
| `OFFER_EXPIRY_SECONDS` | `30` | Dispatch offer expiration window |
| `DISPATCH_INITIAL_RADIUS_KM` | `5.0` | Initial Redis `GEOSEARCH` radius |
| `DISPATCH_MAX_RADIUS_KM` | `20.0` | Maximum expanded `GEOSEARCH` radius |
| `LLM_PROVIDER` | `groq` | AI Support provider (OpenAI-compatible) |
| `LLM_API_KEY` | `<your-groq-api-key>` *(empty = fallback)* | Optional Groq API key |
| `LLM_MODEL` | `openai/gpt-oss-120b` | Groq open-weights model name |
| `LLM_TIMEOUT_SECONDS` | `8.0` | LLM request timeout before deterministic fallback |
| `RATE_LIMIT_ENABLED` | `true` | Enable Redis Lua sliding-window limiter |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | Sliding window duration |
| `RATE_LIMIT_DEFAULT_MAX_REQUESTS` | `300` | Per-actor / per-IP limit for general `/api/*` |
| `RATE_LIMIT_AUTH_MAX_REQUESTS` | `30` | Limit for `/api/auth/login` & `/api/auth/register` |
| `RATE_LIMIT_SUPPORT_MAX_REQUESTS` | `30` | Limit for `/api/support/ask` |
| `SURGE_ENABLED` | `true` | Enable spatial zone surge scoring |
| `BATCHING_ENABLED` | `true` | Enable 2-order route batching on capacity-2 riders |
| `BATCH_MAX_PICKUP_DISTANCE_KM` | `0.4` | Max pickup separation for batching |
| `BATCH_MAX_DETOUR_KM` | `1.5` | Max added route detour for batching |

---

## Test Logins (Seeded by `scripts/seed_demo.py`)

Run `python scripts/seed_demo.py` (idempotent — safe to run repeatedly). Override the password with `DEMO_ACCOUNT_PASSWORD` in production if desired.

| Role | Email | Password | Profile Details |
|---|---|---|---|
| `admin` | `admin@tomato.demo` | `TomatoDemo!2026` | Full inspection access |
| `customer` | `customer@tomato.demo` | `TomatoDemo!2026` | Can place, track, and query own orders |
| `restaurant` | `restaurant@tomato.demo` | `TomatoDemo!2026` | `18.5204, 73.8567` (`Demo Spice Kitchen`) |
| `rider` | `rider@tomato.demo` | `TomatoDemo!2026` | `18.5220, 73.8580`, capacity `2` |

---

## Copy-Paste API Walkthrough

Set `BASE=http://localhost:8000` (or your live HTTPS URL):

```bash
BASE="http://localhost:8000"

# 1. Login as customer, restaurant, and rider
CUST_LOGIN=$(curl -s -X POST "$BASE/api/auth/login" -H "Content-Type: application/json" \
  -d '{"email":"customer@tomato.demo","password":"TomatoDemo!2026"}')
CUST_TOKEN=$(echo "$CUST_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

REST_LOGIN=$(curl -s -X POST "$BASE/api/auth/login" -H "Content-Type: application/json" \
  -d '{"email":"restaurant@tomato.demo","password":"TomatoDemo!2026"}')
REST_TOKEN=$(echo "$REST_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
REST_ID=$(echo "$REST_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['actor']['id'])")

RIDER_LOGIN=$(curl -s -X POST "$BASE/api/auth/login" -H "Content-Type: application/json" \
  -d '{"email":"rider@tomato.demo","password":"TomatoDemo!2026"}')
RIDER_TOKEN=$(echo "$RIDER_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
RIDER_ID=$(echo "$RIDER_LOGIN" | python3 -c "import sys,json; print(json.load(sys.stdin)['actor']['id'])")

# 2. Bring rider online (Redis-only hot path)
curl -s -X POST "$BASE/api/riders/$RIDER_ID/location" \
  -H "Authorization: Bearer $RIDER_TOKEN" -H "Content-Type: application/json" \
  -d '{"lat":18.5210,"lng":73.8570,"speed_kmh":24.0}'

# 3. Create an order (requires Idempotency-Key)
ORDER_ID=$(curl -s -X POST "$BASE/api/orders" \
  -H "Authorization: Bearer $CUST_TOKEN" -H "Idempotency-Key: demo-order-001" \
  -H "Content-Type: application/json" \
  -d "{\"restaurant_id\":\"$REST_ID\",\"dropoff_lat\":18.535,\"dropoff_lng\":73.860,\"items\":[{\"name\":\"Masala Dosa\",\"quantity\":2,\"unit_price\":125}]}" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")

# 4. Sign and send payment.succeeded webhook (moves PLACED -> ACCEPTED)
SECRET="<your-webhook-secret>"
TS=$(date +%s)
BODY="{\"id\":\"evt_demo_001\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ORDER_ID\",\"amount\":250.0}}"
SIG=$(python3 -c "import hmac,hashlib; print(hmac.new('$SECRET'.encode(), '$TS.$BODY'.encode(), hashlib.sha256).hexdigest())")
curl -s -X POST "$BASE/api/payments/webhook" \
  -H "Content-Type: application/json" -H "X-Signature: t=$TS,v1=$SIG" -d "$BODY"

# 5. Restaurant marks order READY (triggers async Celery dispatch)
curl -s -X POST "$BASE/api/orders/$ORDER_ID/status" \
  -H "Authorization: Bearer $REST_TOKEN" -H "Content-Type: application/json" \
  -d '{"status":"READY"}'

# 6. Rider polls offers and accepts
OFFER_ID=$(curl -s "$BASE/api/riders/$RIDER_ID/offers" \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['offers'][0]['offer_id'])")

curl -s -X POST "$BASE/api/riders/$RIDER_ID/offers/$OFFER_ID/accept" \
  -H "Authorization: Bearer $RIDER_TOKEN"

# 7. Stream live SSE tracking
curl -N "$BASE/api/orders/$ORDER_ID/track" -H "Authorization: Bearer $CUST_TOKEN"

# 8. Ask tool-grounded AI Support
curl -s -X POST "$BASE/api/support/ask" \
  -H "Authorization: Bearer $CUST_TOKEN" -H "Content-Type: application/json" \
  -d "{\"order_id\":\"$ORDER_ID\",\"question\":\"Where is my order?\"}"
```

---

## Realtime Tracking Contract (SSE)

**Endpoint:** `GET /api/orders/{id}/track`  
**Auth:** `Authorization: Bearer <jwt>` header **or** `?token=<jwt>` query param (for browser `EventSource`). Restricted to owning customer, owning restaurant, assigned rider, or `admin` (`403` otherwise).  
**Headers:** `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`.

### Initial Event (`event: snapshot`)
Sent immediately on connect:
```text
event: snapshot
data: {"type":"snapshot","order_id":"<uuid>","status":"READY","rider_id":"<uuid>|null","rider_location":{"lat":18.521,"lng":73.857},"rider_online":true,"eta_seconds":480,"eta_minutes":8.0,"distance_remaining_km":2.1,"timestamp":"2026-12-24T13:00:00+00:00"}
```

### Live Push Events (`event: update`)
Published via Redis Pub/Sub channel `track:order:{order_id}` with `type` in `rider.location`, `order.assigned`, or `order.status_changed`:
```text
event: update
data: {"type":"rider.location","order_id":"<uuid>","status":"PICKED_UP","rider_id":"<uuid>","rider_location":{"lat":18.528,"lng":73.859},"rider_online":true,"eta_seconds":210,"eta_minutes":3.5,"distance_remaining_km":1.05,"timestamp":"2026-12-24T13:02:15+00:00"}
```

- **Keepalive:** Emits `: keepalive\n\n` every ~15s during silence to keep proxy connections alive.
- **Terminal Close:** Closes cleanly right after emitting `DELIVERED` or `CANCELLED` (or immediately after `snapshot` when reconnecting to a terminal order).

---

## Feature Status Matrix

| ID | Feature | Key Endpoint(s) | Status |
|---|---|---|---|
| **M1** | Actors, JWT Auth & RBAC | `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `POST /api/eval/actors` | ✅ Implemented & Verified |
| **M2** | Order State Machine & Idempotency | `POST /api/orders`, `GET /api/orders/{id}`, `POST /api/orders/{id}/status` | ✅ Implemented & Verified |
| **M3** | Rider Location Ingestion & Redis GEO | `POST /api/riders/{id}/location`, `GET /api/riders/{id}/location` | ✅ Implemented & Verified |
| **M4** | Race-Safe Async Dispatch & Expiry | `GET /api/riders/{id}/offers`, `POST /api/riders/{id}/offers/{offerId}/accept`, `/decline` | ✅ Implemented & Verified |
| **M5** | Live SSE Tracking & Dynamic ETA | `GET /api/orders/{id}/track` | ✅ Implemented & Verified |
| **M6** | Signed Payment Webhook | `POST /api/payments/webhook` | ✅ Implemented & Verified |
| **M7** | Tool-Grounded AI Support | `POST /api/support/ask` | ✅ Implemented & Verified |
| **G1** | Concurrency Race Integration Suite | `tests/integration/test_dispatch_races_integration.py` | ✅ Passing (5/5 live) |
| **G2** | Async Load Simulator | `scripts/simulate.py` | ✅ Passing (see below) |
| **B1** | Redis Lua Sliding-Window Rate Limiter | Middleware on `/api/*` (`X-RateLimit-*`, `429`) | ✅ Implemented & Verified |
| **B2** | Surge-Aware Dispatch Assignment | `GET /api/dispatch/surge` + scored dispatch | ✅ Implemented & Verified |
| **B3** | 2-Order Route Batching | Migration `0004` + detour-checked batching | ✅ Implemented & Verified |

### Latest Measured Simulator Benchmark (`scripts/simulate.py`)

Verified live against local Docker Compose (full competition-scale **300 orders / 100 riders / 20 restaurants / 100 customers over 120s**, `--verify-db`, elapsed `3m 18s`):
- **Orders created / accepted / ready / assigned / delivered:** `300 / 300 / 300 / 300 / 300` (`0` failed)
- **Batched orders / pairs (Bonus B3):** `38 / 19` live 2-order route-batched pairs formed under load
- **Idempotent retries matched:** `3 / 3`
- **SSE & AI Support spot checks:** `5 / 5` & `5 / 5`
- **Dispatch assignment latency (p50 / p95 / max):** `2.391s / 10.968s / 18.406s`
- **Peak surge multiplier observed:** `1.0x`
- **Hard invariants:** `double_assignments = 0`, `capacity_violations = 0`, `http_429 = 0`, `http_5xx = 0`
- **Result:** **`PASS`**

*(Local smoke test — 50 orders / 25 riders over 20s: `50/50` delivered, p50 `0.61s`, p95 `1.047s`, max `1.078s`, `0` violations.)*

> **Live Render Hosting Note:** `https://tomato-live-y4b4.onrender.com` runs on a free `0.1 CPU` single-container plan (`scripts/render_start.sh` running 1 Uvicorn worker + Celery `worker -B --pool=threads --concurrency=4` with a shared `REDIS_URL`). Light/functional evaluation flows (auth, state machine, parallel idempotency, 60s offline detection, 30s offer timeout reassignment, live SSE with falling ETA, Groq tool-calling AI support + fallback, surge `2.0x`, and `429` rate limiting) pass live; the full 300-order / 100-rider burst above requires dedicated CPU and Redis (use `docker-compose.prod.yml` + `Caddyfile` on a ≥1–2 vCPU host).

---

## AI Usage Log

AI coding assistance (Google Antigravity / Gemini) was used incrementally across Stages 0–8 for scaffolding, design reviews, test authoring, and documentation. Every stage was verified against real Docker PostgreSQL, Redis, and Celery containers, and all generated code was manually reviewed.

| Stage | AI Assistance Used | Concrete Issues Caught & Fixed During Verification |
|---|---|---|
| **Stage 1** | Foundation layout, `uv`, Docker Compose, Alembic, health probes | Added missing `packaging` package to runtime deps for `--no-dev` Docker builds; replaced sandboxed runs with verified Docker Desktop checks |
| **Stage 2** | Actor/restaurant/rider models, bcrypt + PyJWT auth, `POST /api/eval/actors` | Used `bcrypt` directly (avoiding `passlib` 4.x/5.x incompatibilities), single-hash batch seeding for 300+ actors, fixed `HTTP_422_UNPROCESSABLE_CONTENT` deprecation warnings |
| **Stage 3** | Order state machine, idempotency hash, raw-body HMAC webhook | Live concurrency test caught async SQLAlchemy `MissingGreenlet` when accessing `customer.id` after `session.rollback()` — fixed by capturing `customer_id` before the transaction |
| **Stage 4** | Redis GEO pipeline, Pub/Sub, Celery Beat `ZSCAN` pruning | Caught `get_redis()` invoked before RBAC check, `memoryview[int]` runtime subscript (`TYPE_CHECKING` fix), `NaN` JSON serialization crash on `422`, and host env vars leaking into Docker Compose |
| **Stage 5** | Dispatch engine, partial unique indexes, strict lock ordering, G1 race tests | Enforced `orders -> riders -> dispatch_offers` lock order + `FOR UPDATE SKIP LOCKED` + partial unique indexes; verified 10x double-accept, capacity race, timeout race, and 10-rider/25-order burst live |
| **Stage 6** | Haversine ETA, SSE streaming, Groq tool-calling agent + fallback | Promoted `httpx` to runtime `dependencies` for `--no-dev` Docker; introduced `async_session_scope()` so long-lived SSE streams never hold DB pool connections |
| **Stage 7** | Redis Lua rate limiter, surge grid, 2-order batching, `scripts/simulate.py` | Keyed rate limiter by verified JWT `sub` so 100 eval riders behind one IP don't collide; fixed simulator drain race (`submission_done_event`) caught by 50-order smoke run |
| **Stage 8** | `Caddyfile`, `docker-compose.prod.yml`, `seed_demo.py`, docs & secret audit | Removed literal webhook test token string from `docs/API_CONTRACT.md` so secret scanners pass cleanly |

---

## Documentation Index

- [`ARCHITECTURE.md`](ARCHITECTURE.md) — system diagrams, data model, Redis keyspace, and walkthrough deep-dives.
- [`docs/API_CONTRACT.md`](docs/API_CONTRACT.md) — exact competition API contracts.
- [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) — stage-by-stage completion log.
