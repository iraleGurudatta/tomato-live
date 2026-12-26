# Tomato Live — Architecture & Technical Walkthrough

Target workload: **50,000 orders/day in one city** (~0.6 orders/sec average, bursty meal peaks up to hundreds of concurrent riders and orders).  
Architecture style: **Modular Monolith + Separate Async Celery Worker & Beat Processes**.

---

## 1. System Architecture

```mermaid
flowchart LR
    Clients["Clients & Eval Harness<br/>(HTTP + SSE)"]
    Caddy["Caddy 2 HTTPS<br/>(flush_interval -1, X-Forwarded-*)"]
    API["FastAPI API (x2 Uvicorn workers)<br/>JWT RBAC + Redis Rate Limit"]
    PG[("PostgreSQL 16<br/>(Source of Truth)<br/>Orders · Offers · History")]
    Redis[("Redis 7 (noeviction)<br/>GEO · Heartbeats · Locks<br/>Pub/Sub · Rate Limits · Broker")]
    Worker["Celery Worker (prefork)<br/>Dispatch · Timeouts · Pruning"]
    Beat["Celery Beat (singleton)<br/>5s Sweeper · 30s GEO Prune"]
    LLM["Groq API (optional)<br/>Open-Weights Tool-Calling w/ Fallback"]

    Clients -->|HTTPS / SSE| Caddy
    Caddy -->|HTTP / unbuffered SSE| API
    API -->|asyncpg| PG
    API -->|redis.asyncio| Redis
    API -.->|httpx tool loop| LLM
    API -->|enqueue tasks| Redis
    Worker -->|consume tasks| Redis
    Worker -->|psycopg v3 sync| PG
    Worker -->|GEOSEARCH / Locks| Redis
    Beat -->|5s & 30s schedules| Redis
```

---

## 2. Order State Machine & Role Transition Matrix

```mermaid
stateDiagram-v2
    [*] --> PLACED : POST /api/orders (customer + Idempotency-Key)
    PLACED --> ACCEPTED : POST /api/payments/webhook (HMAC payment.succeeded)
    ACCEPTED --> READY : POST /api/orders/{id}/status (restaurant/admin)
    READY --> PICKED_UP : assigned rider / admin (requires rider_id)
    PICKED_UP --> DELIVERED : assigned rider / admin (decrements active_order_count)
    PLACED --> CANCELLED : customer / restaurant / admin
    ACCEPTED --> CANCELLED : customer / restaurant / admin
    READY --> CANCELLED : restaurant / admin (releases rider & pending offers)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

| Transition | Allowed Caller | Guard / Side Effect |
|---|---|---|
| `None → PLACED` | `customer` | Requires `Idempotency-Key`; SHA-256 payload check (`409` on mismatch) |
| `PLACED → ACCEPTED` | Signed webhook ONLY | Blocked on `/status` (`409 PAYMENT_REQUIRED`); verifies raw-body HMAC-SHA256 + timestamp skew + `event_id` dedupe |
| `ACCEPTED → READY` | Owning `restaurant`, `admin` | Commits first, then enqueues `dispatch.enqueue_order` asynchronously |
| `READY → PICKED_UP` | Assigned `rider`, `admin` | Requires `rider_id IS NOT NULL` (`409 NO_RIDER_ASSIGNED`) |
| `PICKED_UP → DELIVERED` | Assigned `rider`, `admin` | Atomically decrements `riders.active_order_count`, removes from Redis `active_orders` |
| `PLACED/ACCEPTED → CANCELLED` | Owning `customer`, `restaurant`, `admin` | Late `payment.succeeded` recorded without resurrecting order |
| `READY → CANCELLED` | Owning `restaurant`, `admin` | Releases rider slot (if assigned) and cancels pending offers |
| `PICKED_UP/DELIVERED → *` | None | Rejected with `409 INVALID_ORDER_TRANSITION` |

---

## 3. Data Model

### PostgreSQL 16 Tables (4 Alembic Revisions)

| Table | Key Columns & Constraints |
|---|---|
| `actors` | `id` (UUID PK), `email` (unique indexed), `password_hash` (bcrypt), `role` (`CHECK` in 4 roles), `name`, `is_active`, UTC timestamps |
| `restaurants` | `actor_id` (UUID PK/FK → `actors.id`), `name`, `lat` (`-90..90`), `lng` (`-180..180`) |
| `riders` | `actor_id` (UUID PK/FK → `actors.id`), `capacity` (`>= 1`), `active_order_count` (`>= 0`, **`CHECK active_order_count <= capacity`**), `last_lat/lng`, `is_online` |
| `orders` | `id` (UUID PK), `customer_id`/`restaurant_id`/`rider_id` FKs, `status` (`CHECK`), `payment_status` (`CHECK`), `total` (`Numeric(10,2) > 0`), `items` (JSONB), `pickup_*/dropoff_*`, `idempotency_key` + `request_hash` (**`UNIQUE (customer_id, idempotency_key)`**), `batch_id` (indexed nullable), `surge_multiplier` (default `1.0`), stage timestamps |
| `order_status_history` | `id` (UUID PK), `order_id` (FK indexed), `from_status`, `to_status`, `changed_by_actor_id`, `note`, `created_at` (append-only audit trail for AI delay classification) |
| `payment_webhook_events` | `event_id` (PK, atomic `ON CONFLICT DO NOTHING`), `event_type`, `order_id`, `amount`, `signature_timestamp`, `processed_at` |
| `dispatch_offers` | `id` (UUID PK), `order_id` (FK indexed), `rider_id` (FK indexed), `status` (`CHECK`), `attempt_number`, `distance_km`, `is_batched_offer`, `batch_partner_order_id`, `expires_at` (indexed), `created_at`, `responded_at`, composite index `(rider_id, status, expires_at)` |

**Critical Partial Unique Indexes on `dispatch_offers`:**
- `uq_dispatch_offers_one_pending_per_order`: `UNIQUE (order_id) WHERE status = 'PENDING'`
- `uq_dispatch_offers_one_accepted_per_order`: `UNIQUE (order_id) WHERE status = 'ACCEPTED'`

### Redis 7 Keyspace

| Key Pattern | Type | TTL | Purpose |
|---|---|---|---|
| `riders:geo` | `ZSET` (GEO) | Persistent (lazy + Beat pruned) | Live online rider coordinates (`lng, lat, rider_id`) |
| `rider:heartbeat:{rider_id}` | `STRING` | `60s` (`RIDER_LOCATION_STALE_SECONDS`) | Authoritative online/offline freshness marker |
| `rider:location:{rider_id}` | `HASH` | `120s` (`TTL × 2`) | Last-known `lat`, `lng`, `speed_kmh`, `heading`, `updated_at` |
| `rider:active_orders:{rider_id}` | `SET` | Dynamic (`SADD`/`SREM`) | Order IDs currently assigned to this rider (gates Pub/Sub fan-out) |
| `track:order:{order_id}` | Pub/Sub channel | Ephemeral | Real-time `rider.location`, `order.assigned`, `order.status_changed` events |
| `lock:dispatch:order:{order_id}` | `STRING` | `15s` (`NX EX`, Lua release) | Distributed lock preventing duplicate dispatch workers per order |
| `surge:{zone_id}` | `STRING` (JSON) | `8s` | Cached demand/supply surge multiplier for `~2.2 km × 2.2 km` cell |
| `rl:{bucket}:{identity}` | `ZSET` | Window (`60s`) | Atomic Lua sliding-window rate-limit timestamps (per JWT `sub` or IP) |

Logical DB split isolates keyspaces: DB `0` = app/GEO/PubSub/locks/rate-limits, DB `1` = Celery broker, DB `2` = Celery results. Production Redis runs with `--appendonly yes --maxmemory 512mb --maxmemory-policy noeviction` so queues and locks are never evicted.

---

## 4. Engineering Trade-offs & Walkthrough Deep-Dives

### A. Preventing Double Assignment & Rider Capacity Overflow

We enforce **3 independent layers of defense-in-depth**:

1. **Redis distributed lock (`lock:dispatch:order:{order_id}`):** Acquired with `SET ... NX EX 15` and released via a token-checked Lua script so two parallel worker tasks never race to issue duplicate offers for the same order.
2. **Strict deterministic PostgreSQL row-lock order:** Every mutating path (`dispatch_order_sync`, `handle_offer_timeout_sync`, `accept_offer`, `decline_offer`, `update_order_status`) acquires locks in the exact global order:
   **`orders` (sorted by UUID when locking >1 for batching) → `riders` → `dispatch_offers`**.
   This makes AB-BA cross-table deadlocks mathematically impossible. Candidate selection during dispatch additionally uses `FOR UPDATE SKIP LOCKED` so busy riders are skipped immediately instead of stalling the queue.
3. **Database integrity backstops:** Partial unique indexes (`one_pending_per_order`, `one_accepted_per_order`) and `CHECK (active_order_count <= capacity)` guarantee that even a hypothetical application bug cannot commit a double assignment or capacity overflow.

**Offer-spam prevention under a 300-order burst:** Dispatch filters riders with `active_order_count + active_pending_offer_count < capacity` inside the row lock — so a single nearest idle rider with capacity `2` is never spammed with 10 simultaneous pending offers.

### B. Post-30s Timeout Accept Race

What happens when a rider sends `POST /api/riders/{id}/offers/{offerId}/accept` at `t = 30.5s` right as `dispatch.handle_offer_timeout` or the 5s Celery Beat sweeper fires?

1. Both writers lock **`orders` first, then `dispatch_offers` (`SELECT ... FOR UPDATE`)**, so PostgreSQL strictly serializes them — never allowing concurrent partial updates.
2. **If `accept` wins the lock first:** it reads `offer.status == 'PENDING'`, checks `now() <= offer.expires_at`, sees it is expired, marks `offer.status = 'EXPIRED'`, commits, immediately re-enqueues `dispatch.enqueue_order` for the next nearest rider, and returns **`409 Conflict` (`OFFER_EXPIRED`)**. When the timeout task acquires the lock moments later, it sees `status != 'PENDING'` and exits as a no-op.
3. **If the timeout task wins the lock first:** it marks `EXPIRED`, commits, and re-enqueues `dispatch.enqueue_order`. When `accept` acquires the lock next, it sees `status != 'PENDING'` and returns **`409 Conflict` (`OFFER_NOT_PENDING`)**.

Neither path can assign an expired offer, drop the order, or issue two active offers.

### C. Scaling 5-Second Location Writes to 50,000 Orders/Day

- **Zero PostgreSQL I/O on the ping hot path:** `POST /api/riders/{id}/location` authenticates purely by verifying the Bearer JWT signature (`TokenPayloadDep`) — no `actors` lookup, no `riders` row update.
- **Single pipelined Redis round-trip:** `record_rider_location` executes `GEOADD riders:geo lng lat rider_id`, `SET rider:heartbeat:{id} ts EX 60`, `HSET rider:location:{id} ...`, `EXPIRE rider:location:{id} 120`, and `SMEMBERS rider:active_orders:{id}` in one non-transactional pipeline (`transaction=False`).
- **Targeted Pub/Sub fan-out:** Only publishes to `track:order:{order_id}` when the rider actually carries active orders — idle riders generate zero Pub/Sub traffic.
- **Bounded memory & fresh GEO index:** Because Redis GEO (`ZSET`) lacks per-member TTLs, stale riders are evicted by both lazy `ZREM` during `GEOSEARCH` reads and a non-blocking Celery Beat `ZSCAN` sweep every `30s`.
- **10x horizontal scaling path:** Shard `riders:geo` by city grid cell (using the same `0.02°` zone scheme as surge), scale stateless Uvicorn and Celery worker replicas horizontally, and add a PostgreSQL read replica for analytics/support reads.

### D. Additional Architectural Trade-offs

- **SSE over WebSockets:** Customer order tracking is unidirectional server → client. SSE runs over standard HTTP/1.1 & HTTP/2, plays natively with Caddy (`flush_interval -1`), supports trivial auto-reconnects, and avoids stateful WebSocket upgrade complexity.
- **Zero DB pool starvation during SSE:** `GET /api/orders/{id}/track` opens a short-lived `async_session_scope()` only for the initial snapshot and state-change refreshes — never holding a SQLAlchemy connection open for the lifetime of the stream.
- **Dual SQLAlchemy engines (`asyncpg` + `psycopg` v3):** Keeps FastAPI/SSE non-blocking while preventing asyncio event-loop issues inside preforked Celery workers.
- **Modular monolith with separate worker & beat containers:** Keeps ACID transactions simple for dispatch/batching/webhooks while scaling worker concurrency independently of HTTP traffic and keeping Beat strictly singleton.
- **Deterministic tool-execution fallback for AI Support:** `POST /api/support/ask` invokes Groq OpenAI-compatible function calling (default `openai/gpt-oss-120b`) when `LLM_API_KEY` is present, always populates structured `order_status`/`delay_reason`/`eta_minutes` directly from authoritative DB/Redis tools, and synthesizes a strictly grounded fallback answer on empty key, `429`, or timeout.
- **Per-JWT-actor rate limiting:** Keying Redis Lua sliding-window buckets by verified JWT `sub` prevents an automated evaluator running 100 riders from one server IP from triggering false `429`s, while unauthenticated routes fall back to client IP and `/api/payments/webhook` is explicitly exempt.

---

## 5. Deployed Render Topology (`scripts/render_start.sh`) vs. Production Docker/Caddy

While Section 1 shows the target multi-container production deployment (`docker-compose.prod.yml` + `Caddyfile`), the live evaluation preview at `https://tomato-live-y4b4.onrender.com` runs on a **single free-tier (`0.1 CPU`) Render container** launched via `scripts/render_start.sh`:

| Aspect | Target Production (`docker-compose.prod.yml`) | Live Render Free Preview (`scripts/render_start.sh`) |
|---|---|---|
| **Reverse proxy** | Caddy 2 HTTPS (`flush_interval -1`, preserves `X-Accel-Buffering: no`) | Render / Cloudflare edge proxy (`X-Accel-Buffering` stripped; SSE still streams chunks live) |
| **API process** | 2 Uvicorn workers (`--workers 2`) | 1 Uvicorn worker |
| **Celery worker & Beat** | Separate prefork `worker` + singleton `beat` containers | Combined `celery worker -B --pool=threads --concurrency=4` in same container |
| **Redis isolation** | Logical DBs `0` (app) / `1` (broker) / `2` (results), `--maxmemory-policy noeviction` | Single shared `REDIS_URL` across app/broker/results; `task_ignore_result=True` & `task_track_started=False` minimize writes (`health.ping` opts back in) |
| **PostgreSQL pool** | Default `DB_POOL_SIZE=10`, `DB_MAX_OVERFLOW=20` | `DB_POOL_SIZE=3`, `DB_MAX_OVERFLOW=2` with SSL (`ssl=require` / `sslmode=require`) |
| **Startup** | Separate one-off `alembic upgrade head` & `seed_demo.py` | Runs `alembic upgrade head` and idempotent `seed_demo.py` automatically on boot |
| **Dispatch retry** | Beat 5s sweeper (`dispatch.sweep_offers_and_unassigned`) + `.execution_options(populate_existing=True)` on `FOR UPDATE` queries | Same (no self-rescheduling retry loop) |
