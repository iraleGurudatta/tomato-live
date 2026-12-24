# Tomato Live — Competition API Contract

> **Competition:** India AI Open 2026 Round 2 — Software Engineer (Backend)  
> **Expected workload:** 50,000 orders/day in one city  
> **Implementation status:** All mandatory competition endpoints (M1–M7), concurrency race tests (G1), load simulator (G2), and Bonus features 1–3 are implemented and verified.

## Mandatory Endpoints (Exact Paths Must Be Preserved)

| Method | Endpoint | Status |
|---|---|---|
| `POST` | `/api/orders` | IMPLEMENTED (Stage 3, `Idempotency-Key` required) |
| `POST` | `/api/orders/{id}/status` | IMPLEMENTED (Stage 3, strict state machine + row lock) |
| `POST` | `/api/riders/{id}/location` | IMPLEMENTED (Stage 4, Redis-only hot path, 0 DB queries) |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | IMPLEMENTED (Stage 5, atomic lock order + DB constraints) |
| `GET` | `/api/orders/{id}` | IMPLEMENTED (Stage 3, actor ownership RBAC) |
| `GET` | `/api/orders/{id}/track` | IMPLEMENTED (Stage 6, SSE + Redis Pub/Sub + dynamic ETA) |
| `GET` | `/api/riders/{id}/offers` | IMPLEMENTED (Stage 5, exact `{"offers": [{"offer_id", "order_id"}]}`) |
| `POST` | `/api/payments/webhook` | IMPLEMENTED (Stage 3, HMAC-SHA256 + idempotency) |
| `POST` | `/api/support/ask` | IMPLEMENTED (Stage 6, tool-grounded Gemini + deterministic fallback) |
| `POST` | `/api/eval/actors` | IMPLEMENTED (Stage 2, gated by `ENABLE_EVAL_ENDPOINTS`) |
| `GET` | `/docs` | IMPLEMENTED (Foundation) |

## Auth Endpoints (Implemented in Stage 2)

| Method | Endpoint | Status |
|---|---|---|
| `POST` | `/api/auth/register` | IMPLEMENTED (customer, restaurant, rider; rejects `admin` with `403`) |
| `POST` | `/api/auth/login` | IMPLEMENTED |
| `GET` | `/api/auth/me` | IMPLEMENTED (Bearer JWT required) |

## Required Payload & Response Contracts

### 1. Order Responses

Every order response must include:
- `id`
- `status`
- `total`

### 2. Evaluation Actors (`POST /api/eval/actors`)

Controlled by environment variable:

```env
ENABLE_EVAL_ENDPOINTS=true
```

Required request shape:

```json
{
  "riders": 100,
  "restaurants": 10,
  "customers": 200,
  "near": {
    "lat": 19.076,
    "lng": 72.8777
  },
  "rider_capacity": 2
}
```

Required response guarantees:
- Contains rider, restaurant, and customer arrays.
- Every actor includes `id` and `token`.
- Every rider additionally includes `capacity`.

### 3. Rider Offers (`GET /api/riders/{id}/offers`)

Required response shape:

```json
{
  "offers": [
    {
      "offer_id": "offer_123",
      "order_id": "order_123"
    }
  ]
}
```

### 4. Payment Webhook (`POST /api/payments/webhook`)

Deployment must support:

```env
PAYMENT_WEBHOOK_SECRET=<your-webhook-secret>
```

Signature header format:

```text
X-Signature: t=<unix_timestamp>,v1=<hex_signature>
```

HMAC-SHA256 input:

```text
<timestamp>.<exact_raw_request_body>
```

### 5. Core Business Rules to Enforce in Future Stages

- Order lifecycle: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`.
- Explicit cancellation rules.
- An order must **not** be accepted before successful payment.
- Rider location updates arrive approximately every 5 seconds.
- Riders become offline after 60 seconds without a location update (`RIDER_LOCATION_STALE_SECONDS=60`).
- Rider offers expire after 30 seconds (`OFFER_EXPIRY_SECONDS=30`).
- Dispatch must be asynchronous.
- One order must **never** be assigned to two riders.
- Rider capacity must **never** be exceeded.
- Customer tracking (`GET /api/orders/{id}/track`) uses Server-Sent Events (SSE).
- AI support (`POST /api/support/ask`) must retrieve real order information through controlled backend tools and provide a deterministic fallback.

## Infrastructure Endpoints (Implemented in Foundation Stage)

| Method | Endpoint | Response |
|---|---|---|
| `GET` | `/health` | `200 OK` — `{"status": "ok"}` |
| `GET` | `/ready` | `200 OK` or `503 Service Unavailable` — `{"status": "ready"\|"not_ready", "dependencies": {"database": "ok"\|"unavailable", "redis": "ok"\|"unavailable"}}` |
| `GET` | `/docs` | Swagger UI |
