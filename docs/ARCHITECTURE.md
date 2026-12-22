# Tomato Live — Architecture Reference

See the repository-root [`ARCHITECTURE.md`](../ARCHITECTURE.md) for the authoritative architecture overview.

## Summary of Design Decisions (for Technical Walkthrough)

1. **Modular monolith over microservices:** Simplifies transactions (especially transactional outbox + atomic order/rider assignment) at 50,000 orders/day while keeping clear layer separation.
2. **PostgreSQL as source of truth, Redis as ephemeral accelerator:** Rider coordinates and Pub/Sub fan-out belong in Redis; order state, payments, assignments, and capacity invariants belong in PostgreSQL under ACID constraints.
3. **Separate async (`asyncpg`) and sync (`psycopg`) engines:** Prevents event-loop pitfalls in Celery workers while keeping FastAPI/SSE non-blocking.
4. **Separate Redis logical DBs (`0` app/GEO/pubsub, `1` broker, `2` results):** Isolates keyspaces and reduces accidental key collisions.
5. **Separate `worker` and `beat` containers:** Allows horizontal scaling of workers without duplicating periodic schedules.
6. **Explicit migrations:** Avoids concurrent DDL races when scaling `api` replicas.
7. **Fail-closed feature flag & SecretStr:** Protects `POST /api/eval/actors` and keeps secrets out of logs and stack traces.

## Status

**NOT IMPLEMENTED:** All business modules, ORM tables, Redis GEO logic, Pub/Sub tracking, dispatch tasks, webhook verification, and AI support logic are deferred to subsequent approved stages.
