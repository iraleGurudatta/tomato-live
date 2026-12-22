# Tomato Live

Backend foundation for **India AI Open 2026 Round 2 — Software Engineer (Backend)**.

> **Status:** Foundation stage only. No business endpoints or domain logic are implemented yet.
> See [`docs/API_CONTRACT.md`](docs/API_CONTRACT.md) and [`docs/IMPLEMENTATION_PLAN.md`](docs/IMPLEMENTATION_PLAN.md) for the preserved competition contract and roadmap.

## Technology Stack

- **Runtime:** Python 3.12 (managed with `uv`)
- **API Framework:** FastAPI + Uvicorn
- **Database:** PostgreSQL 16 + SQLAlchemy 2.0 (`asyncpg` for FastAPI, `psycopg` v3 for Celery/Alembic)
- **Migrations:** Alembic
- **Cache & GEO (planned):** Redis 7
- **Background Jobs:** Celery (worker + Beat, JSON serialization)
- **Real-Time Transport (planned):** Server-Sent Events (SSE)
- **Testing & Quality:** Pytest, `pytest-asyncio`, HTTPX, Ruff, Mypy
- **Containers:** Docker & Docker Compose (Linux containers)

## Prerequisites (Windows)

1. **Docker Desktop for Windows** configured to use **Linux containers** (WSL 2 backend).
   - PostgreSQL and Redis run inside Docker Compose — do **not** install them directly on Windows.
2. **Python 3.12** accessible via `py -3.12`.
3. **uv** package manager (`uv --version`).
4. **Git**.

## Local Python Environment Setup

```powershell
# Verify Python 3.12 is used (not 3.13)
py -3.12 --version
uv sync --python 3.12
.\.venv\Scripts\python.exe --version
```

## Environment Configuration

Copy the template and replace placeholder values locally (`.env` is gitignored):

```powershell
Copy-Item .env.example .env
```

Never commit `.env`, real credentials, or webhook secrets.

## Running with Docker Compose

Services defined in `docker-compose.yml`: `db`, `redis`, `api`, `worker`, `beat`.

```powershell
# Build images and start all services
docker compose up --build -d

# Check container health
docker compose ps

# Inspect logs
docker compose logs -f api worker beat

# Verify live connectivity and Celery task execution
docker compose exec api python scripts/check_services.py

# Stop services (preserves postgres_data volume)
docker compose down
```

## API Endpoints (Foundation Stage)

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | Process liveness probe (`200 OK`) |
| `GET` | `/ready` | Dependency readiness probe (checks PostgreSQL & Redis; `200` or `503`) |
| `GET` | `/docs` | Interactive OpenAPI / Swagger UI |

All competition business routes under `/api/*` are **NOT IMPLEMENTED** yet.

## Database Migrations (Safe Procedure)

Migrations are intentionally **not** run automatically inside API container startup to avoid race conditions across multiple replicas. Run them explicitly as a single release step:

```powershell
# Inside Docker Compose (recommended)
docker compose exec api alembic current
docker compose exec api alembic upgrade head

# Create a future migration after adding ORM models (and importing them in migrations/env.py)
docker compose exec api alembic revision --autogenerate -m "describe_change"
```

## Running Tests & Quality Checks

```powershell
# Lint & formatting check
uv run ruff check .

# Static type checking
uv run mypy app tests

# Unit tests (no Docker services required)
uv run pytest tests/unit

# Integration tests (requires live Docker Compose services)
docker compose up -d db redis worker
uv run pytest -m integration
```
