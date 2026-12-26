#!/usr/bin/env bash
# Free-tier single-container start: migrations, demo seed, Celery (worker + Beat) and API.
set -euo pipefail

: "${DATABASE_URL:?set DATABASE_URL}" "${REDIS_URL:?set REDIS_URL}"
base="${DATABASE_URL#*://}"
base="${base%%\?*}"
export DATABASE_URL_ASYNC="postgresql+asyncpg://${base}?ssl=${DB_SSL:-require}"
export DATABASE_URL_SYNC="postgresql+psycopg://${base}?sslmode=${DB_SSL:-require}"
export CELERY_BROKER_URL="$REDIS_URL" CELERY_RESULT_BACKEND="$REDIS_URL"
export DB_POOL_SIZE="${DB_POOL_SIZE:-3}" DB_MAX_OVERFLOW="${DB_MAX_OVERFLOW:-2}"

alembic upgrade head
python scripts/seed_demo.py

celery -A app.infrastructure.celery.celery_app:celery_app worker -B \
  --pool=threads --concurrency=4 --schedule=/tmp/celerybeat-schedule --loglevel=warning &
uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}" \
  --proxy-headers --forwarded-allow-ips='*' &

# If either process dies, exit so the host restarts the whole container.
wait -n
exit 1
