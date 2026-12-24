"""Idempotent demo account seeder for Tomato Live evaluator logins.

Safe to re-run repeatedly: updates existing demo accounts in place without duplicates.

Usage:
    docker compose exec api python scripts/seed_demo.py
    uv run python scripts/seed_demo.py
"""

import os
import sys
import uuid

from sqlalchemy import select

from app.core.config import get_settings
from app.core.security import hash_password
from app.database.session import close_sync_db, sync_session_scope
from app.models.actor import Actor, ActorRole, Restaurant, Rider

DEFAULT_DEMO_PASSWORD = os.environ.get("DEMO_ACCOUNT_PASSWORD", "TomatoDemo!2026")

DEMO_RESTAURANT_COORDS = (18.5204, 73.8567)
DEMO_RIDER_COORDS = (18.5220, 73.8580)
DEMO_RIDER_CAPACITY = 2

DEMO_ACCOUNTS: list[dict[str, str]] = [
    {"email": "admin@tomato.demo", "role": ActorRole.ADMIN.value, "name": "Demo Admin"},
    {"email": "customer@tomato.demo", "role": ActorRole.CUSTOMER.value, "name": "Demo Customer"},
    {
        "email": "restaurant@tomato.demo",
        "role": ActorRole.RESTAURANT.value,
        "name": "Demo Spice Kitchen",
    },
    {"email": "rider@tomato.demo", "role": ActorRole.RIDER.value, "name": "Demo Express Rider"},
]


def seed_demo_accounts(password: str = DEFAULT_DEMO_PASSWORD) -> list[dict[str, str]]:
    """Upsert all 4 demo accounts and role profiles idempotently."""
    settings = get_settings()
    password_hash = hash_password(password)
    seeded: list[dict[str, str]] = []

    try:
        with sync_session_scope(settings) as session:
            for spec in DEMO_ACCOUNTS:
                actor = session.execute(
                    select(Actor).where(Actor.email == spec["email"])
                ).scalar_one_or_none()
                action = "updated"
                if actor is None:
                    actor = Actor(
                        id=uuid.uuid4(),
                        email=spec["email"],
                        password_hash=password_hash,
                        role=spec["role"],
                        name=spec["name"],
                        is_active=True,
                    )
                    session.add(actor)
                    session.flush()
                    action = "created"
                else:
                    actor.password_hash = password_hash
                    actor.role = spec["role"]
                    actor.name = spec["name"]
                    actor.is_active = True

                if spec["role"] == ActorRole.RESTAURANT.value:
                    rest = session.get(Restaurant, actor.id)
                    if rest is None:
                        rest = Restaurant(
                            actor_id=actor.id,
                            name=spec["name"],
                            lat=DEMO_RESTAURANT_COORDS[0],
                            lng=DEMO_RESTAURANT_COORDS[1],
                        )
                        session.add(rest)
                    else:
                        rest.name = spec["name"]
                        rest.lat = DEMO_RESTAURANT_COORDS[0]
                        rest.lng = DEMO_RESTAURANT_COORDS[1]

                if spec["role"] == ActorRole.RIDER.value:
                    rider = session.get(Rider, actor.id)
                    if rider is None:
                        rider = Rider(
                            actor_id=actor.id,
                            capacity=DEMO_RIDER_CAPACITY,
                            active_order_count=0,
                            last_lat=DEMO_RIDER_COORDS[0],
                            last_lng=DEMO_RIDER_COORDS[1],
                            is_online=False,
                        )
                        session.add(rider)
                    else:
                        rider.capacity = DEMO_RIDER_CAPACITY
                        rider.last_lat = DEMO_RIDER_COORDS[0]
                        rider.last_lng = DEMO_RIDER_COORDS[1]

                seeded.append(
                    {
                        "id": str(actor.id),
                        "role": actor.role,
                        "email": actor.email,
                        "action": action,
                    }
                )
    finally:
        close_sync_db()

    return seeded


def main() -> int:
    rows = seed_demo_accounts()
    print("=== TOMATO LIVE DEMO ACCOUNTS ===")
    for row in rows:
        print(f"[{row['action']:>7}] {row['role']:<10} | {row['email']:<24} | id={row['id']}")
    print(f"Shared demo password: {DEFAULT_DEMO_PASSWORD}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
