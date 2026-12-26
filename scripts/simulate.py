"""Standalone async load & concurrency simulator for Tomato Live (G2).

Examples:
    uv run python scripts/simulate.py --orders 50 --riders 25 --duration-seconds 20 --verify-db
    uv run python scripts/simulate.py --orders 300 --riders 100 --duration-seconds 120 --verify-db
"""

import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import math
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx


def _sign_webhook(raw_body: bytes, secret: str) -> str:
    ts = int(time.time())
    digest = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={digest}"


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 3)


@dataclass
class OrderTracker:
    order_id: str
    restaurant_id: str
    dropoff_lat: float
    dropoff_lng: float
    ready_at_mono: float
    assigned_at_mono: float | None = None
    delivered: bool = False


@dataclass
class SimStats:
    orders_created: int = 0
    orders_accepted: int = 0
    orders_ready: int = 0
    orders_assigned: int = 0
    orders_delivered: int = 0
    orders_failed: int = 0
    idempotent_retries_matched: int = 0
    sse_spot_checks_ok: int = 0
    support_spot_checks_ok: int = 0
    http_429: int = 0
    http_5xx: int = 0
    request_errors: int = 0
    peak_surge_seen: float = 1.0
    assignment_latencies_s: list[float] = field(default_factory=list)
    order_ids: list[str] = field(default_factory=list)
    rider_ids: list[str] = field(default_factory=list)


def _track_http_status(stats: SimStats, status_code: int) -> None:
    if status_code == 429:
        stats.http_429 += 1
    elif status_code >= 500:
        stats.http_5xx += 1


async def _rider_worker(
    client: httpx.AsyncClient,
    rider: dict[str, Any],
    stats: SimStats,
    order_map: dict[str, OrderTracker],
    restaurant_coords: dict[str, tuple[float, float]],
    base_lat: float,
    base_lng: float,
    stop_event: asyncio.Event,
    submission_done_event: asyncio.Event,
    all_delivered_event: asyncio.Event,
    total_expected_orders: int,
    poll_interval_s: float,
) -> None:
    rider_id: str = rider["id"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    rng = random.Random(rider_id)
    cur_lat = base_lat + rng.uniform(-0.012, 0.012)
    cur_lng = base_lng + rng.uniform(-0.012, 0.012)

    active_deliveries: dict[str, OrderTracker] = {}
    last_ping = 0.0

    while not stop_event.is_set():
        now_mono = time.monotonic()

        # Move slightly toward current active target and ping every ~5s
        if now_mono - last_ping >= 5.0:
            if active_deliveries:
                target_order = next(iter(active_deliveries.values()))
                cur_lat += (target_order.dropoff_lat - cur_lat) * 0.5
                cur_lng += (target_order.dropoff_lng - cur_lng) * 0.5
            try:
                ping_resp = await client.post(
                    f"/api/riders/{rider_id}/location",
                    json={"lat": round(cur_lat, 6), "lng": round(cur_lng, 6), "speed_kmh": 26.0},
                    headers=headers,
                )
                _track_http_status(stats, ping_resp.status_code)
            except httpx.HTTPError:
                stats.request_errors += 1
            last_ping = now_mono

        # Poll and accept offers
        try:
            offers_resp = await client.get(f"/api/riders/{rider_id}/offers", headers=headers)
            _track_http_status(stats, offers_resp.status_code)
            if offers_resp.status_code == 200:
                for offer in offers_resp.json().get("offers", []):
                    oid = offer["order_id"]
                    off_id = offer["offer_id"]
                    acc_resp = await client.post(
                        f"/api/riders/{rider_id}/offers/{off_id}/accept",
                        headers=headers,
                    )
                    _track_http_status(stats, acc_resp.status_code)
                    if acc_resp.status_code == 200:
                        tracker = order_map.get(oid)
                        if tracker is not None:
                            tracker.assigned_at_mono = time.monotonic()
                            stats.orders_assigned += 1
                            stats.assignment_latencies_s.append(
                                tracker.assigned_at_mono - tracker.ready_at_mono
                            )
                            active_deliveries[oid] = tracker
                            rc = restaurant_coords.get(tracker.restaurant_id)
                            if rc is not None:
                                cur_lat, cur_lng = rc
        except httpx.HTTPError:
            stats.request_errors += 1

        # Progress active orders: READY -> PICKED_UP -> DELIVERED
        completed_ids: list[str] = []
        for oid, tracker in list(active_deliveries.items()):
            try:
                pick = await client.post(
                    f"/api/orders/{oid}/status",
                    json={"status": "PICKED_UP"},
                    headers=headers,
                )
                _track_http_status(stats, pick.status_code)
                if pick.status_code == 200:
                    deliv = await client.post(
                        f"/api/orders/{oid}/status",
                        json={"status": "DELIVERED"},
                        headers=headers,
                    )
                    _track_http_status(stats, deliv.status_code)
                    if deliv.status_code == 200:
                        tracker.delivered = True
                        stats.orders_delivered += 1
                        completed_ids.append(oid)
                        if (
                            submission_done_event.is_set()
                            and stats.orders_delivered >= stats.orders_ready
                            and (stats.orders_ready + stats.orders_failed) >= total_expected_orders
                        ):
                            all_delivered_event.set()
            except httpx.HTTPError:
                stats.request_errors += 1
        for oid in completed_ids:
            active_deliveries.pop(oid, None)

        sleep_s = poll_interval_s + rng.uniform(0.0, max(0.1, poll_interval_s * 0.4))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=sleep_s)


async def _spot_check_sse(
    client: httpx.AsyncClient,
    order_id: str,
    customer_token: str,
    stats: SimStats,
) -> None:
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {customer_token}"},
            timeout=8.0,
        ) as stream:
            _track_http_status(stats, stream.status_code)
            if stream.status_code != 200:
                return
            async for line in stream.aiter_lines():
                if line.startswith("data:"):
                    payload = json.loads(line.split(":", 1)[1].strip())
                    if payload.get("order_id") == order_id and "eta_seconds" in payload:
                        stats.sse_spot_checks_ok += 1
                        return
    except Exception:
        return


async def _spot_check_support(
    client: httpx.AsyncClient,
    order_id: str,
    customer_token: str,
    stats: SimStats,
) -> None:
    try:
        resp = await client.post(
            "/api/support/ask",
            json={"order_id": order_id, "question": "Where is my order?"},
            headers={"Authorization": f"Bearer {customer_token}"},
        )
        _track_http_status(stats, resp.status_code)
        if resp.status_code == 200:
            body = resp.json()
            if body.get("order_status") and body.get("delay_reason"):
                stats.support_spot_checks_ok += 1
    except Exception:
        return


def _verify_db_invariants(
    stats: SimStats,
    db_sync_url: str,
) -> dict[str, Any]:
    from sqlalchemy import create_engine, text

    engine = create_engine(db_sync_url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            order_uuids = stats.order_ids
            rider_uuids = stats.rider_ids

            double_assignments = 0
            batched_orders = 0
            batched_pairs = 0
            max_surge = 1.0
            if order_uuids:
                double_assignments = int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM ("
                            "  SELECT order_id FROM dispatch_offers "
                            "  WHERE status = 'ACCEPTED' AND order_id::text = ANY(:oids) "
                            "  GROUP BY order_id HAVING COUNT(*) > 1"
                            ") t"
                        ),
                        {"oids": order_uuids},
                    ).scalar_one()
                )
                batched_orders = int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM orders "
                            "WHERE batch_id IS NOT NULL AND id::text = ANY(:oids)"
                        ),
                        {"oids": order_uuids},
                    ).scalar_one()
                )
                batched_pairs = int(
                    conn.execute(
                        text(
                            "SELECT COUNT(DISTINCT batch_id) FROM orders "
                            "WHERE batch_id IS NOT NULL AND id::text = ANY(:oids)"
                        ),
                        {"oids": order_uuids},
                    ).scalar_one()
                )
                max_surge = float(
                    conn.execute(
                        text(
                            "SELECT COALESCE(MAX(surge_multiplier), 1.0) FROM orders "
                            "WHERE id::text = ANY(:oids)"
                        ),
                        {"oids": order_uuids},
                    ).scalar_one()
                )

            capacity_violations = 0
            if rider_uuids:
                capacity_violations = int(
                    conn.execute(
                        text(
                            "SELECT COUNT(*) FROM riders "
                            "WHERE actor_id::text = ANY(:rids) "
                            "AND (active_order_count < 0 OR active_order_count > capacity)"
                        ),
                        {"rids": rider_uuids},
                    ).scalar_one()
                )

            return {
                "double_assignments": double_assignments,
                "capacity_violations": capacity_violations,
                "batched_orders": batched_orders,
                "batched_pairs": batched_pairs,
                "max_surge_db": max_surge,
            }
    finally:
        engine.dispose()


async def run_simulation(args: argparse.Namespace) -> int:
    stats = SimStats()
    base_lat = args.lat
    base_lng = args.lng
    webhook_secret = args.webhook_secret

    if not webhook_secret:
        print("ERROR: --webhook-secret or PAYMENT_WEBHOOK_SECRET env var is required.")
        return 2

    limits = httpx.Limits(max_connections=250, max_keepalive_connections=120)
    shutdown_timed_out = False
    rider_tasks: list[asyncio.Task[None]] = []
    order_tasks: list[asyncio.Task[None]] = []
    try:
        async with httpx.AsyncClient(
            base_url=args.base_url,
            timeout=args.http_timeout,
            limits=limits,
        ) as client:
            print(
                f"Spawning actors: riders={args.riders}, restaurants={args.restaurants}, "
                f"customers={args.customers}, capacity={args.rider_capacity}"
            )
            spawn = await client.post(
                "/api/eval/actors",
                json={
                    "riders": args.riders,
                    "restaurants": args.restaurants,
                    "customers": args.customers,
                    "near": {"lat": base_lat, "lng": base_lng},
                    "rider_capacity": args.rider_capacity,
                },
            )
            spawn.raise_for_status()
            actors = spawn.json()
            riders: list[dict[str, Any]] = actors["riders"]
            restaurants: list[dict[str, Any]] = actors["restaurants"]
            customers: list[dict[str, Any]] = actors["customers"]
            stats.rider_ids = [r["id"] for r in riders]

            restaurant_coords = {
                r["id"]: (base_lat + (i * 0.0002), base_lng + (i * 0.0002))
                for i, r in enumerate(restaurants)
            }

            order_map: dict[str, OrderTracker] = {}
            stop_event = asyncio.Event()
            submission_done_event = asyncio.Event()
            all_delivered_event = asyncio.Event()

            # Start rider polling + location + delivery loops
            rider_tasks = [
                asyncio.create_task(
                    _rider_worker(
                        client,
                        rider,
                        stats,
                        order_map,
                        restaurant_coords,
                        base_lat,
                        base_lng,
                        stop_event,
                        submission_done_event,
                        all_delivered_event,
                        args.orders,
                        args.poll_interval,
                    )
                )
                for rider in riders
            ]
            # Give riders a moment to publish initial GPS pings
            await asyncio.sleep(1.5)

            rng = random.Random(2026)
            interval = args.duration_seconds / max(args.orders, 1)
            spot_checked = 0

            async def _submit_one_order(idx: int) -> None:
                nonlocal spot_checked
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                cust_headers = {"Authorization": f"Bearer {cust['token']}"}
                rest_headers = {"Authorization": f"Bearer {rest['token']}"}
                idem_key = f"sim-{uuid.uuid4().hex}"
                drop_lat = base_lat + rng.uniform(-0.015, 0.015)
                drop_lng = base_lng + rng.uniform(-0.015, 0.015)
                total = 250.0
                payload = {
                    "restaurant_id": rest["id"],
                    "dropoff_lat": round(drop_lat, 6),
                    "dropoff_lng": round(drop_lng, 6),
                    "total": total,
                }

                try:
                    resp = await client.post(
                        "/api/orders",
                        json=payload,
                        headers={**cust_headers, "Idempotency-Key": idem_key},
                    )
                    _track_http_status(stats, resp.status_code)
                    if resp.status_code not in (200, 201):
                        stats.orders_failed += 1
                        return
                    order_id: str = resp.json()["id"]
                    stats.orders_created += 1
                    stats.order_ids.append(order_id)

                    # Intentionally send duplicate idempotency retry on first 3 orders
                    if idx < 3:
                        retry = await client.post(
                            "/api/orders",
                            json=payload,
                            headers={**cust_headers, "Idempotency-Key": idem_key},
                        )
                        _track_http_status(stats, retry.status_code)
                        if retry.status_code in (200, 201) and retry.json().get("id") == order_id:
                            stats.idempotent_retries_matched += 1

                    raw_body = json.dumps(
                        {
                            "id": f"evt_sim_{uuid.uuid4().hex}",
                            "type": "payment.succeeded",
                            "data": {"order_id": order_id, "amount": total},
                        }
                    ).encode("utf-8")
                    hook = await client.post(
                        "/api/payments/webhook",
                        content=raw_body,
                        headers={
                            "Content-Type": "application/json",
                            "X-Signature": _sign_webhook(raw_body, webhook_secret),
                        },
                    )
                    _track_http_status(stats, hook.status_code)
                    if hook.status_code != 200:
                        stats.orders_failed += 1
                        return
                    stats.orders_accepted += 1

                    rdy = await client.post(
                        f"/api/orders/{order_id}/status",
                        json={"status": "READY"},
                        headers=rest_headers,
                    )
                    _track_http_status(stats, rdy.status_code)
                    if rdy.status_code != 200:
                        stats.orders_failed += 1
                        return
                    stats.orders_ready += 1
                    order_map[order_id] = OrderTracker(
                        order_id=order_id,
                        restaurant_id=rest["id"],
                        dropoff_lat=drop_lat,
                        dropoff_lng=drop_lng,
                        ready_at_mono=time.monotonic(),
                    )

                    if spot_checked < 5:
                        spot_checked += 1
                        await _spot_check_sse(client, order_id, cust["token"], stats)
                        await _spot_check_support(client, order_id, cust["token"], stats)
                except httpx.HTTPError:
                    stats.request_errors += 1
                    stats.orders_failed += 1

            print(f"Submitting {args.orders} orders over {args.duration_seconds}s...")
            for idx in range(args.orders):
                order_tasks.append(asyncio.create_task(_submit_one_order(idx)))
                if idx % 10 == 0:
                    try:
                        surge_resp = await client.get(
                            "/api/dispatch/surge",
                            params={"lat": base_lat, "lng": base_lng},
                            headers={"Authorization": f"Bearer {customers[0]['token']}"},
                        )
                        if surge_resp.status_code == 200:
                            mult = float(surge_resp.json().get("surge_multiplier", 1.0))
                            stats.peak_surge_seen = max(stats.peak_surge_seen, mult)
                    except httpx.HTTPError:
                        stats.request_errors += 1
                await asyncio.sleep(interval)

            await asyncio.gather(*order_tasks)
            submission_done_event.set()

            # Drain active orders via event notification
            if stats.orders_delivered < stats.orders_ready:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(all_delivered_event.wait(), timeout=args.drain_seconds)

            stop_event.set()
            shutdown_timeout = max(25.0, args.http_timeout + 5.0)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*rider_tasks, return_exceptions=True),
                    timeout=shutdown_timeout,
                )
            except TimeoutError:
                shutdown_timed_out = True
                for task in rider_tasks:
                    task.cancel()
                await asyncio.gather(*rider_tasks, return_exceptions=True)
    finally:
        for task in (*order_tasks, *rider_tasks):
            if not task.done():
                task.cancel()
        pending = [t for t in (*order_tasks, *rider_tasks) if not t.done()]
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    db_report: dict[str, Any] = {}
    if args.verify_db:
        db_url = args.database_url_sync or os.environ.get("DATABASE_URL_SYNC", "")
        if not db_url:
            print("WARNING: --verify-db requested but DATABASE_URL_SYNC is not set.")
        else:
            db_report = _verify_db_invariants(stats, db_url)
            stats.peak_surge_seen = max(stats.peak_surge_seen, db_report.get("max_surge_db", 1.0))

    p50 = _percentile(stats.assignment_latencies_s, 50)
    p95 = _percentile(stats.assignment_latencies_s, 95)
    max_lat = round(max(stats.assignment_latencies_s), 3) if stats.assignment_latencies_s else 0.0

    double_assign = db_report.get("double_assignments", 0)
    cap_violations = db_report.get("capacity_violations", 0)
    passed = (
        stats.orders_failed == 0
        and stats.http_429 == 0
        and stats.http_5xx == 0
        and double_assign == 0
        and cap_violations == 0
        and stats.orders_delivered == stats.orders_ready
        and stats.orders_ready > 0
        and not shutdown_timed_out
    )

    print("\n=== TOMATO LIVE SIMULATION REPORT ===")
    print(f"Orders created:             {stats.orders_created} / {args.orders}")
    print(f"Orders accepted (webhook):  {stats.orders_accepted}")
    print(f"Orders ready:               {stats.orders_ready}")
    print(f"Orders assigned:            {stats.orders_assigned}")
    print(f"Orders delivered:           {stats.orders_delivered}")
    print(f"Orders failed:              {stats.orders_failed}")
    print(f"Idempotent retries matched: {stats.idempotent_retries_matched}")
    print(f"SSE spot checks OK:         {stats.sse_spot_checks_ok} / 5")
    print(f"Support spot checks OK:     {stats.support_spot_checks_ok} / 5")
    print(f"Assign latency p50/p95/max: {p50}s / {p95}s / {max_lat}s")
    print(f"Peak surge multiplier:      {stats.peak_surge_seen}x")
    if db_report:
        batched_orders = db_report["batched_orders"]
        batched_pairs = db_report["batched_pairs"]
        print(f"Batched orders / pairs:     {batched_orders} / {batched_pairs}")
        print(f"Double assignments (DB):    {double_assign}")
        print(f"Capacity violations (DB):   {cap_violations}")
    print(f"HTTP 429 during sim:        {stats.http_429}")
    print(f"HTTP 5xx during sim:        {stats.http_5xx}")
    print(f"Request errors / timeouts:  {stats.request_errors}")
    print(f"Shutdown timed out:         {shutdown_timed_out}")
    print(f"RESULT:                     {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tomato Live async load simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=20)
    parser.add_argument("--customers", type=int, default=100)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--duration-seconds", type=float, default=120.0)
    parser.add_argument("--drain-seconds", type=float, default=45.0)
    parser.add_argument("--poll-interval", type=float, default=0.8)
    parser.add_argument("--http-timeout", type=float, default=20.0)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--lat", type=float, default=18.5204)
    parser.add_argument("--lng", type=float, default=73.8567)
    parser.add_argument(
        "--webhook-secret",
        default=os.environ.get("PAYMENT_WEBHOOK_SECRET", ""),
    )
    parser.add_argument(
        "--database-url-sync",
        default=os.environ.get("DATABASE_URL_SYNC", ""),
    )
    parser.add_argument("--verify-db", action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    sys.exit(asyncio.run(run_simulation(parse_args())))
