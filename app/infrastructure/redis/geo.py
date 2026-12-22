"""Placeholder module for future Redis GEO operations (NOT IMPLEMENTED).

Planned responsibilities:
- Index active rider coordinates (`GEOADD`) with heartbeat freshness timestamps.
- Query nearby eligible riders (`GEOSEARCH`) within dispatch radius.
- Exclude stale riders exceeding `RIDER_LOCATION_STALE_SECONDS` (60s).
"""
