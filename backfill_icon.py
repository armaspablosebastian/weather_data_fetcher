"""
Backfill of ICON history for training the EMOS: Open-Meteo Previous Runs API -> Neon,
table icon_previous_runs.

For each city in cities_seen and each complete UTC day, stores one row with what ICON
(`icon_seamless`) forecast for every hour of that day 0, 1, ..., 6 days ahead:

    data = {"time": [24 hours], "previous_day0": [24], ..., "previous_day6": [24]}  (°C)

These are not full runs (no init/availability time): the live runs go to icon_forecasts
via services/icon_neon.py. See docs/icon.md.

Incremental: per city it starts the day after the last stored one (or --start if the city
has nothing yet) and goes up to yesterday UTC. Run it once a day to keep it current.

Usage:
    uv run python backfill_icon.py                          # backfill from 2025-12-01 + catch up
    uv run python backfill_icon.py --dry-run --cities london # read-only test
    uv run python backfill_icon.py --start 2025-06-01 --cities london,paris
"""

import argparse
import asyncio
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone

import asyncpg
import requests
from loguru import logger

from db_neon import SCHEMA_PATH, _load_dsn

MODEL = "icon_seamless"
TABLE = "icon_previous_runs"
URL = "https://previous-runs-api.open-meteo.com/v1/forecast"
MAX_DAY = 6             # previous_day7 onwards is empty for ICON
CHUNK_DAYS = 90         # days per request
DEFAULT_START = "2025-12-01"
PAUSE_SECONDS = 0.5     # between requests, to stay under Open-Meteo's per-minute limit
HTTP_TIMEOUT = 120
HTTP_RETRIES = 5

VARS = ["temperature_2m"] + [f"temperature_2m_previous_day{k}" for k in range(1, MAX_DAY + 1)]


def _get_json(params: dict) -> dict:
    """GET with retries and growing backoff (network errors, 429, 5xx)."""
    for attempt in range(1, HTTP_RETRIES + 1):
        try:
            resp = requests.get(URL, params=params, timeout=HTTP_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            if attempt == HTTP_RETRIES:
                raise RuntimeError(f"Previous Runs API failed after {HTTP_RETRIES} attempts: {e}") from e
            wait = 10 * attempt
            logger.warning("request failed ({}), retry {}/{} in {}s", e, attempt, HTTP_RETRIES - 1, wait)
            time.sleep(wait)


def fetch_days(lat: float, lon: float, d0: date, d1: date) -> dict[str, dict]:
    """{'YYYY-MM-DD': {"time": [...], "previous_day0": [...], ...}} for d0..d1 inclusive."""
    h = _get_json({
        "latitude": f"{lat:.4f}",
        "longitude": f"{lon:.4f}",
        "models": MODEL,
        "hourly": ",".join(VARS),
        "start_date": d0.isoformat(),
        "end_date": d1.isoformat(),
        "timezone": "GMT",
    })["hourly"]
    out: dict[str, dict] = {}
    for i, t in enumerate(h["time"]):
        day = out.setdefault(t[:10], {"time": [], **{f"previous_day{k}": [] for k in range(MAX_DAY + 1)}})
        day["time"].append(t)
        day["previous_day0"].append(h["temperature_2m"][i])
        for k in range(1, MAX_DAY + 1):
            day[f"previous_day{k}"].append(h[f"temperature_2m_previous_day{k}"][i])
    return out


def _complete(v: dict) -> bool:
    # whole UTC day, and the API actually has history for it
    return len(v["time"]) == 24 and any(x is not None for x in v["previous_day1"])


async def main() -> None:
    ap = argparse.ArgumentParser(description="Backfill ICON previous runs into icon_previous_runs")
    ap.add_argument("--start", default=DEFAULT_START, help=f"first UTC day for cities with nothing stored (default {DEFAULT_START})")
    ap.add_argument("--end", default=None, help="last UTC day (default: yesterday)")
    ap.add_argument("--cities", default=None, help="comma-separated list (default: all of cities_seen)")
    ap.add_argument("--dry-run", action="store_true", help="read-only connection, writes nothing")
    args = ap.parse_args()

    logger.remove()
    logger.add(sys.stderr, colorize=True,
               format="<green>{time:HH:mm:ss}</green> <level>{level:<8}</level> {message}")

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    end = min(date.fromisoformat(args.end), yesterday) if args.end else yesterday
    start = date.fromisoformat(args.start)

    settings = {"default_transaction_read_only": "on"} if args.dry_run else {}
    conn = await asyncpg.connect(_load_dsn(), server_settings=settings)
    try:
        if args.dry_run:
            logger.info("dry-run: read-only connection, nothing will be written")
        else:
            await conn.execute(SCHEMA_PATH.read_text())  # idempotent; creates icon_previous_runs if missing

        cities = [dict(r) for r in await conn.fetch("SELECT city, lat, lon FROM cities_seen ORDER BY city")]
        if args.cities:
            want = {c.strip().lower() for c in args.cities.split(",") if c.strip()}
            unknown = want - {c["city"] for c in cities}
            if unknown:
                logger.warning("not in cities_seen, ignored: {}", ", ".join(sorted(unknown)))
            cities = [c for c in cities if c["city"] in want]

        last: dict[str, str] = {}
        if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", TABLE):
            rows = await conn.fetch(f"SELECT city, max(date) AS d FROM {TABLE} WHERE model = $1 GROUP BY city", MODEL)
            last = {r["city"]: r["d"] for r in rows}

        logger.info("{} cities, up to {} UTC ({} already have data)", len(cities), end, sum(c["city"] in last for c in cities))

        total = 0
        t0 = time.monotonic()
        for i, c in enumerate(cities, 1):
            prefix = f"[{i}/{len(cities)}] {c['city']}"
            d0 = date.fromisoformat(last[c["city"]]) + timedelta(days=1) if c["city"] in last else start
            if d0 > end:
                logger.info("{}: up to date (last {})", prefix, last[c["city"]])
                continue

            n = 0
            while d0 <= end:
                d1 = min(d0 + timedelta(days=CHUNK_DAYS - 1), end)
                days = await asyncio.to_thread(fetch_days, c["lat"], c["lon"], d0, d1)
                fetched_at = datetime.now(timezone.utc).isoformat()
                rows = [(c["city"], MODEL, day, fetched_at, json.dumps(v))
                        for day, v in sorted(days.items()) if _complete(v)]
                skipped = len(days) - len(rows)
                if rows and not args.dry_run:
                    await conn.executemany(
                        f"""
                        INSERT INTO {TABLE} (city, model, date, fetched_at, data)
                        VALUES ($1, $2, $3, $4, $5)
                        ON CONFLICT (city, model, date) DO NOTHING
                        """,
                        rows,
                    )
                logger.debug("{}: {} → {}: {} days{}", prefix, d0, d1, len(rows),
                             f" ({skipped} without data)" if skipped else "")
                n += len(rows)
                d0 = d1 + timedelta(days=1)
                await asyncio.sleep(PAUSE_SECONDS)

            total += n
            verb = "would insert" if args.dry_run else "inserted"
            logger.success("{}: {} {} days", prefix, verb, n)

        logger.success("done: {} rows{} in {:.0f}s, up to {}", total,
                       " (dry-run)" if args.dry_run else "", time.monotonic() - t0, end)
    finally:
        await conn.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.warning("interrupted: rows already inserted are kept; rerun to resume")
