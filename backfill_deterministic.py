"""
Backfill of deterministic model history for training the EMOS: Open-Meteo Previous Runs API
-> Neon, table deterministic_previous_runs. Models: icon_seamless, gfs_seamless, ukmo_seamless,
gem_seamless (the same ones services/models_neon.py collects live).

For each model, city in cities_seen and complete UTC day, stores one row with what the model
forecast for every hour of that day 0, 1, ..., N days ahead:

    data = {"time": [24 hours], "previous_day0": [24], ..., "previous_dayN": [24]}  (°C)

N = 6 for ICON (previous_day7 is empty), 7 for the rest. These are not full runs (no
init/availability time): the live runs go to deterministic_forecasts. See docs/deterministas.md.

Fills gaps: per model and city it requests every missing day from the first stored one (or
--start if the city has nothing yet, or if given explicitly) up to yesterday UTC. Running it once is
enough: from then on the live service collects the data. Days the API has no history for are skipped (and asked again next time
only if they fall inside the range).

Open-Meteo's free limits are shared with the live service: it pauses between requests and, on
429, waits for the minute/hour/day limit to reset.

Usage:
    uv run python backfill_deterministic.py                                  # catch up every model
    uv run python backfill_deterministic.py --start 2024-11-01               # also extend back
    uv run python backfill_deterministic.py --models gfs_seamless --cities london --dry-run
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

TABLE = "deterministic_previous_runs"
URL = "https://previous-runs-api.open-meteo.com/v1/forecast"
MODELS = {"icon_seamless": 6, "gfs_seamless": 7, "ukmo_seamless": 7, "gem_seamless": 7}  # model -> last previous_day
CHUNK_DAYS = 90         # days per request
DEFAULT_START = "2024-11-01"
PAUSE_SECONDS = 1.0     # between requests: stays well under 5000/hour
HTTP_TIMEOUT = 120
HTTP_RETRIES = 5


class NoData(Exception):
    """The model has no data for this location."""


def _get_json(params: dict) -> dict:
    """GET with retries: waits out 429 limits, backs off on network errors and 5xx."""
    attempt = 0
    while True:
        try:
            resp = requests.get(URL, params=params, timeout=HTTP_TIMEOUT)
        except requests.RequestException as e:
            resp, err = None, e
        if resp is not None:
            if resp.status_code == 429:
                why, now = resp.text.lower(), time.time()
                wait = (86400 - now % 86400 if "daily" in why else 3600 - now % 3600 if "hourly" in why else 60) + 30
                logger.warning("Open-Meteo limit ({}), waiting {:.0f} min", " ".join(resp.text[:120].split()), wait / 60)
                time.sleep(wait)
                continue
            if resp.status_code == 400 and "no data is available for this location" in resp.text.lower():
                raise NoData(resp.text)
            if resp.ok:
                return resp.json()
            err = RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        attempt += 1
        if attempt == HTTP_RETRIES:
            raise RuntimeError(f"Previous Runs API failed after {HTTP_RETRIES} attempts: {err}") from err
        logger.warning("request failed ({}), retry {}/{} in {}s", err, attempt, HTTP_RETRIES - 1, 10 * attempt)
        time.sleep(10 * attempt)


def fetch_days(model: str, lat: float, lon: float, d0: date, d1: date) -> dict[str, dict]:
    """{'YYYY-MM-DD': {"time": [...], "previous_day0": [...], ...}} for d0..d1 inclusive."""
    n = MODELS[model]
    h = _get_json({
        "latitude": f"{lat:.4f}",
        "longitude": f"{lon:.4f}",
        "models": model,
        "hourly": ",".join(["temperature_2m"] + [f"temperature_2m_previous_day{k}" for k in range(1, n + 1)]),
        "start_date": d0.isoformat(),
        "end_date": d1.isoformat(),
        "timezone": "GMT",
    })["hourly"]
    out: dict[str, dict] = {}
    for i, t in enumerate(h["time"]):
        day = out.setdefault(t[:10], {"time": [], **{f"previous_day{k}": [] for k in range(n + 1)}})
        day["time"].append(t)
        day["previous_day0"].append(h["temperature_2m"][i])
        for k in range(1, n + 1):
            day[f"previous_day{k}"].append(h[f"temperature_2m_previous_day{k}"][i])
    return out


def _complete(v: dict) -> bool:
    # whole UTC day, and the API actually has history for it
    return len(v["time"]) == 24 and any(x is not None for x in v["previous_day1"])


def _ranges(missing: list[date]) -> list[tuple[date, date]]:
    """Contiguous runs of missing days, cut into chunks of at most CHUNK_DAYS."""
    out = []
    for d in missing:
        if out and d == out[-1][1] + timedelta(days=1) and (d - out[-1][0]).days < CHUNK_DAYS:
            out[-1] = (out[-1][0], d)
        else:
            out.append((d, d))
    return out


async def main() -> None:
    ap = argparse.ArgumentParser(description="Backfill deterministic previous runs into deterministic_previous_runs")
    ap.add_argument("--models", default=",".join(MODELS), help=f"comma-separated (default: {','.join(MODELS)})")
    ap.add_argument("--start", default=None,
                    help=f"first UTC day; default: first stored day per model and city, or {DEFAULT_START} if none")
    ap.add_argument("--end", default=None, help="last UTC day (default: yesterday)")
    ap.add_argument("--cities", default=None, help="comma-separated list (default: all of cities_seen)")
    ap.add_argument("--dry-run", action="store_true", help="read-only connection, writes nothing")
    args = ap.parse_args()

    logger.remove()
    logger.add(sys.stderr, colorize=True,
               format="<green>{time:HH:mm:ss}</green> <level>{level:<8}</level> {message}")

    models = [m.strip() for m in args.models.split(",") if m.strip()]
    unknown = [m for m in models if m not in MODELS]
    if unknown:
        sys.exit(f"unknown models: {', '.join(unknown)} (known: {', '.join(MODELS)})")

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    end = min(date.fromisoformat(args.end), yesterday) if args.end else yesterday

    settings = {"default_transaction_read_only": "on"} if args.dry_run else {}
    conn = await asyncpg.connect(_load_dsn(), server_settings=settings)
    try:
        if args.dry_run:
            logger.info("dry-run: read-only connection, nothing will be written")
        else:
            await conn.execute(SCHEMA_PATH.read_text())  # idempotent; creates the table if missing

        cities = [dict(r) for r in await conn.fetch("SELECT city, lat, lon FROM cities_seen ORDER BY city")]
        if args.cities:
            want = {c.strip().lower() for c in args.cities.split(",") if c.strip()}
            unknown = want - {c["city"] for c in cities}
            if unknown:
                logger.warning("not in cities_seen, ignored: {}", ", ".join(sorted(unknown)))
            cities = [c for c in cities if c["city"] in want]

        have_table = await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", TABLE)
        total = 0
        t0 = time.monotonic()
        for model in models:
            stored: dict[str, set[date]] = {}
            if have_table:
                for r in await conn.fetch(f"SELECT city, date FROM {TABLE} WHERE model = $1", model):
                    stored.setdefault(r["city"], set()).add(date.fromisoformat(r["date"]))
            logger.info("{}: {} cities, up to {} UTC ({} already have data)",
                        model, len(cities), end, sum(c["city"] in stored for c in cities))

            n_model = 0
            for i, c in enumerate(cities, 1):
                prefix = f"{model} [{i}/{len(cities)}] {c['city']}"
                have = stored.get(c["city"], set())
                if args.start:
                    start = date.fromisoformat(args.start)
                else:
                    start = min(have) if have else date.fromisoformat(DEFAULT_START)
                missing = [start + timedelta(days=k) for k in range((end - start).days + 1)]
                missing = [d for d in missing if d not in have]
                if not missing:
                    logger.info("{}: up to date", prefix)
                    continue

                n = 0
                try:
                    for d0, d1 in _ranges(missing):
                        days = await asyncio.to_thread(fetch_days, model, c["lat"], c["lon"], d0, d1)
                        fetched_at = datetime.now(timezone.utc).isoformat()
                        rows = [(c["city"], model, day, fetched_at, json.dumps(v))
                                for day, v in sorted(days.items()) if _complete(v)]
                        if rows and not args.dry_run:
                            await conn.executemany(
                                f"""
                                INSERT INTO {TABLE} (city, model, date, fetched_at, data)
                                VALUES ($1, $2, $3, $4, $5)
                                ON CONFLICT (city, model, date) DO NOTHING
                                """,
                                rows,
                            )
                        skipped = len(days) - len(rows)
                        logger.debug("{}: {} → {}: {} days{}", prefix, d0, d1, len(rows),
                                     f" ({skipped} without data)" if skipped else "")
                        n += len(rows)
                        await asyncio.sleep(PAUSE_SECONDS)
                except NoData:
                    logger.warning("{}: the model has no data for this location, skipped", prefix)
                    continue

                n_model += n
                verb = "would insert" if args.dry_run else "inserted"
                logger.success("{}: {} {} days ({} missing)", prefix, verb, n, len(missing))
            total += n_model
            logger.success("{}: {} rows", model, n_model)

        logger.success("done: {} rows{} in {:.0f}s, up to {}", total,
                       " (dry-run)" if args.dry_run else "", time.monotonic() - t0, end)
    finally:
        await conn.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.warning("interrupted: rows already inserted are kept; rerun to resume")
