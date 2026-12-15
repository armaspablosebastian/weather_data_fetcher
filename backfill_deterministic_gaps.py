"""
Fills gaps in deterministic_forecasts: runs the live service (services/models_neon.py) missed.

For each model and city, the expected cadence is the most common interval between stored
initialisation times (it depends on the city: HRRR is hourly in the US, ICON-EU every 3 h in
Europe, the global domains every 6 or 12 h). A run is missing when two stored runs are further
apart than that.

Each missing run is rebuilt as close as possible to what the live service would have stored:

- That run comes from the Open-Meteo Single Runs API (`models=<seamless>&run=<init>`), which
  returns only the domain that has a run at that hour (e.g. ICON-D2 at 09Z, ICON global at 12Z).
- Hours that run does not cover (before its init, or past its horizon, where the live
  "seamless" answer falls back to a coarser domain) are taken from the previous stored row,
  which already had those coarser runs.
- `last_run_availability_time` is estimated as init + the median delay of that model and city,
  kept strictly between the neighbouring rows. `data.backfill` is true and
  `data.availability_estimated` says the availability is an estimate.

No NOTIFY is sent: these rows are history, the live listeners must not react to them.

Open-Meteo does not keep every run: ICON runs it never processed and HRRR's hourly
(non-synoptic) runs come back empty or "not available". Those are reported and skipped.

Usage:
    uv run python backfill_deterministic_gaps.py --dry-run                 # what would be filled
    uv run python backfill_deterministic_gaps.py                           # fill everything
    uv run python backfill_deterministic_gaps.py --models icon_seamless --since 2026-12-10
"""

import argparse
import asyncio
import json
import statistics
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import asyncpg
import requests
from loguru import logger

from db_neon import _load_dsn

TABLE = "deterministic_forecasts"
URL = "https://single-runs-api.open-meteo.com/v1/forecast"
MODELS = ["icon_seamless", "gfs_seamless", "ukmo_seamless", "gem_seamless"]
FORECAST_DAYS = 6          # same as the live service: 144 h from 00 UTC of the day
PAUSE_SECONDS = 0.5
HTTP_TIMEOUT = 60
HTTP_RETRIES = 4


class NotAvailable(Exception):
    """Open-Meteo does not have that run (or has no data for this location)."""


def _utc(texto: str) -> datetime:
    d = datetime.fromisoformat(texto)
    return d.astimezone(timezone.utc) if d.tzinfo else d.replace(tzinfo=timezone.utc)


def fetch_run(model: str, lat: float, lon: float, init: datetime) -> dict:
    """The single run `init` at the point: {'YYYY-MM-DDTHH:00': °C} without nulls, plus the raw response."""
    params = {"latitude": f"{lat:.4f}", "longitude": f"{lon:.4f}", "models": model,
              "hourly": "temperature_2m", "run": init.strftime("%Y-%m-%dT%H:%M"),
              "forecast_days": FORECAST_DAYS + 1, "timezone": "GMT"}
    for attempt in range(HTTP_RETRIES):
        try:
            resp = requests.get(URL, params=params, timeout=HTTP_TIMEOUT)
        except requests.RequestException as e:
            err = e
        else:
            if resp.status_code == 400:
                raise NotAvailable(resp.json().get("reason", resp.text[:200]))
            if resp.status_code == 429:
                logger.warning("Open-Meteo limit, waiting 60 s")
                time.sleep(60)
                continue
            if resp.ok:
                d = resp.json()
                h = d.get("hourly") or {}
                vals = {t: v for t, v in zip(h.get("time", []), h.get("temperature_2m", [])) if v is not None}
                if not vals:
                    raise NotAvailable("the run comes back empty")
                return {"valores": vals, "respuesta": d}
            err = RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"Single Runs API failed after {HTTP_RETRIES} attempts: {err}")


def find_gaps(rows: list[dict]) -> list[tuple[dict, datetime, dict | None]]:
    """rows of one (model, city) sorted by init → [(previous row, missing init, next row)]."""
    inits = [r["init"] for r in rows]
    steps = [b - a for a, b in zip(inits, inits[1:])]
    if not steps:
        return []
    step = Counter(steps).most_common(1)[0][0]
    out = []
    for prev, nxt in zip(rows, rows[1:]):
        t = prev["init"] + step
        while t < nxt["init"]:
            out.append((prev, t, nxt))
            t += step
    return out


def build_row(prev: dict, nxt: dict, init: datetime, run: dict, delay: timedelta, model: str) -> tuple[str, dict]:
    """(availability, data) of the rebuilt row."""
    lo = prev["avail"] + timedelta(seconds=1)
    hi = nxt["avail"] - timedelta(seconds=1)
    avail = min(max(init + delay, lo), hi)
    day0 = avail.replace(hour=0, minute=0, second=0, microsecond=0)
    times = [(day0 + timedelta(hours=k)).strftime("%Y-%m-%dT%H:%M") for k in range(24 * FORECAST_DAYS)]
    p = json.loads(prev["data"])
    ph = dict(zip(p["hourly"]["time"], p["hourly"]["temperature_2m"]))
    temps = [run["valores"].get(t, ph.get(t)) for t in times]
    r = run["respuesta"]
    data = {k: p.get(k) for k in ("latitude", "longitude", "utc_offset_seconds", "timezone",
                                  "timezone_abbreviation", "elevation")}
    data |= {"generationtime_ms": r.get("generationtime_ms"),
             "hourly_units": {"time": "iso8601", "temperature_2m": "°C"},
             "hourly": {"time": times, "temperature_2m": temps},
             "last_run_availability_time": avail.isoformat(),
             "runs": {"single_run": {"model": model, "init": init.isoformat(), "avail": avail.isoformat()},
                      "previous_row": p.get("runs")},
             "backfill": True, "availability_estimated": True}
    return avail.isoformat(), data


async def main() -> None:
    ap = argparse.ArgumentParser(description="Fill missed runs in deterministic_forecasts")
    ap.add_argument("--models", help=f"comma-separated, default: {','.join(MODELS)}")
    ap.add_argument("--cities", help="comma-separated, default: all")
    ap.add_argument("--since", help="only gaps from this UTC date (YYYY-MM-DD)")
    ap.add_argument("--dry-run", action="store_true", help="fetch and report, insert nothing")
    args = ap.parse_args()
    models = [m.strip() for m in args.models.split(",")] if args.models else MODELS
    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc) if args.since else None

    conn = await asyncpg.connect(_load_dsn())
    try:
        if args.dry_run:
            await conn.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
        coords = {r["city"]: (r["lat"], r["lon"]) for r in await conn.fetch("SELECT city, lat, lon FROM cities_seen")}
        fetched = await conn.fetch(
            f"""SELECT DISTINCT ON (model, city, last_run_initialisation_time)
                       model, city, last_run_initialisation_time AS i, last_run_availability_time AS a, data
                FROM {TABLE} WHERE model = ANY($1::text[])
                ORDER BY model, city, last_run_initialisation_time, last_run_availability_time""", models)
        grupos: dict[tuple[str, str], list[dict]] = {}
        for r in fetched:
            grupos.setdefault((r["model"], r["city"]), []).append(
                {"init": _utc(r["i"]), "avail": _utc(r["a"]), "data": r["data"]})
        want = {c.strip().lower() for c in args.cities.split(",")} if args.cities else None

        stats = Counter()
        sin_datos = Counter()
        t0 = time.monotonic()
        for (model, city), rows in sorted(grupos.items()):
            if want and city not in want:
                continue
            rows.sort(key=lambda r: r["init"])
            gaps = [g for g in find_gaps(rows) if not since or g[1] >= since]
            if not gaps:
                continue
            delay = timedelta(seconds=statistics.median((r["avail"] - r["init"]).total_seconds() for r in rows))
            lat, lon = coords[city]
            for prev, init, nxt in gaps:
                tag = f"{model} {city} {init:%Y-%m-%d %H}Z"
                stats["missing"] += 1
                try:
                    run = await asyncio.to_thread(fetch_run, model, lat, lon, init)
                except NotAvailable as e:
                    stats["not_available"] += 1
                    sin_datos[(model, init)] += 1
                    logger.debug("{}: not in Open-Meteo ({})", tag, e)
                    continue
                avail, data = build_row(prev, nxt, init, run, delay, model)
                if args.dry_run:
                    stats["would_insert"] += 1
                    logger.info("{}: would insert (availability ~{}, {} h from the run)",
                                tag, avail[:16], len(run["valores"]))
                else:
                    res = await conn.execute(
                        f"""INSERT INTO {TABLE} (city, model, fetched_at, last_run_initialisation_time,
                                                 last_run_availability_time, horizon, data)
                            VALUES ($1, $2, $3, $4, $5, $6, $7)
                            ON CONFLICT (city, model, last_run_availability_time) DO NOTHING""",
                        city, model, datetime.now(timezone.utc).isoformat(), init.isoformat(), avail,
                        FORECAST_DAYS, json.dumps(data))
                    stats["inserted" if res == "INSERT 0 1" else "conflict"] += 1
                    logger.info("{}: {}", tag, "inserted" if res == "INSERT 0 1" else "already there, skipped")
                await asyncio.sleep(PAUSE_SECONDS)

        for (model, init), n in sorted(sin_datos.items(), key=lambda x: x[0][1]):
            logger.warning("{} {:%Y-%m-%d %H}Z: Open-Meteo no longer has it ({} cities), cannot be filled",
                           model, init, n)
        logger.success("done in {:.0f}s{}: {}", time.monotonic() - t0, " (dry-run)" if args.dry_run else "",
                       dict(stats))
    finally:
        await conn.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.warning("interrupted: rows already inserted are kept; rerun to resume")
