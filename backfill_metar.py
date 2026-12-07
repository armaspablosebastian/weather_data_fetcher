"""
One-shot backfill of METAR observations from Iowa Environmental Mesonet (IEM).
Fills gaps left by ingestion outages. Conservative: only inserts a report if
no existing observation lies within ±10 minutes (protects the coverage guard
metrics from near-duplicate timestamps across sources).

Backfilled rows carry {"source": "iem_backfill", ...} in `data`.

Usage: uv run python backfill_metar.py
"""

import asyncio
import csv
import io
import json
from datetime import date, datetime, timedelta, timezone

import requests

from db_neon import Database

IEM_URL = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"

# fechas con huecos de ingesta (día UTC)
BROKEN_DATES = [
    date(2026, 5, 5),
    date(2026, 6, 21),
    date(2026, 7, 10),
    date(2026, 7, 20),
]


def fetch_iem_range(icao: str, start: date, end: date) -> list[tuple[str, float, dict]]:
    """Fetch METAR temps for a station from IEM over [start, end).

    Returns list of (report_time_iso_utc, temp_celsius, extra) where extra
    may contain lat/lon.
    """
    station = icao[1:] if icao.startswith("K") and len(icao) == 4 else icao
    params = {
        "station": station,
        "data": "tmpc",
        "year1": start.year, "month1": start.month, "day1": start.day,
        "year2": end.year, "month2": end.month, "day2": end.day,
        "tz": "Etc/UTC",
        "format": "onlycomma",
        "latlon": "yes",
        "missing": "empty",
        "trace": "empty",
    }
    resp = requests.get(IEM_URL, params=params, timeout=60)
    resp.raise_for_status()

    out = []
    reader = csv.DictReader(io.StringIO(resp.text))
    for row in reader:
        t = row.get("tmpc", "").strip()
        valid = row.get("valid", "").strip()   # 'YYYY-MM-DD HH:MM' UTC
        if not t or not valid:
            continue
        dt = datetime.strptime(valid, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
        iso = dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        extra = {}
        if row.get("lat"):
            extra["lat"] = float(row["lat"])
            extra["lon"] = float(row["lon"])
        out.append((iso, float(t), extra))
    return out


async def insert_if_gap(db: Database, city: str, icao: str,
                        report_iso: str, temp: float, extra: dict,
                        tolerance_min: int = 10) -> bool:
    """Insert an observation only if no existing report is within ±tolerance."""
    dt = datetime.fromisoformat(report_iso.replace("Z", "+00:00"))
    lo = dt - timedelta(minutes=tolerance_min)
    hi = dt + timedelta(minutes=tolerance_min)
    async with db._pool.acquire() as conn:
        exists = await conn.fetchval(
            """
            SELECT 1 FROM metar_observations
            WHERE icao = $1
              AND report_time::timestamptz >= $2
              AND report_time::timestamptz <= $3
            LIMIT 1
            """,
            icao, lo, hi,
        )
    if exists:
        return False
    data = {"source": "iem_backfill", **extra}
    return await db.add_observation(
        city=city,
        icao=icao,
        reportTime=report_iso,
        temp=temp,
        data=json.dumps(data),
    )


async def main():
    db = Database()
    await db.connect()

    cities = await db.get_cities()

    RETRY = {"sao paulo", "houston", "toronto", "jinan"}   # set vacío = todas
    if RETRY:
        cities = [c for c in cities if c["city"] in RETRY]

    print(f"{len(cities)} ciudades, {len(BROKEN_DATES)} fechas rotas")

    for c in cities:
        city, icao = c["city"], c["icao"]
        total_inserted = 0
        for d in BROKEN_DATES:
            try:
                reports = await asyncio.to_thread(
                    fetch_iem_range, icao, d - timedelta(days=1), d + timedelta(days=2)
                )
            except Exception as e:
                print(f"  {city} {d}: ERROR fetch IEM: {e}")
                continue

            inserted = 0
            for iso, temp, extra in reports:
                if await insert_if_gap(db, city, icao, iso, temp, extra):
                    inserted += 1
            total_inserted += inserted
            await asyncio.sleep(2)   # throttle para no gatillar 429 de IEM
        print(f"{city}: +{total_inserted} observaciones")

    await db.close()


if __name__ == "__main__":
    asyncio.run(main())