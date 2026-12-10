"""
Backfill of METAR history from Iowa Environmental Mesonet (IEM) -> Neon, table metar_observations,
in the same shape the live collector stores from AWC, so Zenith can train on it as is.

Why: the live collector started on 2026-05-05, but the ECMWF backfill reaches back to 2024-11-15;
without observations those runs can't be used for training. It also fills the holes the live
collector left while it was down (e.g. London had 27 whole days missing: 23/6-8/7, 24-25/7,
23-31/10).

Rows look like AWC's (checked against AWC on 54 stations: same report times, same temperatures):
  - temp: from the T-group (tenths of °C) when present, else the main temp/dew group. IEM's own
    tmpf/tmpc are not used: for US stations they come from whole °F and lose the tenths.
  - reportTime: the observation time, except routine METARs filed at minute >= 45, which AWC
    stamps with the next whole hour (e.g. KLGA 22:51 -> 23:00).
  - metarType: IEM calls every non-hourly report "special", also routine half-hourly ones.
    So a report is METAR if its minute of the hour shows up on at least half the days of the
    period fetched (routine reports come at fixed minutes, specials at random ones), SPECI
    otherwise. Checked against AWC over 30 days: 100 % agreement on hourly and half-hourly
    stations, also ones that switched schedule (ZGSZ, ZUUU); 97 % on MMMX, which files at
    irregular minutes.
  - data also carries "source": "iem", which keeps these rows apart from live ones.

Per station, from --start to today, it adds only the reports not stored yet: a report is skipped
if its report_time or its obsTime is already there for that station, so live AWC rows are never
duplicated nor touched. Only the stations in cities_seen (each city's current one) are backfilled.
Rows keep their icao, so a city that changed station (denver: KBKF until 2026-12-08, now KDEN)
has both in the table; readers pick the current one (Zenith joins on cities_seen.icao). That's why
the current station is filled even on days that have the old one's observations.
Before inserting, it deletes that station's rows from the old gap-filling script
(data.source = 'iem_backfill': no metarType, US temps in whole °F, unrounded times) and stores
those reports again in this format.

Safe to stop and re-run. IEM asks for gentle use: one request at a time, with a pause.

Usage:
    uv run python backfill_metar.py --dry-run --stations EGLC,KLGA     # print a sample, write nothing
    uv run python backfill_metar.py                                    # all stations, 2024-11-01 .. today
"""

import argparse
import asyncio
import csv
import io
import json
import logging
import re
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone

import requests

from db_neon import Database

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger("backfill_metar")

IEM_URL = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
DEFAULT_START = "2024-11-01"  # a bit before the first ECMWF run with mx2t3 (2024-11-15)
CHUNK_DAYS = 120              # days per IEM request
PAUSE_SECONDS = 6             # between IEM requests (it answers "Too many requests" otherwise)

T_GROUP = re.compile(r"\bT([01])(\d{3})([01])(\d{3})\b")             # RMK T01171089 -> 11.7 °C
MAIN_GROUP = re.compile(r"(?<!\S)(M?\d{2})/(M?\d{2}|//)?(?!\S)")      # 12/M09, M01/M03, 09/


def parse_temp(raw: str) -> float | None:
    m = T_GROUP.search(raw)
    if m:
        return (-1 if m.group(1) == "1" else 1) * int(m.group(2)) / 10
    m = MAIN_GROUP.search(raw.split(" RMK")[0])
    if m:
        v = m.group(1)
        return float(-int(v[1:]) if v.startswith("M") else int(v))
    return None


def iem_station(icao: str) -> str:
    """IEM names US ASOS stations without the K (KLGA -> LGA); the rest by ICAO."""
    return icao[1:] if icao.startswith("K") and len(icao) == 4 else icao


def fetch_iem(icao: str, start: date, end: date) -> list[tuple[datetime, str]]:
    """(observation time UTC, raw METAR) for [start, end), routine and special reports."""
    params = {
        "station": iem_station(icao), "data": "metar",
        "year1": start.year, "month1": start.month, "day1": start.day,
        "year2": end.year, "month2": end.month, "day2": end.day,
        "tz": "Etc/UTC", "format": "onlycomma", "latlon": "no", "missing": "M",
        "report_type": [3, 4],
    }
    for attempt in range(5):
        try:
            resp = requests.get(IEM_URL, params=params, timeout=300)
            if resp.ok and not resp.text.startswith("Too many"):
                break
            problem = f"{resp.status_code} {' '.join(resp.text[:200].split())}"
        except requests.RequestException as e:  # connection dropped mid-answer, timeout...
            problem = f"{type(e).__name__}: {e}"
        logger.warning("IEM %s %s..%s (try %d/5): %s", icao, start, end, attempt + 1, problem[:300])
        time.sleep(30 * (attempt + 1))
    else:
        raise RuntimeError(f"IEM keeps failing for {icao} {start}..{end}")
    out = []
    for row in csv.DictReader(io.StringIO(resp.text)):
        raw = (row.get("metar") or "").strip()
        if not raw or raw == "M":
            continue
        out.append((datetime.strptime(row["valid"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc), raw))
    return out


def regular_minutes(obs_times: list[datetime], days: int) -> set[int]:
    """Minutes of the hour seen on at least half the days: where routine METARs are filed."""
    counts = Counter(t.minute for t in obs_times)
    return {m for m, n in counts.items() if n >= 0.5 * days}


def to_row(city: str, icao: str, obs_time: datetime, raw: str, routine: set[int]):
    """(city, icao, report_time, temp, data) shaped like what the live collector stores from AWC."""
    kind = "METAR" if obs_time.minute in routine else "SPECI"
    report = obs_time
    if kind == "METAR" and obs_time.minute >= 45:
        report = obs_time.replace(minute=0) + timedelta(hours=1)
    report_time = report.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    temp = parse_temp(raw)
    data = {"icaoId": icao, "reportTime": report_time, "obsTime": int(obs_time.timestamp()),
            "receiptTime": None, "metarType": kind, "temp": temp, "rawOb": f"{kind} {raw}", "source": "iem"}
    return city, icao, report_time, temp, json.dumps(data)


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", default=DEFAULT_START)
    ap.add_argument("--stations", help="comma-separated ICAO subset")
    ap.add_argument("--from-station", help="resume: skip stations alphabetically before this ICAO")
    ap.add_argument("--dry-run", action="store_true", help="fetch and print a sample, write nothing")
    a = ap.parse_args()
    start = date.fromisoformat(a.start)

    db = Database()
    await db.connect(apply_schema=False)
    try:
        # one city per station (RKSI is under two names; the first one listed is kept)
        stations: dict[str, str] = {}
        for c in sorted(await db.get_cities(), key=lambda c: c["city"]):
            stations.setdefault(c["icao"], c["city"])
        if a.stations:
            want = {s.strip().upper() for s in a.stations.split(",")}
            stations = {i: c for i, c in stations.items() if i in want}
        if a.from_station:
            stations = {i: c for i, c in stations.items() if i >= a.from_station.strip().upper()}

        total = deleted = 0
        failed = []
        end = date.today() + timedelta(days=1)  # IEM's end day is exclusive
        for n, (icao, city) in enumerate(sorted(stations.items()), 1):
            t0 = time.monotonic()
            have_reports, have_obs = await db.observation_keys(icao)

            rows, routines, skipped, d = [], [], 0, start
            while d < end:
                e = min(d + timedelta(days=CHUNK_DAYS), end)
                try:
                    reports = await asyncio.to_thread(fetch_iem, icao, d, e)
                except Exception:
                    logger.exception("[%d/%d] %s (%s): IEM failed for %s..%s, station skipped (re-run it with "
                                     "--stations %s)", n, len(stations), icao, city, d, e, icao)
                    failed.append(icao)
                    break
                routine = regular_minutes([t for t, _ in reports], (e - d).days)
                routines.append(sorted(routine))
                for obs_time, raw in reports:
                    row = to_row(city, icao, obs_time, raw, routine)
                    if row[2] in have_reports or int(obs_time.timestamp()) in have_obs:
                        skipped += 1
                        continue
                    rows.append(row)
                d = e
                time.sleep(PAUSE_SECONDS)
            if icao in failed:
                continue  # nothing written or deleted for this station

            n_speci = sum('"metarType": "SPECI"' in r[4] for r in rows)
            no_temp = sum(r[3] is None for r in rows)
            if a.dry_run:
                logger.info("[%d/%d] %s (%s): would add %d reports (%d SPECI, %d without temp), %d already there; "
                            "routine minutes per chunk %s",
                            n, len(stations), icao, city, len(rows), n_speci, no_temp, skipped, routines)
                for r in rows[:2] + rows[-2:]:
                    logger.info("    %s %s %s", r[2], r[3], json.loads(r[4])["rawOb"])
                continue
            deleted += await db.delete_old_iem_gapfill(icao)
            added = await db.add_observations(rows)
            total += added
            logger.info("[%d/%d] %s (%s): +%d reports (%d SPECI, %d without temp), %d already there "
                        "(%.0f s)", n, len(stations), icao, city, added, n_speci, no_temp, skipped,
                        time.monotonic() - t0)
        logger.info("done: %d observations added, %d old gap-fill rows replaced", total, deleted)
        if failed:
            logger.warning("stations that failed, re-run with: --stations %s", ",".join(failed))
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
