"""
Backfill of ECMWF IFS ENS 0.25° history from the Google mirror of ECMWF open data -> Neon,
table ecmwf_ens_forecasts (same rows as the live collector, origin 'backfill', published_at NULL).

History on GCS (checked 2026-12-08, no missing days): ENS 0.25° since 2024-03 with 2t only,
with mx2t3/mn2t3 since 2024-11-15. Default start is that date.

Volume: each field is global (~310 KB per member), so one run with mx2t3 for steps 3..72
is ~380 MB downloaded (~40 s from GCS) to keep a few MB of station values. 00z+12z for a
year is ~280 GB downloaded.

Incremental: a run is skipped when every city in cities_seen already has it; otherwise the
run is downloaded and only the missing cities are inserted. Goes newest -> oldest so the
recent past is usable first. Safe to stop and restart.

Usage:
    uv run python backfill_ecmwf.py                                  # 2024-11-15 .. yesterday, 00z and 12z
    uv run python backfill_ecmwf.py --dry-run --start 2026-12-01 --end 2026-12-01 --cities london
    uv run python backfill_ecmwf.py --start 2026-06-01 --runs 0,6,12,18 --max-step 48
"""

import argparse
import asyncio
import json
import logging
import time
from datetime import date, datetime, timedelta, timezone

import numpy as np

from db_neon import Database
from services import ecmwf_opendata as eod

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s", datefmt="%H:%M:%S")
logger = logging.getLogger("backfill_ecmwf")

DEFAULT_START = "2024-11-15"   # first day with mx2t3 in the open data
PARAMS = ["mx2t3"]


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", default=DEFAULT_START)
    ap.add_argument("--end", default=(date.today() - timedelta(days=1)).isoformat())
    ap.add_argument("--runs", default="0,12", help="run hours, e.g. 0,12 or 0,6,12,18")
    ap.add_argument("--max-step", type=int, default=72)
    ap.add_argument("--cities", help="comma-separated subset of cities_seen")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--dry-run", action="store_true", help="download and print, write nothing")
    a = ap.parse_args()

    steps = list(range(3, a.max_step + 1, 3))
    hours = [int(h) for h in a.runs.split(",")]
    db = Database()
    await db.connect(apply_schema=not a.dry_run)
    try:
        cities = await db.get_cities()
        if a.cities:
            want = {c.strip() for c in a.cities.split(",")}
            cities = [c for c in cities if c["city"] in want]
        if not cities:
            raise SystemExit("no cities")
        done = {} if a.dry_run else await db.get_ecmwf_cities_by_run(eod.MODEL)

        runs = []
        d = date.fromisoformat(a.end)
        while d >= date.fromisoformat(a.start):
            for h in sorted(hours, reverse=True):
                runs.append(datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc))
            d -= timedelta(days=1)

        t_start, n_done = time.time(), 0
        for k, run in enumerate(runs, 1):
            missing = [c for c in cities if c["city"] not in done.get(run.isoformat(), set())]
            if not missing:
                continue
            points = eod.Points([c["city"] for c in missing],
                                np.array([c["lat"] for c in missing]), np.array([c["lon"] for c in missing]))
            try:
                res = await asyncio.to_thread(eod.fetch_run, run, steps, PARAMS, points, ("gcs",), a.workers)
            except FileNotFoundError as e:
                logger.warning("%s: not on GCS (%s), skipped", run.isoformat(), e)
                continue
            except Exception:
                logger.exception("%s: failed, skipped", run.isoformat())
                continue

            fetched_at = datetime.now(timezone.utc).isoformat()
            stored = 0
            for c in missing:
                payload = eod.city_payload(res, c["city"], c["lat"], c["lon"])
                if a.dry_run:
                    mx = np.array(payload["mx2t3"], dtype=float)
                    logger.info("  %s: %d steps x %d members, step %dh mean %.1f °C sd %.2f", c["city"],
                                mx.shape[0], mx.shape[1], steps[0], np.nanmean(mx[0]), np.nanstd(mx[0]))
                    continue
                if await db.add_ecmwf_forecast(
                    city=c["city"], model=eod.MODEL, run_time=run.isoformat(), published_at=None,
                    fetched_at=fetched_at, origin="backfill", horizon=steps[-1], data=json.dumps(payload),
                ):
                    stored += 1
            n_done += 1
            rate = (time.time() - t_start) / n_done
            logger.info("%s: %d rows, %d members, %.0f s, %.0f MB | %d/%d runs, ~%.1f h left",
                        run.isoformat(), stored, len(res.members), res.seconds,
                        sum(res.bytes_by_source.values()) / 1e6, k, len(runs), rate * (len(runs) - k) / 3600)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
