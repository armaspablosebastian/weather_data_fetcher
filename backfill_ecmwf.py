"""
Backfill of ECMWF IFS ENS 0.25° history from the Google mirror of ECMWF open data -> Neon,
table ecmwf_ens_forecasts (same rows as the live collector, origin 'backfill', published_at NULL).

History on GCS (checked 2026-12-08, no missing days): ENS 0.25° since 2024-03 with 2t only,
with mx2t3/mn2t3 since 2024-11-15. Default start is that date.

Steps 3..MAX_STEP (120 h, see services/ecmwf_opendata.py for why). Volume: each field is
global (~310 KB per member), so one run with mx2t3 for 40 steps is ~630 MB downloaded
(~60 s from GCS) to keep a few MB of station values.

Incremental, per run:
  - cities without a row (only for the --runs hours): the whole run is downloaded and inserted;
  - rows with a shorter horizon (any run hour, also the live 06z/18z; e.g. the rows written
    with 72 h before MAX_STEP went to 120): only the missing steps are downloaded and
    appended to the row (data and horizon updated, the rest kept).
A run is skipped when every city has it up to --max-step. Goes newest -> oldest so the
recent past is usable first. Safe to stop and restart.

Usage:
    uv run python backfill_ecmwf.py                                  # 2024-11-15 .. yesterday
    uv run python backfill_ecmwf.py --dry-run --start 2026-12-01 --end 2026-12-01 --cities london
    uv run python backfill_ecmwf.py --start 2026-06-01 --runs 0,6,12,18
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
    ap.add_argument("--runs", default="0,12", help="run hours to create rows for, e.g. 0,12 or 0,6,12,18")
    ap.add_argument("--max-step", type=int, default=eod.MAX_STEP)
    ap.add_argument("--cities", help="comma-separated subset of cities_seen")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--dry-run", action="store_true", help="download and print, write nothing")
    a = ap.parse_args()

    all_steps = [s for s in eod.STEPS if s <= a.max_step]
    hours = {int(h) for h in a.runs.split(",")}
    db = Database()
    await db.connect(apply_schema=not a.dry_run)
    try:
        cities = await db.get_cities()
        if a.cities:
            want = {c.strip() for c in a.cities.split(",")}
            cities = [c for c in cities if c["city"] in want]
        if not cities:
            raise SystemExit("no cities")
        stored = await db.get_ecmwf_horizons(eod.MODEL)

        # every 6-hourly run in the range: new rows only for --runs, extensions for any hour
        runs = []
        d = date.fromisoformat(a.end)
        while d >= date.fromisoformat(a.start):
            for h in (18, 12, 6, 0):
                runs.append(datetime(d.year, d.month, d.day, h, tzinfo=timezone.utc))
            d -= timedelta(days=1)

        work = []
        for run in runs:
            have = stored.get(run.isoformat(), {})
            new = [c for c in cities if c["city"] not in have] if run.hour in hours else []
            short = [c for c in cities if c["city"] in have and have[c["city"]] < all_steps[-1]]
            if new or short:
                work.append((run, new, short, have))
        logger.info("%d runs to do: %d with new rows, %d with rows to extend",
                    len(work), sum(1 for w in work if w[1]), sum(1 for w in work if w[2]))

        t_start = time.time()
        for k, (run, new, short, have) in enumerate(work, 1):
            todo = new + short
            # new rows need every step; extensions only what the shortest row lacks
            first = 0 if new else min(have[c["city"]] for c in short)
            steps = [s for s in all_steps if s > first]
            points = eod.Points([c["city"] for c in todo],
                                np.array([c["lat"] for c in todo]), np.array([c["lon"] for c in todo]))
            try:
                res = await asyncio.to_thread(eod.fetch_run, run, steps, PARAMS, points, ("gcs",), a.workers)
            except FileNotFoundError as e:
                logger.warning("%s: not on GCS (%s), skipped", run.isoformat(), e)
                continue
            except Exception:
                logger.exception("%s: failed, skipped", run.isoformat())
                continue

            fetched_at = datetime.now(timezone.utc).isoformat()
            n_new = n_ext = 0
            for c in todo:
                payload = eod.city_payload(res, c["city"], c["lat"], c["lon"])
                if a.dry_run:
                    mx = np.array(payload["mx2t3"], dtype=float)
                    logger.info("  %s: %s, steps %d..%dh x %d members, last step mean %.1f °C sd %.2f", c["city"],
                                "new" if c in new else f"extend from {have[c['city']]}h", steps[0], steps[-1],
                                mx.shape[1], np.nanmean(mx[-1]), np.nanstd(mx[-1]))
                    continue
                if c in new:
                    n_new += await db.add_ecmwf_forecast(
                        city=c["city"], model=eod.MODEL, run_time=run.isoformat(), published_at=None,
                        fetched_at=fetched_at, origin="backfill", horizon=steps[-1], data=json.dumps(payload),
                    )
                else:
                    n_ext += await db.extend_ecmwf_forecast(c["city"], eod.MODEL, run.isoformat(), payload,
                                                            eod.extend_payload)
            rate = (time.time() - t_start) / k
            logger.info("%s: %d new, %d extended, steps %d..%dh, %.0f s, %.0f MB | %d/%d runs, ~%.1f h left",
                        run.isoformat(), n_new, n_ext, steps[0], steps[-1], res.seconds,
                        sum(res.bytes_by_source.values()) / 1e6, k, len(work), rate * (len(work) - k) / 3600)
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
