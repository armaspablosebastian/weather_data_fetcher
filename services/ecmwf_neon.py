"""
ECMWF ENS live collector (Neon Postgres version).

Downloads each IFS ENS 0.25° run straight from ECMWF open data, as soon as it is published,
and stores one row per city in ecmwf_ens_forecasts. Open-Meteo gets the same run 40 min to
~2 h later (measured 2026-12-07/08), and the market moves in the first minutes after ECMWF
publishes, so here speed is the point.

Cycle:
  1. Sleep until WAKE_EARLY before the scheduled publication of the next run
     (00z 07:40, 06z 13:04, 12z 19:40, 18z 01:04 UTC on data.ecmwf.int).
  2. Every POLL_SECONDS, HEAD the .index of the last step we need on data.ecmwf.int and on
     GCS. data.ecmwf.int releases the whole run at once at the scheduled time; the GCS
     mirror copies file by file over the next ~6 min.
  3. As soon as one has it, download mx2t3 for all members and steps up to FAST_MAX_STEP
     (72 h: D0..D+2 for every city; GCS for the steps it already has, ECMWF for the rest),
     insert and notify. published_at = when we first saw it.
  4. Then download the remaining steps up to MAX_STEP (120 h) and append them to the same
     rows (horizon goes from 72 to 120). If this fails, the rows stay at 72 and the next
     catch-up or backfill_ecmwf.py completes them.
A download that fails is retried (RETRY_DELAYS) for RETRY_FOR after the schedule, keeping
origin 'live' and published_at. On startup and after every cycle, the last LOOKBACK_RUNS
scheduled runs are checked and whatever is missing or short of MAX_STEP is downloaded
(origin 'catchup', published_at NULL; only the latest run is notified). Older holes are for
backfill_ecmwf.py. See docs/ecmwf.md.
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone

import numpy as np

from db_neon import Database
from services import ecmwf_opendata as eod

logger = logging.getLogger(__name__)

PARAMS = ["mx2t3"]                 # max 2 m temperature over the previous 3 h
FAST_STEPS = [s for s in eod.STEPS if s <= eod.FAST_MAX_STEP]
WAKE_EARLY = timedelta(minutes=3)
POLL_SECONDS = 5
GIVE_UP_AFTER = timedelta(hours=3)  # past the schedule: skip the run and wait for the next
RETRY_DELAYS = [15, 30, 60, 120, 300]  # seconds between tries of a failed download; the last repeats
RETRY_FOR = timedelta(hours=2)      # past the schedule: stop retrying, the catch-up takes over
LOOKBACK_RUNS = 8                   # runs checked by the catch-up (2 days)
CATCH_UP_MARGIN = timedelta(minutes=10)  # no catch-up download this close to the next run


class EcmwfService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def run(self) -> None:
        while True:
            # never let an error escape: it would take down the whole gather()
            try:
                await self._catch_up()
            except Exception:
                logger.exception("[ECMWF] catch-up failed")
            try:
                await self._next_run()
            except Exception:
                logger.exception("[ECMWF] cycle failed, the catch-up will retry the run")
                await asyncio.sleep(300)

    async def _catch_up(self) -> None:
        """Download what the last LOOKBACK_RUNS runs lack: whole runs, cities, or steps past 72 h."""
        cities = await self.db.get_cities()
        if not cities:
            return
        latest = eod.latest_scheduled_run()
        next_due = latest + timedelta(hours=6) + eod.PUBLISH_AFTER[(latest.hour + 6) % 24]
        runs = [latest - timedelta(hours=6 * k) for k in range(LOOKBACK_RUNS)]  # newest first
        stored = await self.db.get_ecmwf_horizons(eod.MODEL, runs[-1].isoformat())
        for run in runs:
            have = stored.get(run.isoformat(), {})
            if all(have.get(c["city"], 0) >= eod.MAX_STEP for c in cities):
                continue
            if datetime.now(timezone.utc) > next_due - CATCH_UP_MARGIN:
                logger.info("[ECMWF] next run is due, the rest of the catch-up waits")
                return
            logger.info("[ECMWF] catching up run %s", run.isoformat())
            try:
                # an old run is history: the listeners must not take it for a new one
                await self._fetch_and_store(run, published_at=None, origin="catchup", notify=run == latest)
            except Exception:
                logger.exception("[ECMWF] catch-up of run %s failed", run.isoformat())

    async def _next_run(self) -> None:
        now = datetime.now(timezone.utc)
        run = eod.latest_scheduled_run(now) + timedelta(hours=6)
        due = run + eod.PUBLISH_AFTER[run.hour]
        wait = (due - WAKE_EARLY - now).total_seconds()
        if wait > 0:
            logger.info("[ECMWF] next run %s due at %s, sleeping %.0f min", run.isoformat(), due.isoformat(), wait / 60)
            await asyncio.sleep(wait)

        last = FAST_STEPS[-1]
        while True:
            for src in ("ecmwf", "gcs"):
                if await asyncio.to_thread(eod.exists, src, run, "enfo", last):
                    published_at = datetime.now(timezone.utc)
                    logger.info("[ECMWF] run %s found on %s at %s (%+.0f s from schedule)", run.isoformat(), src,
                                published_at.strftime("%H:%M:%S"), (published_at - due).total_seconds())
                    await self._store_live(run, published_at.isoformat(), due)
                    return
            if datetime.now(timezone.utc) > due + GIVE_UP_AFTER:
                logger.warning("[ECMWF] run %s not published %s after schedule, skipped", run.isoformat(), GIVE_UP_AFTER)
                return
            await asyncio.sleep(POLL_SECONDS)

    async def _store_live(self, run: datetime, published_at: str, due: datetime) -> None:
        """Download a run just published; a failure is retried instead of losing the run."""
        attempt = 0
        while True:
            try:
                await self._fetch_and_store(run, published_at, origin="live")
                return
            except Exception:
                if datetime.now(timezone.utc) > due + RETRY_FOR:
                    raise
                delay = RETRY_DELAYS[min(attempt, len(RETRY_DELAYS) - 1)]
                attempt += 1
                logger.exception("[ECMWF] run %s: download failed (try %d), retrying in %d s",
                                 run.isoformat(), attempt, delay)
                await asyncio.sleep(delay)

    async def _fetch_and_store(self, run: datetime, published_at: str | None, origin: str,
                               notify: bool = True) -> int:
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[ECMWF] no cities yet, skipping")
            return 0
        have = (await self.db.get_ecmwf_horizons(eod.MODEL, run.isoformat())).get(run.isoformat(), {})
        new = [c for c in cities if c["city"] not in have]
        stored = 0
        if new:
            stored = await self._phase1(run, new, published_at, origin, notify)
        horizon = {c["city"]: have.get(c["city"], FAST_STEPS[-1]) for c in cities}
        short = [c for c in cities if horizon[c["city"]] < eod.MAX_STEP]
        if short:
            await self._phase2(run, short, [s for s in eod.STEPS if s > min(horizon[c["city"]] for c in short)])
        return stored

    @staticmethod
    def _points(cities: list[dict]) -> eod.Points:
        return eod.Points([c["city"] for c in cities],
                          np.array([c["lat"] for c in cities]), np.array([c["lon"] for c in cities]))

    async def _phase1(self, run: datetime, cities: list[dict], published_at: str | None, origin: str,
                      notify: bool = True) -> int:
        """What the bot needs, as fast as possible: steps up to 72 h, insert and notify."""
        res = await asyncio.to_thread(eod.fetch_run, run, FAST_STEPS, PARAMS, self._points(cities), ("gcs", "ecmwf"))
        fetched_at = datetime.now(timezone.utc).isoformat()
        stored = 0
        for c in cities:
            payload = eod.city_payload(res, c["city"], c["lat"], c["lon"])
            payload["timing"] = {"seconds": round(res.seconds, 1), "bytes": res.bytes_by_source}
            if await self.db.add_ecmwf_forecast(
                city=c["city"], model=eod.MODEL, run_time=run.isoformat(), published_at=published_at,
                fetched_at=fetched_at, origin=origin, horizon=FAST_STEPS[-1], data=json.dumps(payload),
            ):
                stored += 1
        if stored and notify:
            await self.db.notify(
                "ecmwf", tabla="ecmwf_ens_forecasts", modelo=eod.MODEL, run=run.isoformat(),
                publicado=published_at, guardado=fetched_at, origen=origin, filas=stored,
                segundos=round(res.seconds, 1),
            )
        mb = {k: round(v / 1e6) for k, v in res.bytes_by_source.items()}
        logger.info("[ECMWF] run %s: %d rows up to %dh, %d members, %.0f s, MB %s", run.isoformat(), stored,
                    FAST_STEPS[-1], len(res.members), res.seconds, mb)
        return stored

    async def _phase2(self, run: datetime, cities: list[dict], steps: list[int]) -> None:
        """The remaining steps, appended to the rows already stored."""
        try:
            res = await asyncio.to_thread(eod.fetch_run, run, steps, PARAMS, self._points(cities), ("gcs", "ecmwf"))
            extended = 0
            for c in cities:
                payload = eod.city_payload(res, c["city"], c["lat"], c["lon"])
                if await self.db.extend_ecmwf_forecast(c["city"], eod.MODEL, run.isoformat(), payload,
                                                       eod.extend_payload):
                    extended += 1
            mb = {k: round(v / 1e6) for k, v in res.bytes_by_source.items()}
            logger.info("[ECMWF] run %s: %d rows extended to %dh, %.0f s, MB %s", run.isoformat(), extended,
                        steps[-1], res.seconds, mb)
        except Exception:
            logger.exception("[ECMWF] run %s: extension to %dh failed, rows keep their horizon "
                             "(the catch-up or backfill_ecmwf.py completes them)", run.isoformat(), steps[-1])
