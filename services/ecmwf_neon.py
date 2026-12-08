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
  3. As soon as one has it, download mx2t3 for all members and steps (GCS for the steps it
     already has, ECMWF for the rest) and insert. published_at = when we first saw it.
On startup, if the latest published run is missing it is downloaded right away (origin
'catchup', published_at NULL). See docs/ecmwf.md.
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
STEPS = list(range(3, 73, 3))      # 3..72 h: covers D0..D+2 for every city
WAKE_EARLY = timedelta(minutes=3)
POLL_SECONDS = 5
GIVE_UP_AFTER = timedelta(hours=3)  # past the schedule: skip the run and wait for the next


class EcmwfService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def run(self) -> None:
        try:
            await self._catch_up()
        except Exception:
            logger.exception("[ECMWF] catch-up failed")
        while True:
            try:
                await self._next_run()
            except Exception:
                # never let an error escape: it would take down the whole gather()
                logger.exception("[ECMWF] cycle failed, retrying in 5 min")
                await asyncio.sleep(300)

    async def _catch_up(self) -> None:
        run = eod.latest_scheduled_run()
        done = await self.db.get_ecmwf_cities_by_run(eod.MODEL, run.isoformat())
        cities = await self.db.get_cities()
        if cities and not {c["city"] for c in cities} <= done.get(run.isoformat(), set()):
            logger.info("[ECMWF] catching up run %s", run.isoformat())
            await self._fetch_and_store(run, published_at=None, origin="catchup")

    async def _next_run(self) -> None:
        now = datetime.now(timezone.utc)
        run = eod.latest_scheduled_run(now) + timedelta(hours=6)
        due = run + eod.PUBLISH_AFTER[run.hour]
        wait = (due - WAKE_EARLY - now).total_seconds()
        if wait > 0:
            logger.info("[ECMWF] next run %s due at %s, sleeping %.0f min", run.isoformat(), due.isoformat(), wait / 60)
            await asyncio.sleep(wait)

        last = STEPS[-1]
        while True:
            for src in ("ecmwf", "gcs"):
                if await asyncio.to_thread(eod.exists, src, run, "enfo", last):
                    published_at = datetime.now(timezone.utc)
                    logger.info("[ECMWF] run %s found on %s at %s (%+.0f s from schedule)", run.isoformat(), src,
                                published_at.strftime("%H:%M:%S"), (published_at - due).total_seconds())
                    await self._fetch_and_store(run, published_at.isoformat(), origin="live")
                    return
            if datetime.now(timezone.utc) > due + GIVE_UP_AFTER:
                logger.warning("[ECMWF] run %s not published %s after schedule, skipped", run.isoformat(), GIVE_UP_AFTER)
                return
            await asyncio.sleep(POLL_SECONDS)

    async def _fetch_and_store(self, run: datetime, published_at: str | None, origin: str) -> int:
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[ECMWF] no cities yet, skipping")
            return 0
        points = eod.Points([c["city"] for c in cities],
                            np.array([c["lat"] for c in cities]), np.array([c["lon"] for c in cities]))
        res = await asyncio.to_thread(eod.fetch_run, run, STEPS, PARAMS, points, ("gcs", "ecmwf"))
        fetched_at = datetime.now(timezone.utc).isoformat()
        stored = 0
        for c in cities:
            payload = eod.city_payload(res, c["city"], c["lat"], c["lon"])
            payload["timing"] = {"seconds": round(res.seconds, 1), "bytes": res.bytes_by_source}
            if await self.db.add_ecmwf_forecast(
                city=c["city"], model=eod.MODEL, run_time=run.isoformat(), published_at=published_at,
                fetched_at=fetched_at, origin=origin, horizon=STEPS[-1], data=json.dumps(payload),
            ):
                stored += 1
        if stored:
            await self.db.notify(
                "ecmwf", tabla="ecmwf_ens_forecasts", modelo=eod.MODEL, run=run.isoformat(),
                publicado=published_at, guardado=fetched_at, origen=origin, filas=stored,
                segundos=round(res.seconds, 1),
            )
        mb = {k: round(v / 1e6) for k, v in res.bytes_by_source.items()}
        logger.info("[ECMWF] run %s: %d rows, %d members, %.0f s, MB %s", run.isoformat(), stored,
                    len(res.members), res.seconds, mb)
        return stored
