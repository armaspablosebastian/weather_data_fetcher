"""
METAR service (Neon Postgres version).

Fetches the latest observations from aviationweather.gov for all known cities
and stores new ones in the DB. Polls every minute asking for the last 3 h (fast,
~25 KB). AWC itself shows a METAR 1-8 min after its nominal time depending on the
country, so a 1 min poll adds at most ~1 min on top of that.

AWC filters by observation time, so the 3 h window never sees a report that reaches
AWC later than that (Lagos DNMM often arrives 3-6 h late), nor what was missed while
AWC or this service was failing. So the first pass after starting, and one pass every
WIDE_EVERY_SECONDS after that, asks for 24 h.
"""

import asyncio
import json
import logging
import time
from datetime import datetime, timezone

import requests

from db_neon import Database

logger = logging.getLogger(__name__)

METAR_URL = "https://aviationweather.gov/api/data/metar"
POLL_INTERVAL_SECONDS = 60
HOURS_FIRST = 24  # wide pass: late reports and whatever was missed while stopped or failing
HOURS = 3         # regular passes (AWC only accepts whole hours)
WIDE_EVERY_SECONDS = 3600  # a wide pass this often (11 small requests, ~15 s)
AWC_MAX_RESULTS = 400  # AWC silently cuts every answer at 400 observations
# stations per request so an answer stays under that cap (a station sends up to ~2-3 per hour)
STATIONS_PER_REQUEST = {HOURS_FIRST: 5, HOURS: 25}


def _fetch_observations(icao_codes: list[str], hours: int) -> list[dict]:
    per = STATIONS_PER_REQUEST.get(hours, 5)
    out = []
    for i in range(0, len(icao_codes), per):
        chunk = icao_codes[i:i + per]
        if i:
            time.sleep(0.5)  # be gentle: AWC answers bursts with error pages
        for attempt in range(3):
            resp = requests.get(METAR_URL, params={"ids": ",".join(chunk), "format": "json", "hours": hours},
                                timeout=30)
            if resp.ok:
                break
            logger.warning("[METAR-neon] API error %s (try %d/3): %s", resp.status_code, attempt + 1,
                           " ".join(resp.text[:300].split())[:200])  # error pages carry \r: keep the log line readable
            time.sleep(3 * (attempt + 1))
        resp.raise_for_status()
        data = resp.json()
        if len(data) >= AWC_MAX_RESULTS:
            logger.warning("[METAR-neon] AWC answer hit its %d-result cap (%s): some observations missing",
                           AWC_MAX_RESULTS, ",".join(chunk))
        out += data
    return out


class MetarService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def run(self) -> None:
        last_wide = None  # when the last wide pass that worked started
        while True:
            started = time.monotonic()
            wide = last_wide is None or started - last_wide >= WIDE_EVERY_SECONDS
            try:
                # a wide pass that fails is repeated on the next minute
                if await self._fetch_and_store(HOURS_FIRST if wide else HOURS) and wide:
                    last_wide = started
            except Exception:
                # never let an error escape: it would take down the whole gather()
                logger.exception("[METAR-neon] pass failed")
            # one pass per minute, not one minute after each pass ends
            await asyncio.sleep(max(5.0, POLL_INTERVAL_SECONDS - (time.monotonic() - started)))

    async def _fetch_and_store(self, hours: int = HOURS) -> bool:
        """One pass. Returns False if AWC could not be read."""
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[METAR-neon] no cities yet, skipping")
            return False

        icao_by_city = {c["icao"]: c["city"] for c in cities}
        icao_codes = list(icao_by_city.keys())

        logger.debug("[METAR-neon] fetching observations for %d stations", len(icao_codes))

        try:
            observations = await asyncio.to_thread(_fetch_observations, icao_codes, hours)
        except Exception:
            logger.exception("[METAR-neon] failed to fetch observations")
            return False

        candidates = []
        for obs in observations:
            icao, report_time = obs.get("icaoId"), obs.get("reportTime")
            if icao in icao_by_city and report_time:
                candidates.append(obs)
        # one query to drop what we already have, instead of one INSERT per observation
        stored = await self.db.existing_observations([(o["icaoId"], o["reportTime"]) for o in candidates])

        new_count = 0
        for obs in candidates:
            icao, reportTime = obs["icaoId"], obs["reportTime"]
            if (icao, reportTime) in stored:
                continue
            city = icao_by_city[icao]
            temp = obs.get("temp")

            added = await self.db.add_observation(
                city=city,
                icao=icao,
                reportTime=reportTime,
                temp=temp,
                data=json.dumps(obs),
            )
            if added:
                new_count += 1
                await self.db.notify(
                    "metar", tabla="metar_observations", city=city, icao=icao, report_time=reportTime,
                    temp=temp, metar_type=obs.get("metarType"), receipt_time=obs.get("receiptTime"),
                    raw=obs.get("rawOb"),
                )

        if new_count or hours == HOURS_FIRST:
            logger.info("[METAR-neon] done — %d new observations", new_count)
        return True
