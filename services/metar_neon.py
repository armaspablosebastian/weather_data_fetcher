"""
METAR service (Neon Postgres version).

Fetches the latest observations from aviationweather.gov for all known cities
and stores new ones in the DB. Runs every 30 minutes.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

import requests

from db_neon import Database

logger = logging.getLogger(__name__)

METAR_URL = "https://aviationweather.gov/api/data/metar"
POLL_INTERVAL_SECONDS = 1800  # 30 minutes


def _fetch_observations(icao_codes: list[str]) -> list[dict]:
    params = {
        "ids": ",".join(icao_codes),
        "format": "json",
        "hours": 24,
    }
    resp = requests.get(METAR_URL, params=params, timeout=30)
    if not resp.ok:
        logger.error("[METAR-neon] API error %s: %s", resp.status_code, resp.text)
    resp.raise_for_status()
    return resp.json()


class MetarService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def run(self) -> None:
        while True:
            await self._fetch_and_store()
            await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def _fetch_and_store(self) -> None:
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[METAR-neon] no cities yet, skipping")
            return

        icao_by_city = {c["icao"]: c["city"] for c in cities}
        icao_codes = list(icao_by_city.keys())

        logger.info("[METAR-neon] fetching observations for %d stations", len(icao_codes))

        try:
            observations = await asyncio.to_thread(_fetch_observations, icao_codes)
        except Exception:
            logger.exception("[METAR-neon] failed to fetch observations")
            return

        new_count = 0
        for obs in observations:
            icao = obs.get("icaoId")
            if not icao:
                continue

            city = icao_by_city.get(icao)
            if not city:
                continue

            reportTime = obs.get("reportTime")
            if not reportTime:
                continue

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

        logger.info("[METAR-neon] done — %d new observations", new_count)
