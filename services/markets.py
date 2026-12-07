"""
Markets service.

Runs every hour, fetches active temperature markets from Polymarket,
and persists any new cities (with coordinates and timezone) to the DB.
"""

import asyncio
import logging
from datetime import datetime, timezone

from timezonefinder import TimezoneFinder

from db import Database
from polymarket import get_active_temperature_markets
from services.base import BaseService

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 3600  # 1 hour


class MarketsService(BaseService):
    def __init__(self, bus, storage, db: Database) -> None:
        super().__init__("MarketsService", bus, storage)
        self.db = db
        self._tf = TimezoneFinder()

    async def run(self) -> None:
        while self._running:
            await self._fetch_and_store()
            await asyncio.sleep(INTERVAL_SECONDS)

    async def _fetch_and_store(self) -> None:
        logger.info("[%s] fetching active markets", self.name)

        try:
            markets = await asyncio.to_thread(get_active_temperature_markets)
        except Exception:
            logger.exception("[%s] failed to fetch markets", self.name)
            return

        now = datetime.now(timezone.utc).isoformat()
        new_cities = []

        for market in markets:
            city = market["city"]
            coords = market.get("station_coords")
            if not coords:
                logger.warning("[%s] no coords for %s, skipping", self.name, city)
                continue

            lat, lon = coords
            tz = self._tf.timezone_at(lat=lat, lng=lon)
            if not tz:
                logger.warning("[%s] could not resolve timezone for %s, skipping", self.name, city)
                continue

            added = await self.db.add_city(city, lat, lon, tz, now)
            if added:
                new_cities.append(city)
                logger.info("[%s] new city: %s (%s)", self.name, city, tz)

        logger.info("[%s] done — %d new cities, %d total markets", self.name, len(new_cities), len(markets))
