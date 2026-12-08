"""
Entry point (Neon Postgres version).
"""

import asyncio
import logging
from datetime import datetime, timezone

from timezonefinder import TimezoneFinder

from db_neon import Database
from polymarket import extract_icao, get_active_temperature_markets
from services.metar_neon import MetarService
from services.ecmwf_neon import EcmwfService
from services.icon_neon import ICON_DETERMINISTIC, ICON_ENSEMBLE, IconService
from services.openmeteo_neon import OpenMeteoService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(message)s",
    datefmt="%H:%M:%S",
)

logger = logging.getLogger(__name__)

INTERVAL_SECONDS = 3600
tf = TimezoneFinder()


async def run_markets(db: Database) -> None:
    while True:
        logger.info("fetching active markets")
        try:
            markets = await asyncio.to_thread(get_active_temperature_markets)
        except Exception:
            logger.exception("failed to fetch markets")
            await asyncio.sleep(INTERVAL_SECONDS)
            continue

        now = datetime.now(timezone.utc).isoformat()

        for market in markets:
            city = market["city"]
            coords = market.get("station_coords")
            if not coords:
                continue
            lat, lon = coords
            tz = tf.timezone_at(lat=lat, lng=lon)
            if not tz:
                continue
            resolution_source = market.get("resolution_source", "")
            icao = extract_icao(resolution_source)
            if not icao:
                continue
            added = await db.add_city(city, lat, lon, tz, icao, now)
            if added:
                logger.info("new city: %s (%s, %s)", city, tz, icao)

        logger.info("done — %d markets", len(markets))
        await asyncio.sleep(INTERVAL_SECONDS)


async def main() -> None:
    db = Database()
    await db.connect()
    openmeteo = OpenMeteoService(db)
    metar = MetarService(db)
    icon = IconService(db, ICON_DETERMINISTIC)
    icon_eps = IconService(db, ICON_ENSEMBLE)
    ecmwf = EcmwfService(db)
    try:
        await asyncio.gather(
            run_markets(db),
            openmeteo.run(),
            metar.run(),
            icon.run(),
            icon_eps.run(),
            ecmwf.run(),
        )
    finally:
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
