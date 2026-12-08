"""
OpenMeteo service (Neon Postgres version).

Sleeps until just before the next expected ECMWF model run, then polls
meta.json every few minutes until the new run is available. Once detected,
downloads forecasts for all known cities and stores them in the DB.
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone

import requests

from db_neon import Database

logger = logging.getLogger(__name__)

MODEL = "ecmwf_ifs025"
META_URL = f"https://api.open-meteo.com/data/{MODEL}/static/meta.json"
ENSEMBLE_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
FORECAST_DAYS = 5

WAKE_EARLY_SECONDS = 600   # wake up 10 min before expected run
POLL_INTERVAL_SECONDS = 300  # poll every 5 min while waiting for new run

HOURLY_VARS = ["temperature_2m"]


def _fetch_meta() -> dict:
    resp = requests.get(META_URL, timeout=10)
    resp.raise_for_status()
    return resp.json()


def _fetch_forecasts(cities: list[dict]) -> list[dict]:
    """Fetch ensemble forecasts for all cities in one API call."""
    lats = ",".join(str(c["lat"]) for c in cities)
    lons = ",".join(str(c["lon"]) for c in cities)
    params = {
        "latitude": lats,
        "longitude": lons,
        "models": MODEL,
        "hourly": HOURLY_VARS,
        "forecast_days": FORECAST_DAYS,
    }
    resp = requests.get(ENSEMBLE_URL, params=params, timeout=60)
    if not resp.ok:
        logger.error("[OpenMeteo-neon] API error %s: %s", resp.status_code, resp.text)
    resp.raise_for_status()
    data = resp.json()
    # Single location returns a dict; multiple locations return a list
    return data if isinstance(data, list) else [data]


class OpenMeteoService:
    def __init__(self, db: Database) -> None:
        self.db = db

    async def run(self) -> None:
        # Always check immediately on startup
        await self._wait_and_fetch()

    async def _wait_and_fetch(self) -> None:
        while True:
            try:
                meta = await asyncio.to_thread(_fetch_meta)
            except Exception:
                logger.exception("[OpenMeteo-neon] failed to fetch meta.json, retrying in 5 min")
                await asyncio.sleep(POLL_INTERVAL_SECONDS)
                continue

            last_run_availability_time = meta["last_run_availability_time"]
            update_interval_seconds = meta["update_interval_seconds"]
            run_iso = datetime.fromtimestamp(last_run_availability_time, tz=timezone.utc).isoformat()

            latest_stored = await self.db.get_latest_run_time(MODEL)

            next_run = datetime.fromtimestamp(
                last_run_availability_time + update_interval_seconds, tz=timezone.utc
            )
            wake_at = next_run - timedelta(seconds=WAKE_EARLY_SECONDS)
            sleep_seconds = (wake_at - datetime.now(timezone.utc)).total_seconds()

            if not latest_stored or latest_stored < run_iso:
                # New run available — download it, then sleep until before the next one
                await self._fetch_and_store(run_iso)
                if sleep_seconds > 0:
                    logger.info("[OpenMeteo-neon] next run expected at %s, sleeping %.0f min", next_run.isoformat(), sleep_seconds / 60)
                    await asyncio.sleep(sleep_seconds)
            elif sleep_seconds > 0:
                # Run not yet available — sleep until close to the expected time, then start polling
                logger.info("[OpenMeteo-neon] next run expected at %s, sleeping %.0f min", next_run.isoformat(), sleep_seconds / 60)
                await asyncio.sleep(sleep_seconds)
            else:
                # Past the expected time but run not available yet — poll every few minutes
                logger.info("[OpenMeteo-neon] run overdue, polling in %d min", POLL_INTERVAL_SECONDS // 60)
                await asyncio.sleep(POLL_INTERVAL_SECONDS)

    async def _fetch_and_store(self, run_iso: str) -> None:
        logger.info("[OpenMeteo-neon] new run detected: %s", run_iso)

        cities = await self.db.get_cities()
        if not cities:
            logger.info("[OpenMeteo-neon] no cities yet, skipping")
            return

        try:
            results = await asyncio.to_thread(_fetch_forecasts, cities)
        except Exception:
            logger.exception("[OpenMeteo-neon] failed to fetch forecasts")
            return

        fetched_at = datetime.now(timezone.utc).isoformat()

        for i, city_data in enumerate(results):
            city = cities[i]["city"]
            city_data["last_run_availability_time"] = run_iso
            await self.db.add_forecast(
                city=city,
                model=MODEL,
                fetched_at=fetched_at,
                last_run_availability_time=run_iso,
                horizon=FORECAST_DAYS,
                data=json.dumps(city_data),
            )
            logger.info("[OpenMeteo-neon] stored forecast for %s", city)

        await self.db.notify(
            "openmeteo", tabla="openmeteo_forecasts", modelo=MODEL, run=run_iso,
            guardado=fetched_at, filas=len(results),
        )
        logger.info("[OpenMeteo-neon] done — %d cities stored", len(results))
