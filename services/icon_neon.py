"""
ICON service (Neon Postgres version).

Stores DWD ICON hourly temperature_2m forecasts from Open-Meteo for every city
in cities_seen, one row per city each time a new run affecting it becomes
available. Two variants share this code:

    ICON_DETERMINISTIC  icon_seamless       -> icon_forecasts
    ICON_ENSEMBLE       icon_seamless (EPS) -> icon_ensemble_forecasts
                        (control + temperature_2m_memberNN, stored as model
                        'icon_seamless_eps')

icon_seamless blends three DWD domains and each location uses the finest one
covering it:
    global  13 km, every 6 h  (EPS: 40 members, every 12 h)
    EU       7 km, every 3 h  (EPS: 40 members, every 6 h)
    D2       2 km, every 3 h  (EPS: 20 members, every 3 h)
A city's last_run_availability_time is the most recent among the domains that
cover it, so a new row appears whenever any of them updates. `data` is the
Open-Meteo response for the city (hourly times in UTC) plus
`last_run_availability_time` and `icon_runs` (init/availability per domain).

Run metadata is always read from api.open-meteo.com: the copies on
ensemble-api.open-meteo.com are stale.
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import requests

from db_neon import Database

logger = logging.getLogger(__name__)

META_URL = "https://api.open-meteo.com/data/{domain}/static/meta.json"
CHECK_INTERVAL_SECONDS = 600  # look for new runs every 10 min
HTTP_TIMEOUT = 60
HTTP_RETRIES = 4

# Approximate domain coverage (lat_min, lat_max, lon_min, lon_max); None = global.
EU_BOX = (29.5, 70.5, -23.5, 62.5)
D2_BOX = (43.18, 58.08, -3.94, 20.34)


@dataclass(frozen=True)
class IconVariant:
    tag: str                 # log prefix
    model: str               # value stored in the `model` column
    api_model: str           # `models` parameter for the API
    table: str
    url: str
    domains: dict            # domain -> coverage box
    batch: int               # locations per request
    forecast_days: int       # days requested, from today 00 UTC
    require_members: bool    # skip responses without ensemble members


ICON_DETERMINISTIC = IconVariant(
    tag="ICON",
    model="icon_seamless",
    api_model="icon_seamless",
    table="icon_forecasts",
    url="https://api.open-meteo.com/v1/forecast",
    domains={"dwd_icon": None, "dwd_icon_eu": EU_BOX, "dwd_icon_d2": D2_BOX},
    batch=50,
    forecast_days=6,
    require_members=False,
)

ICON_ENSEMBLE = IconVariant(
    tag="ICON-EPS",
    model="icon_seamless_eps",
    api_model="icon_seamless",
    table="icon_ensemble_forecasts",
    url="https://ensemble-api.open-meteo.com/v1/ensemble",
    domains={"dwd_icon_eps": None, "dwd_icon_eu_eps": EU_BOX, "dwd_icon_d2_eps": D2_BOX},
    batch=10,  # ~36 KB per location with 40 members
    forecast_days=6,
    require_members=True,
)


def _get_json(url: str, params: dict | None = None):
    """GET with retries (network errors, 429, 5xx). Blocking: call via to_thread."""
    last = None
    for attempt in range(HTTP_RETRIES):
        try:
            resp = requests.get(url, params=params, timeout=HTTP_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            last = e
            if attempt < HTTP_RETRIES - 1:
                time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed after {HTTP_RETRIES} attempts: {last}")


def _iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def _fetch_runs(domains: dict) -> dict:
    """{domain: {"init": iso, "avail": iso}} for the latest run of each domain."""
    out = {}
    for d in domains:
        m = _get_json(META_URL.format(domain=d))
        out[d] = {
            "init": _iso_utc(m["last_run_initialisation_time"]),
            "avail": _iso_utc(m["last_run_availability_time"]),
        }
    return out


def _covers(box, lat: float, lon: float) -> bool:
    return box is None or (box[0] <= lat <= box[1] and box[2] <= lon <= box[3])


def _fetch_forecasts(v: IconVariant, cities: list[dict]) -> list[dict]:
    """One Open-Meteo response per city, in the same order."""
    res = _get_json(v.url, {
        "latitude": ",".join(f"{c['lat']:.4f}" for c in cities),
        "longitude": ",".join(f"{c['lon']:.4f}" for c in cities),
        "models": v.api_model,
        "hourly": "temperature_2m",
        "forecast_days": v.forecast_days,
        "timezone": "GMT",
    })
    res = res if isinstance(res, list) else [res]
    if len(res) != len(cities):
        raise RuntimeError(f"Open-Meteo returned {len(res)} locations for {len(cities)} requested")
    return res


class IconService:
    def __init__(self, db: Database, variant: IconVariant) -> None:
        self.db = db
        self.v = variant

    async def run(self) -> None:
        while True:
            try:
                await self._check_once()
            except Exception:
                # never let an error escape: it would take down the whole gather()
                logger.exception("[%s] pass failed, retrying in %d min", self.v.tag, CHECK_INTERVAL_SECONDS // 60)
            await asyncio.sleep(CHECK_INTERVAL_SECONDS)

    async def _check_once(self) -> int:
        v = self.v
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[%s] no cities yet, skipping", v.tag)
            return 0

        runs = await asyncio.to_thread(_fetch_runs, v.domains)
        stored = await self.db.get_latest_icon_runs(v.table, v.model)

        todo = []
        for c in cities:
            city_runs = {d: r for d, r in runs.items() if _covers(v.domains[d], c["lat"], c["lon"])}
            avail = max(r["avail"] for r in city_runs.values())
            prev = stored.get(c["city"])
            if prev is None or datetime.fromisoformat(avail) > datetime.fromisoformat(prev):
                todo.append((c, city_runs, avail))

        if not todo:
            logger.info("[%s] no new runs (%d cities)", v.tag, len(cities))
            return 0

        logger.info("[%s] new runs for %d/%d cities", v.tag, len(todo), len(cities))
        fetched_at = datetime.now(timezone.utc).isoformat()
        stored_n = 0
        stored_cities = []

        # fetch and insert batch by batch, so a failure keeps what was already stored
        for i in range(0, len(todo), v.batch):
            chunk = todo[i:i + v.batch]
            responses = await asyncio.to_thread(_fetch_forecasts, v, [c for c, _, _ in chunk])

            for (c, city_runs, avail), d in zip(chunk, responses):
                hourly = d.get("hourly", {})
                temps = hourly.get("temperature_2m") or []
                has_members = any(k.startswith("temperature_2m_member") for k in hourly)
                if not any(t is not None for t in temps) or (v.require_members and not has_members):
                    logger.warning("[%s] empty response for %s, skipped", v.tag, c["city"])
                    continue

                latest = max(city_runs, key=lambda k: city_runs[k]["avail"])
                d["last_run_availability_time"] = avail
                d["icon_runs"] = city_runs
                if await self.db.add_icon_forecast(
                    table=v.table,
                    city=c["city"],
                    model=v.model,
                    fetched_at=fetched_at,
                    last_run_initialisation_time=city_runs[latest]["init"],
                    last_run_availability_time=avail,
                    horizon=v.forecast_days,
                    data=json.dumps(d),
                ):
                    stored_n += 1
                    stored_cities.append(c["city"])

        if stored_n:
            await self.db.notify(
                "icon", tabla=v.table, modelo=v.model, guardado=fetched_at,
                corridas=runs, ciudades=stored_cities,
            )
        logger.info("[%s] done — %d rows stored", v.tag, stored_n)
        return stored_n
