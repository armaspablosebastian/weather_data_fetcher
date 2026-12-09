"""
Open-Meteo model service (Neon Postgres version): ICON, GFS, UKMO, GEM.

Stores each model's hourly temperature_2m forecast for every city in
cities_seen, one row per city each time a new run affecting it becomes
available. All variants share this code:

    ICON_DETERMINISTIC  icon_seamless       -> deterministic_forecasts
    GFS                 gfs_seamless        -> deterministic_forecasts
    UKMO                ukmo_seamless       -> deterministic_forecasts
    GEM                 gem_seamless        -> deterministic_forecasts
    ICON_ENSEMBLE       icon_seamless (EPS) -> icon_ensemble_forecasts
                        (control + temperature_2m_memberNN, stored as model
                        'icon_seamless_eps')

The "seamless" models blend several domains of the same centre and each
location uses the finest one covering it (see docs/deterministas.md). A city's
last_run_availability_time is the most recent among the domains that cover it,
so a new row appears whenever any of them updates. `data` is the Open-Meteo
response for the city (hourly times in UTC) plus `last_run_availability_time`
and `runs` (init/availability per domain).

Which domains cover a city is either a fixed box (ICON) or found by asking
Open-Meteo for that domain alone at the city ("probe"): it answers "No data is
available for this location" or all nulls when the city is outside.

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
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ENSEMBLE_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
CHECK_INTERVAL_SECONDS = 600  # look for new runs every 10 min
HTTP_TIMEOUT = 60
HTTP_RETRIES = 4

# Approximate domain coverage (lat_min, lat_max, lon_min, lon_max).
EU_BOX = (29.5, 70.5, -23.5, 62.5)
D2_BOX = (43.18, 58.08, -3.94, 20.34)


@dataclass(frozen=True)
class ModelVariant:
    tag: str                 # log prefix
    model: str               # value stored in the `model` column
    api_model: str           # `models` parameter for the API
    table: str
    url: str
    # meta.json domain -> coverage: None = global, a box, or the Open-Meteo
    # model name of that domain alone, to probe each city with
    domains: dict
    batch: int               # locations per request
    forecast_days: int       # days requested, from today 00 UTC
    require_members: bool    # skip responses without ensemble members
    tipo: str                # `tipo` of the notification


ICON_DETERMINISTIC = ModelVariant(
    tag="ICON",
    model="icon_seamless",
    api_model="icon_seamless",
    table="deterministic_forecasts",
    url=FORECAST_URL,
    domains={"dwd_icon": None, "dwd_icon_eu": EU_BOX, "dwd_icon_d2": D2_BOX},
    batch=50,
    forecast_days=6,
    require_members=False,
    tipo="icon",
)

ICON_ENSEMBLE = ModelVariant(
    tag="ICON-EPS",
    model="icon_seamless_eps",
    api_model="icon_seamless",
    table="icon_ensemble_forecasts",
    url=ENSEMBLE_URL,
    domains={"dwd_icon_eps": None, "dwd_icon_eu_eps": EU_BOX, "dwd_icon_d2_eps": D2_BOX},
    batch=10,  # ~36 KB per location with 40 members
    forecast_days=6,
    require_members=True,
    tipo="icon",
)

GFS = ModelVariant(
    tag="GFS",
    model="gfs_seamless",
    api_model="gfs_seamless",
    table="deterministic_forecasts",
    url=FORECAST_URL,
    domains={"ncep_gfs025": None, "ncep_gfs013": None, "ncep_hrrr_conus": "ncep_hrrr_conus"},
    batch=50,
    forecast_days=6,
    require_members=False,
    tipo="gfs",
)

UKMO = ModelVariant(
    tag="UKMO",
    model="ukmo_seamless",
    api_model="ukmo_seamless",
    table="deterministic_forecasts",
    url=FORECAST_URL,
    domains={"ukmo_global_deterministic_10km": None, "ukmo_uk_deterministic_2km": "ukmo_uk_deterministic_2km"},
    batch=50,
    forecast_days=6,
    require_members=False,
    tipo="ukmo",
)

# cmc_gem_gdps / cmc_gem_rdps are the pre-May-2026 grids: their meta.json no longer updates.
GEM = ModelVariant(
    tag="GEM",
    model="gem_seamless",
    api_model="gem_seamless",
    table="deterministic_forecasts",
    url=FORECAST_URL,
    domains={"cmc_gem_gdps_15km": None, "cmc_gem_rdps_10km": "gem_regional", "cmc_gem_hrdps": "gem_hrdps_continental"},
    batch=50,
    forecast_days=6,
    require_members=False,
    tipo="gem",
)

DETERMINISTIC = [ICON_DETERMINISTIC, GFS, UKMO, GEM]


class NoData(Exception):
    """Open-Meteo has no data for this location (outside a regional domain)."""


def _get_json(url: str, params: dict | None = None):
    """GET with retries (network errors, 429, 5xx). Blocking: call via to_thread."""
    last = None
    for attempt in range(HTTP_RETRIES):
        try:
            resp = requests.get(url, params=params, timeout=HTTP_TIMEOUT)
            if resp.status_code == 400 and "no data is available for this location" in resp.text.lower():
                raise NoData(resp.text)
            resp.raise_for_status()
            return resp.json()
        except NoData:
            raise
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


def _probe(api_model: str, lat: float, lon: float) -> bool:
    """True if the domain `api_model` alone has data at this point."""
    try:
        d = _get_json(FORECAST_URL, {
            "latitude": f"{lat:.4f}", "longitude": f"{lon:.4f}", "models": api_model,
            "hourly": "temperature_2m", "forecast_days": 1, "timezone": "GMT",
        })
    except NoData:
        return False
    return any(t is not None for t in d.get("hourly", {}).get("temperature_2m") or [])


def _fetch_forecasts(v: ModelVariant, cities: list[dict]) -> list[dict]:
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


class ModelService:
    def __init__(self, db: Database, variant: ModelVariant) -> None:
        self.db = db
        self.v = variant
        self._coverage: dict[tuple[str, str], bool] = {}  # (probe model, city) -> covered
        self._probed = False  # probed some city in this pass

    async def run(self) -> None:
        while True:
            try:
                await self._check_once()
            except Exception:
                # never let an error escape: it would take down the whole gather()
                logger.exception("[%s] pass failed, retrying in %d min", self.v.tag, CHECK_INTERVAL_SECONDS // 60)
            await asyncio.sleep(CHECK_INTERVAL_SECONDS)

    async def _covers(self, coverage, c: dict) -> bool:
        if coverage is None:
            return True
        if isinstance(coverage, tuple):
            return coverage[0] <= c["lat"] <= coverage[1] and coverage[2] <= c["lon"] <= coverage[3]
        key = (coverage, c["city"])
        if key not in self._coverage:  # once per city and process
            self._coverage[key] = await asyncio.to_thread(_probe, coverage, c["lat"], c["lon"])
            self._probed = True
        return self._coverage[key]

    def _log_coverage(self) -> None:
        """One line per model with how many cities each regional domain covers."""
        probes = [cov for cov in self.v.domains.values() if isinstance(cov, str)]
        parts = [f"{p} {sum(ok for (q, _), ok in self._coverage.items() if q == p)} cities" for p in probes]
        logger.info("[%s] regional: %s", self.v.tag, ", ".join(parts))

    async def _check_once(self) -> int:
        v = self.v
        cities = await self.db.get_cities()
        if not cities:
            logger.info("[%s] no cities yet, skipping", v.tag)
            return 0

        runs = await asyncio.to_thread(_fetch_runs, v.domains)
        stored = await self.db.get_latest_model_runs(v.table, v.model)

        todo = []
        self._probed = False
        for c in cities:
            city_runs = {d: r for d, r in runs.items() if await self._covers(v.domains[d], c)}
            avail = max(r["avail"] for r in city_runs.values())
            prev = stored.get(c["city"])
            if prev is None or datetime.fromisoformat(avail) > datetime.fromisoformat(prev):
                todo.append((c, city_runs, avail))
        if self._probed:
            self._log_coverage()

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
                d["runs"] = city_runs
                if await self.db.add_model_forecast(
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
                v.tipo, tabla=v.table, modelo=v.model, guardado=fetched_at,
                corridas=runs, ciudades=stored_cities,
            )
        logger.info("[%s] done — %d rows stored", v.tag, stored_n)
        return stored_n
