"""
Database access layer backed by Neon Postgres.
Same public interface as db.py, but uses asyncpg instead of aiosqlite.
Schema is defined in schema_postgres.sql and applied on connect().

Connection string is read from postgress.txt, or the DATABASE_URL env var
if set (takes priority).
"""

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import asyncpg

logger = logging.getLogger(__name__)

# Postgres channel where every new piece of data is announced (see docs/novedades.md).
CHANNEL = "novedades"
NOTIFY_MAX_BYTES = 7900  # Postgres limit is 8000 bytes per payload

SCHEMA_PATH = Path(__file__).parent / "schema_postgres.sql"
CREDS_FILE = Path(__file__).parent / "postgress.txt"


MODEL_TABLES = {"deterministic_forecasts", "icon_ensemble_forecasts"}


def _check_model_table(table: str) -> None:
    # table names can't be bound as query parameters, so only allow known ones
    if table not in MODEL_TABLES:
        raise ValueError(f"unknown model table: {table}")


def _load_dsn() -> str:
    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        return dsn
    for line in CREDS_FILE.read_text().splitlines():
        line = line.strip()
        if line.startswith("postgres"):
            return line
    raise RuntimeError(f"no postgres connection string found in {CREDS_FILE}")


class Database:
    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = dsn or _load_dsn()
        self._pool: asyncpg.Pool | None = None

    async def connect(self, apply_schema: bool = True) -> None:
        self._pool = await asyncpg.create_pool(self._dsn)
        if apply_schema:
            async with self._pool.acquire() as conn:
                await conn.execute(SCHEMA_PATH.read_text())

    async def close(self) -> None:
        if self._pool:
            await self._pool.close()

    # --- cities_seen ---

    async def add_city(self, city: str, lat: float, lon: float, timezone: str, icao: str, first_seen: str) -> bool:
        """Insert city if not already present. Returns True if it was new."""
        result = await self._pool.execute(
            """
            INSERT INTO cities_seen (city, lat, lon, timezone, icao, first_seen)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (city) DO NOTHING
            """,
            city, lat, lon, timezone, icao, first_seen,
        )
        return result == "INSERT 0 1"

    async def get_cities(self) -> list[dict]:
        """Return all known cities."""
        rows = await self._pool.fetch(
            "SELECT city, lat, lon, timezone, icao, first_seen FROM cities_seen"
        )
        return [dict(row) for row in rows]

    # --- openmeteo_forecasts ---

    async def add_forecast(
        self,
        city: str,
        model: str,
        fetched_at: str,
        last_run_availability_time: str,
        horizon: int,
        data: str,
    ) -> None:
        """Insert a forecast row. Always appends (no dedup)."""
        await self._pool.execute(
            """
            INSERT INTO openmeteo_forecasts
                (city, model, fetched_at, last_run_availability_time, horizon, data)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (city, model, last_run_availability_time) DO NOTHING
            """,
            city, model, fetched_at, last_run_availability_time, horizon, data,
        )

    # --- metar_observations ---

    async def add_observation(self, city: str, icao: str, reportTime: str, temp: float | None, data: str) -> bool:
        """Insert observation if not already present. Returns True if it was new."""
        result = await self._pool.execute(
            """
            INSERT INTO metar_observations (city, icao, report_time, temp, data)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (icao, report_time) DO NOTHING
            """,
            city, icao, reportTime, temp, data,
        )
        return result == "INSERT 0 1"

    async def existing_observations(self, keys: list[tuple[str, str]]) -> set[tuple[str, str]]:
        """Of the given (icao, report_time) pairs, return those already stored (one query)."""
        if not keys:
            return set()
        rows = await self._pool.fetch(
            """
            SELECT o.icao, o.report_time
            FROM metar_observations o
            JOIN unnest($1::text[], $2::text[]) AS k(icao, report_time)
              ON o.icao = k.icao AND o.report_time = k.report_time
            """,
            [k[0] for k in keys], [k[1] for k in keys],
        )
        return {(r["icao"], r["report_time"]) for r in rows}

    async def add_observations(self, rows: list[tuple[str, str, str, float | None, str]]) -> int:
        """Bulk insert (city, icao, report_time, temp, data) rows, skipping any (icao, report_time)
        already stored. Returns how many were new. No notify: meant for backfills."""
        if not rows:
            return 0
        result = await self._pool.execute(
            """
            INSERT INTO metar_observations (city, icao, report_time, temp, data)
            SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::float8[], $5::text[])
            ON CONFLICT (icao, report_time) DO NOTHING
            """,
            *[list(col) for col in zip(*rows)],
        )
        return int(result.split()[-1])

    async def observation_keys(self, icao: str) -> tuple[set[str], set[int]]:
        """report_times and obsTimes (epoch s) already stored for a station: a backfilled report
        is skipped if either matches, so the same report never ends up twice. Rows of the old
        gap-filling script don't count: they get replaced (delete_old_iem_gapfill)."""
        rows = await self._pool.fetch(
            """
            SELECT report_time, data::json->>'obsTime' AS obs FROM metar_observations
            WHERE icao = $1 AND data::json->>'source' IS DISTINCT FROM 'iem_backfill'
            """,
            icao,
        )
        return {r["report_time"] for r in rows}, {int(r["obs"]) for r in rows if r["obs"]}

    async def other_station_days(self, city: str, icao: str) -> set[str]:
        """UTC days (YYYY-MM-DD) on which the city has observations from a different station
        (e.g. denver: KBKF before it moved to KDEN). A backfill must not mix stations there."""
        rows = await self._pool.fetch(
            "SELECT DISTINCT substr(report_time, 1, 10) AS d FROM metar_observations WHERE city = $1 AND icao <> $2",
            city, icao,
        )
        return {r["d"] for r in rows}

    async def delete_old_iem_gapfill(self, icao: str) -> int:
        """Drop the rows of the old gap-filling script (data.source = 'iem_backfill'): no
        metarType, US temps in whole °F, unrounded times. backfill_metar.py stores them again
        in the live format."""
        result = await self._pool.execute(
            "DELETE FROM metar_observations WHERE icao = $1 AND data::json->>'source' = 'iem_backfill'",
            icao,
        )
        return int(result.split()[-1])

    async def get_latest_reportTime(self, icao: str) -> str | None:
        """Return the most recent reportTime stored for a station, or None."""
        return await self._pool.fetchval(
            "SELECT report_time FROM metar_observations WHERE icao = $1 ORDER BY report_time DESC LIMIT 1",
            icao,
        )

    # --- deterministic_forecasts / icon_ensemble_forecasts (services/models_neon.py) ---

    async def get_latest_model_runs(self, table: str, model: str) -> dict[str, str]:
        """Return {city: latest last_run_availability_time} stored for a model."""
        _check_model_table(table)
        rows = await self._pool.fetch(
            f"""
            SELECT city, max(last_run_availability_time) AS latest
            FROM {table}
            WHERE model = $1
            GROUP BY city
            """,
            model,
        )
        return {r["city"]: r["latest"] for r in rows}

    async def add_model_forecast(
        self,
        table: str,
        city: str,
        model: str,
        fetched_at: str,
        last_run_initialisation_time: str,
        last_run_availability_time: str,
        horizon: int,
        data: str,
    ) -> bool:
        """Insert a model forecast row. Returns True if it was new."""
        _check_model_table(table)
        result = await self._pool.execute(
            f"""
            INSERT INTO {table}
                (city, model, fetched_at, last_run_initialisation_time,
                 last_run_availability_time, horizon, data)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (city, model, last_run_availability_time) DO NOTHING
            """,
            city, model, fetched_at, last_run_initialisation_time,
            last_run_availability_time, horizon, data,
        )
        return result == "INSERT 0 1"

    async def get_latest_run_time(self, model: str) -> str | None:
        """Return the most recent last_run_availability_time stored for a model, or None."""
        return await self._pool.fetchval(
            """
            SELECT last_run_availability_time
            FROM openmeteo_forecasts
            WHERE model = $1
            ORDER BY last_run_availability_time DESC
            LIMIT 1
            """,
            model,
        )

    # --- ecmwf_ens_forecasts ---

    async def add_ecmwf_forecast(
        self,
        city: str,
        model: str,
        run_time: str,
        published_at: str | None,
        fetched_at: str,
        origin: str,
        horizon: int,
        data: str,
    ) -> bool:
        """Insert one city/run of the ECMWF ENS. Returns True if it was new."""
        result = await self._pool.execute(
            """
            INSERT INTO ecmwf_ens_forecasts
                (city, model, run_time, published_at, fetched_at, origin, horizon, data)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (city, model, run_time) DO NOTHING
            """,
            city, model, run_time, published_at, fetched_at, origin, horizon, data,
        )
        return result == "INSERT 0 1"

    async def get_ecmwf_horizons(self, model: str, since: str | None = None) -> dict[str, dict[str, int]]:
        """{run_time: {city: horizon}} for an ECMWF model, optionally from `since` on."""
        rows = await self._pool.fetch(
            """
            SELECT run_time, city, horizon
            FROM ecmwf_ens_forecasts
            WHERE model = $1 AND ($2::text IS NULL OR run_time >= $2)
            """,
            model, since,
        )
        out: dict[str, dict[str, int]] = {}
        for r in rows:
            out.setdefault(r["run_time"], {})[r["city"]] = r["horizon"]
        return out

    async def extend_ecmwf_forecast(self, city: str, model: str, run_time: str, new: dict, merge) -> bool:
        """Append to a stored row the steps of `new` it lacks: data = merge(old, new), horizon =
        its last step. fetched_at and published_at keep the first write. Returns True if the
        row grew."""
        async with self._pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                "SELECT data, horizon FROM ecmwf_ens_forecasts WHERE city = $1 AND model = $2 AND run_time = $3 FOR UPDATE",
                city, model, run_time,
            )
            if row is None or row["horizon"] >= max(new["steps"]):
                return False
            data = merge(json.loads(row["data"]), new)
            await conn.execute(
                "UPDATE ecmwf_ens_forecasts SET data = $4, horizon = $5 WHERE city = $1 AND model = $2 AND run_time = $3",
                city, model, run_time, json.dumps(data), max(data["steps"]),
            )
            return True

    # --- novedades (LISTEN/NOTIFY) ---

    async def notify(self, tipo: str, **fields) -> None:
        """Announce new data on CHANNEL. Never raises: storing matters more than the notice."""
        payload = json.dumps({"tipo": tipo, "enviado": datetime.now(timezone.utc).isoformat(), **fields},
                             default=str, ensure_ascii=False)
        if len(payload.encode()) > NOTIFY_MAX_BYTES:
            logger.warning("[novedades] %s notice too big (%d bytes), sent without details", tipo, len(payload))
            payload = json.dumps({"tipo": tipo, "enviado": datetime.now(timezone.utc).isoformat(), "recortado": True})
        try:
            await self._pool.execute("SELECT pg_notify($1, $2)", CHANNEL, payload)
        except Exception:
            logger.exception("[novedades] notify failed (%s)", tipo)
