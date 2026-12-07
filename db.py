"""
Database access layer.
Uses aiosqlite for async SQLite operations.
Schema is defined in schema.sql and applied on connect().
"""

import aiosqlite
from pathlib import Path

SCHEMA_PATH = Path(__file__).parent / "schema.sql"


class Database:
    def __init__(self, db_path: str = "/workspace/db/weathertrade.db") -> None:
        self._path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        schema = SCHEMA_PATH.read_text()
        await self._conn.executescript(schema)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()

    # --- cities_seen ---

    async def add_city(self, city: str, lat: float, lon: float, timezone: str, icao: str, first_seen: str) -> bool:
        """Insert city if not already present. Returns True if it was new."""
        async with self._conn.execute(
            "SELECT 1 FROM cities_seen WHERE city = ?", (city,)
        ) as cursor:
            if await cursor.fetchone():
                return False

        await self._conn.execute(
            "INSERT INTO cities_seen (city, lat, lon, timezone, icao, first_seen) VALUES (?, ?, ?, ?, ?, ?)",
            (city, lat, lon, timezone, icao, first_seen),
        )
        await self._conn.commit()
        return True

    async def get_cities(self) -> list[dict]:
        """Return all known cities."""
        async with self._conn.execute(
            "SELECT city, lat, lon, timezone, icao, first_seen FROM cities_seen"
        ) as cursor:
            rows = await cursor.fetchall()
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
        await self._conn.execute(
            """
            INSERT OR IGNORE INTO openmeteo_forecasts
                (city, model, fetched_at, last_run_availability_time, horizon, data)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (city, model, fetched_at, last_run_availability_time, horizon, data),
        )
        await self._conn.commit()

    # --- metar_observations ---

    async def add_observation(self, city: str, icao: str, reportTime: str, temp: float | None, data: str) -> bool:
        """Insert observation if not already present. Returns True if it was new."""
        cursor = await self._conn.execute(
            """
            INSERT OR IGNORE INTO metar_observations (city, icao, reportTime, temp, data)
            VALUES (?, ?, ?, ?, ?)
            """,
            (city, icao, reportTime, temp, data),
        )
        await self._conn.commit()
        return cursor.rowcount > 0

    async def get_latest_reportTime(self, icao: str) -> str | None:
        """Return the most recent reportTime stored for a station, or None."""
        async with self._conn.execute(
            "SELECT reportTime FROM metar_observations WHERE icao = ? ORDER BY reportTime DESC LIMIT 1",
            (icao,),
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None

    async def get_latest_run_time(self, model: str) -> str | None:
        """Return the most recent last_run_availability_time stored for a model, or None."""
        async with self._conn.execute(
            """
            SELECT last_run_availability_time
            FROM openmeteo_forecasts
            WHERE model = ?
            ORDER BY last_run_availability_time DESC
            LIMIT 1
            """,
            (model,),
        ) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None
