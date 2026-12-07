"""
One-time migration: copy all data from the local SQLite DB to Neon Postgres.

Applies schema_postgres.sql, then bulk-copies every row from cities_seen,
metar_observations and openmeteo_forecasts. Skips any table that already
has rows on the Postgres side, so it's safe to re-run.

Connection string is read from postgress.txt (or the DATABASE_URL env var,
which takes priority).
"""

import asyncio
import os
import sqlite3
from pathlib import Path

import asyncpg

SQLITE_PATH = os.environ.get("SQLITE_PATH", "/workspace/db/weathertrade.db")
CREDS_FILE = Path(__file__).parent / "postgress.txt"
SCHEMA_FILE = Path(__file__).parent / "schema_postgres.sql"

# table -> (sqlite source columns, postgres destination columns, same order)
TABLES = {
    "cities_seen": (
        ["city", "lat", "lon", "timezone", "icao", "first_seen"],
        ["city", "lat", "lon", "timezone", "icao", "first_seen"],
    ),
    "metar_observations": (
        ["city", "icao", "reportTime", "temp", "data"],
        ["city", "icao", "report_time", "temp", "data"],
    ),
    "openmeteo_forecasts": (
        ["city", "model", "fetched_at", "last_run_availability_time", "horizon", "data"],
        ["city", "model", "fetched_at", "last_run_availability_time", "horizon", "data"],
    ),
}


def load_dsn() -> str:
    dsn = os.environ.get("DATABASE_URL")
    if dsn:
        return dsn
    for line in CREDS_FILE.read_text().splitlines():
        line = line.strip()
        if line.startswith("postgres"):
            return line
    raise RuntimeError(f"no postgres connection string found in {CREDS_FILE}")


def read_sqlite_rows(table: str, columns: list[str]) -> list[tuple]:
    conn = sqlite3.connect(SQLITE_PATH)
    try:
        cols = ", ".join(columns)
        return conn.execute(f"SELECT {cols} FROM {table}").fetchall()
    finally:
        conn.close()


async def migrate() -> None:
    conn = await asyncpg.connect(load_dsn())
    try:
        print("applying schema_postgres.sql...")
        await conn.execute(SCHEMA_FILE.read_text())

        for table, (sqlite_columns, pg_columns) in TABLES.items():
            existing = await conn.fetchval(f"SELECT COUNT(*) FROM {table}")
            if existing:
                print(f"{table}: skipped, already has {existing} rows in Postgres")
                continue

            rows = read_sqlite_rows(table, sqlite_columns)
            if not rows:
                print(f"{table}: skipped, no rows in SQLite")
                continue

            await conn.copy_records_to_table(table, records=rows, columns=pg_columns)
            print(f"{table}: copied {len(rows)} rows")
    finally:
        await conn.close()

    print("done")


if __name__ == "__main__":
    asyncio.run(migrate())
