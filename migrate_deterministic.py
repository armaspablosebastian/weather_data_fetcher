"""
One-time migration: ICON's own tables -> the generic deterministic tables.

    icon_forecasts      -> deterministic_forecasts       (data: key icon_runs renamed to runs)
    icon_previous_runs  -> deterministic_previous_runs
    icon_ensemble_forecasts stays; only its data key icon_runs is renamed to runs.

Everything runs in one transaction: copy, check that every old row is in the new table,
drop the old tables. If anything fails nothing changes. Safe to re-run (old tables gone ->
nothing to do).

Stop main_neon.py before running it (the old code writes to icon_forecasts), then start the
new code.

Usage:
    uv run python migrate_deterministic.py --dry-run   # does everything and rolls back
    uv run python migrate_deterministic.py
"""

import argparse
import asyncio

import asyncpg

from db_neon import SCHEMA_PATH, _load_dsn

RENAME = """CASE WHEN data::jsonb ? 'icon_runs'
    THEN ((data::jsonb - 'icon_runs') || jsonb_build_object('runs', data::jsonb -> 'icon_runs'))::text
    ELSE data END"""

COPIES = [
    ("icon_forecasts", "deterministic_forecasts",
     ["city", "model", "fetched_at", "last_run_initialisation_time", "last_run_availability_time", "horizon"],
     ["city", "model", "last_run_availability_time"], RENAME),
    ("icon_previous_runs", "deterministic_previous_runs",
     ["city", "model", "date", "fetched_at"],
     ["city", "model", "date"], "data"),
]


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--dry-run", action="store_true", help="do everything, then roll back")
    args = ap.parse_args()

    conn = await asyncpg.connect(_load_dsn())
    try:
        tr = conn.transaction()
        await tr.start()
        try:
            await conn.execute(SCHEMA_PATH.read_text())  # creates the new tables
            for old, new, cols, key, data_expr in COPIES:
                if not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", old):
                    print(f"{old}: does not exist, nothing to do")
                    continue
                n_old = await conn.fetchval(f"SELECT count(*) FROM {old}")
                c = ", ".join(cols)
                status = await conn.execute(
                    f"INSERT INTO {new} ({c}, data) SELECT {c}, {data_expr} FROM {old} ORDER BY id "
                    f"ON CONFLICT ({', '.join(key)}) DO NOTHING")
                on = " AND ".join(f"n.{k} = o.{k}" for k in key)
                missing = await conn.fetchval(
                    f"SELECT count(*) FROM {old} o WHERE NOT EXISTS (SELECT 1 FROM {new} n WHERE {on})")
                if missing:
                    raise RuntimeError(f"{missing} rows of {old} are not in {new}")
                await conn.execute(f"DROP TABLE {old}")
                print(f"{old} -> {new}: {n_old} rows, {status.split()[-1]} inserted "
                      f"(the rest were already there), {old} dropped")
            status = await conn.execute(
                f"UPDATE icon_ensemble_forecasts SET data = {RENAME} WHERE data::jsonb ? 'icon_runs'")
            print(f"icon_ensemble_forecasts: icon_runs -> runs in {status.split()[-1]} rows")
        except BaseException:
            await tr.rollback()
            raise
        if args.dry_run:
            await tr.rollback()
            print("dry-run: rolled back, nothing changed")
        else:
            await tr.commit()
            print("done")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
