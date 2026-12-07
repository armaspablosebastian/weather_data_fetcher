"""Colector del ENSAMBLE de ICON (ICON-EPS, DWD) desde Open-Meteo -> Neon, tabla icon_ensemble_forecasts.

Igual que collect_icon.py pero con miembros: guarda temperature_2m del control y de cada miembro
(`temperature_2m_memberNN`, como las filas de ecmwf en openmeteo_forecasts), una fila por corrida nueva.
Se junta "por las dudas": Open-Meteo no guarda historia del ensamble, así que solo se puede
evaluar con lo que se junte de acá en adelante.

    city, model='icon_seamless_eps', fetched_at, last_run_initialisation_time,
    last_run_availability_time, horizon (días), data (JSON)

`data` es la respuesta de la Ensemble API para esa ubicación (horas en UTC/GMT), más
`last_run_availability_time` y `icon_runs` (init y disponibilidad de cada dominio).

El ensamble seamless combina tres dominios, y cada ciudad toma el más fino que la cubre:
    dwd_icon_eps     global, 40 miembros, cada 12 h (00/12), a 180 h
    dwd_icon_eu_eps  Europa, 40 miembros, cada 6 h, a 120 h
    dwd_icon_d2_eps  Alemania y alrededores, 20 miembros, cada 3 h, a 48 h
Ojo: los metadatos de corridas se leen de api.open-meteo.com; los de ensemble-api.open-meteo.com
están desactualizados (dicen 6/10/2026).
`last_run_availability_time` de cada ciudad = la más reciente entre los dominios que la cubren.
Así hay una fila nueva cada vez que cambia algo que afecta a esa ciudad, y la restricción
UNIQUE (city, model, last_run_availability_time) evita duplicados.

Uso:
    python collect_icon_ensemble.py                # loop: revisa cada CHECK_MINUTES
    python collect_icon_ensemble.py --once         # una pasada (para cron)
    python collect_icon_ensemble.py --once --dry-run   # no escribe, muestra qué insertaría
    python collect_icon_ensemble.py --init-schema      # crea las tablas (schema.sql) si no existen y sale

Config (variables de entorno o .env en el directorio actual / ENV_FILE):
    NEON_DATABASE_URL   obligatoria
    ICON_EPS_FORECAST_DAYS  días pedidos desde hoy 00 UTC (default 6)
    ICON_CHECK_MINUTES      cada cuánto revisar si hay corrida nueva (default 10)
"""
import argparse
import asyncio
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

MODEL = "icon_seamless_eps"      # nombre guardado en la tabla
API_MODEL = "icon_seamless"      # nombre en la Ensemble API
TABLE = "icon_ensemble_forecasts"
SCHEMA = Path(__file__).with_name("schema.sql")
FORECAST_URL = "https://ensemble-api.open-meteo.com/v1/ensemble"
META_URL = "https://api.open-meteo.com/data/{domain}/static/meta.json"
BATCH = 10          # ubicaciones por request (respuestas grandes: 40 miembros)
TIMEOUT = 60
RETRIES = 4

# Dominios y su cobertura aproximada (lat_min, lat_max, lon_min, lon_max); None = global.
DOMAINS = {
    "dwd_icon_eps": None,
    "dwd_icon_eu_eps": (29.5, 70.5, -23.5, 62.5),
    "dwd_icon_d2_eps": (43.18, 58.08, -3.94, 20.34),
}


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}Z] {msg}", flush=True)


def http_json(url: str, params: dict | None = None):
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    last = None
    for intento in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "icon-ensemble-collector/1.0"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:  # sigue redirects (meta.json da 307)
                return json.load(r)
        except Exception as e:  # red, 429, 5xx: reintentar con espera creciente
            last = e
            time.sleep(5 * (intento + 1))
    raise RuntimeError(f"falló {url[:120]}: {last}")


def iso_utc(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def fetch_runs() -> dict:
    """{dominio: {"init": iso, "avail": iso}} con la última corrida disponible de cada uno."""
    out = {}
    for d in DOMAINS:
        m = http_json(META_URL.format(domain=d))
        out[d] = {"init": iso_utc(m["last_run_initialisation_time"]),
                  "avail": iso_utc(m["last_run_availability_time"])}
    return out


def covers(box, lat: float, lon: float) -> bool:
    return box is None or (box[0] <= lat <= box[1] and box[2] <= lon <= box[3])


def city_runs(runs: dict, lat: float, lon: float) -> dict:
    return {d: r for d, r in runs.items() if covers(DOMAINS[d], lat, lon)}


def fetch_forecasts(cities: list[dict], days: int) -> list[dict]:
    """Una respuesta de Open-Meteo por ciudad, en el mismo orden."""
    out = []
    for i in range(0, len(cities), BATCH):
        chunk = cities[i:i + BATCH]
        res = http_json(FORECAST_URL, {
            "latitude": ",".join(f"{c['lat']:.4f}" for c in chunk),
            "longitude": ",".join(f"{c['lon']:.4f}" for c in chunk),
            "models": API_MODEL,
            "hourly": "temperature_2m",
            "forecast_days": days,
            "timezone": "GMT",
        })
        res = res if isinstance(res, list) else [res]
        if len(res) != len(chunk):
            raise RuntimeError(f"Open-Meteo devolvió {len(res)} ubicaciones para {len(chunk)} pedidas")
        out.extend(res)
    return out


async def last_stored(conn) -> dict:
    """Última corrida guardada por ciudad. Sin tabla todavía (p. ej. un dry-run antes de
    --init-schema) arranca vacío."""
    exists = await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", TABLE)
    if not exists:
        log(f"la tabla {TABLE} no existe (correr --init-schema); se toma como vacía")
        return {}
    rows = await conn.fetch(
        f"SELECT city, max(last_run_availability_time) AS a FROM {TABLE} WHERE model = $1 GROUP BY city",
        MODEL)
    return {r["city"]: r["a"] for r in rows}


async def run_once(conn, days: int, dry_run: bool, stored: dict) -> int:
    cities = [dict(r) for r in await conn.fetch("SELECT city, lat, lon FROM cities_seen ORDER BY city")]
    runs = fetch_runs()
    todo = []
    for c in cities:
        cr = city_runs(runs, c["lat"], c["lon"])
        avail = max(r["avail"] for r in cr.values())
        prev = stored.get(c["city"])
        if prev is None or datetime.fromisoformat(avail) > datetime.fromisoformat(prev):
            todo.append((c, cr, avail))
    if not todo:
        log(f"sin corridas nuevas ({len(cities)} ciudades)")
        return 0

    fetched_at = datetime.now(timezone.utc).isoformat()
    responses = fetch_forecasts([c for c, _, _ in todo], days)
    n = 0
    for (c, cr, avail), d in zip(todo, responses):
        h = d.get("hourly", {})
        temps = h.get("temperature_2m") or []
        n_mem = sum(1 for k in h if k.startswith("temperature_2m_member"))
        if not any(t is not None for t in temps) or n_mem == 0:
            log(f"  {c['city']}: respuesta sin datos, salteada")
            continue
        d["last_run_availability_time"] = avail
        d["icon_runs"] = cr
        dom = max(cr, key=lambda k: cr[k]["avail"])  # dominio de la corrida más reciente
        if dry_run:
            log(f"  [dry-run] {c['city']:22s} avail {avail} ({dom}, init {cr[dom]['init']}) "
                f"{len(temps)} h, control + {n_mem} miembros, {len(json.dumps(d)) / 1024:.0f} KB")
        else:
            await conn.execute(
                f"""
                INSERT INTO {TABLE} (city, model, fetched_at, last_run_initialisation_time,
                                     last_run_availability_time, horizon, data)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (city, model, last_run_availability_time) DO NOTHING
                """,
                c["city"], MODEL, fetched_at, cr[dom]["init"], avail, days, json.dumps(d))
        stored[c["city"]] = avail
        n += 1
    log(f"{'mostradas' if dry_run else 'insertadas'} {n} filas de {len(todo)} ciudades con corrida nueva")
    return n


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--once", action="store_true", help="una pasada y salir")
    ap.add_argument("--dry-run", action="store_true", help="no escribe en la base")
    ap.add_argument("--init-schema", action="store_true", help="crea la tabla si no existe y sale")
    args = ap.parse_args()

    load_dotenv(os.getenv("ENV_FILE") or None)
    dsn = os.getenv("NEON_DATABASE_URL")
    if not dsn:
        sys.exit("falta NEON_DATABASE_URL")
    days = int(os.getenv("ICON_EPS_FORECAST_DAYS", "6"))
    every = float(os.getenv("ICON_CHECK_MINUTES", "10")) * 60

    if args.init_schema:
        conn = await asyncpg.connect(dsn)
        try:
            await conn.execute(SCHEMA.read_text())
            log("tablas listas")
        finally:
            await conn.close()
        return

    settings = {"default_transaction_read_only": "on"} if args.dry_run else {}
    conn = await asyncpg.connect(dsn, server_settings=settings)
    try:
        stored = await last_stored(conn)
        while True:
            try:
                await run_once(conn, days, args.dry_run, stored)
            except Exception as e:  # que un error de red no mate el loop
                log(f"error: {e}")
                if args.once:
                    raise
            if args.once:
                break
            await asyncio.sleep(every)
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
