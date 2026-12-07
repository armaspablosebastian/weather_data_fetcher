# ICON determinístico: colector y backfill

Dos scripts que guardan en Neon el pronóstico horario de **ICON (DWD)** de Open-Meteo (`icon_seamless`, `temperature_2m`) para cada ciudad de `cities_seen`. Es autocontenido: se puede mover tal cual al ingestor.

| Script | Tabla | Para qué |
|---|---|---|
| `collect_icon.py` | `icon_forecasts` | **Corridas completas, de acá en adelante.** Para pronosticar en vivo. |
| `collect_icon_ensemble.py` | `icon_ensemble_forecasts` | **Ensamble (ICON-EPS), de acá en adelante**, "por las dudas": no hay historia, así que solo se puede evaluar con lo que se junte. |
| `backfill_icon.py` | `icon_previous_runs` | **Historia** (desde hace un año): qué decía ICON con 0–6 días de anticipación. Para entrenar la EMOS. |

```
icon_collector/
├── collect_icon.py    # colector de corridas
├── collect_icon_ensemble.py  # colector del ensamble
├── backfill_icon.py   # historia para entrenar
├── schema.sql         # tablas icon_forecasts, icon_ensemble_forecasts e icon_previous_runs
├── requirements.txt   # asyncpg, python-dotenv (HTTP con la librería estándar)
└── README.md
```

## Colector: tabla `icon_forecasts`

Con el mismo estilo que `openmeteo_forecasts` (timestamps en TEXT ISO8601 UTC y la respuesta JSON en TEXT):

| Columna | Qué es |
|---|---|
| `city` | Como en `cities_seen` |
| `model` | `icon_seamless` |
| `fetched_at` | Cuándo se bajó |
| `last_run_initialisation_time` | Inicio de la corrida del dominio más reciente que cubre la ciudad |
| `last_run_availability_time` | Cuándo estuvo disponible esa corrida. `UNIQUE (city, model, last_run_availability_time)` |
| `horizon` | `forecast_days` pedidos, desde hoy 00 UTC (default 6 → 144 h) |
| `data` | Respuesta de Open-Meteo para la ciudad (`hourly.time` en GMT, `hourly.temperature_2m` en °C) más `last_run_availability_time` e `icon_runs` |

`icon_runs` guarda el inicio y la disponibilidad de cada dominio que cubre la ciudad, porque **`icon_seamless` mezcla corridas**: usa el dominio más fino disponible y, cuando se termina, sigue con el más grueso.

| Dominio | Resolución | Corridas | Horizonte | Demora aprox. | Ciudades |
|---|---|---|---|---|---|
| `dwd_icon` | 13 km | cada 6 h | 00/12Z → 180 h; 06/18Z → 120 h | ~4 h | todas |
| `dwd_icon_eu` | 7 km | cada 3 h | 00/06/12/18Z → 120 h; resto → 30 h | ~3 h | Europa, Turquía, Israel, Rusia |
| `dwd_icon_d2` | 2 km | cada 3 h | 48 h | ~1 h | Londres, París, Milán, Múnich, Ámsterdam |

Hay fila nueva para una ciudad cuando cambia la corrida de alguno de los dominios que la cubren. Son unas 300–450 filas por día.

## Uso

Configuración por variables de entorno, o un `.env` en el directorio actual (o el que diga `ENV_FILE`):

| Variable | Default | |
|---|---|---|
| `NEON_DATABASE_URL` | — | obligatoria |
| `ICON_FORECAST_DAYS` | `6` | días pedidos desde hoy 00 UTC |
| `ICON_CHECK_MINUTES` | `10` | cada cuánto revisar si hay corrida nueva |

```bash
pip install -r requirements.txt
python collect_icon.py --init-schema       # crear las tres tablas (una vez)
python collect_icon.py --once --dry-run    # probar sin escribir (la conexión es de solo lectura)
python collect_icon.py                     # loop (tmux / systemd)
python collect_icon.py --once              # una pasada (cron, p. ej. cada 15 min)
```

Cómo funciona cada pasada:

1. Lee la última corrida de cada dominio desde los metadatos de Open-Meteo (`/data/<dominio>/static/meta.json`).
2. Para cada ciudad, toma la más reciente entre los dominios que la cubren. Si es más nueva que la última guardada, la baja.
3. Pide todas las ciudades pendientes en un solo request (Open-Meteo acepta listas de coordenadas) y las inserta. `ON CONFLICT DO NOTHING` evita duplicados.

Los errores de red se reintentan; en modo loop, un error no corta el proceso.

## Para leerlo

```python
d = json.loads(row["data"])
times = d["hourly"]["time"]            # "2026-12-07T00:00", ... en UTC
temps = d["hourly"]["temperature_2m"]  # °C
# Tmax del día local: filtrar las horas del día local de la ciudad y tomar el máximo
```

## Ensamble: tabla `icon_ensemble_forecasts`

Igual que `icon_forecasts` (mismas columnas, misma lógica), pero `model = 'icon_seamless_eps'` y `data` trae el control (`temperature_2m`) y los miembros (`temperature_2m_member01..39`), como las filas de ECMWF en `openmeteo_forecasts`. Va en tabla propia para no mezclar modelos en la tabla que lee Zenith.

| Dominio | Miembros | Corridas | Horizonte | Demora aprox. |
|---|---|---|---|---|
| `dwd_icon_eps` (global) | 40 | cada 12 h (00/12Z) | 180 h | ~4 h |
| `dwd_icon_eu_eps` | 40 | cada 6 h | 120 h | ~3.5 h |
| `dwd_icon_d2_eps` | 20 | cada 3 h | 48 h | ~2 h |

```bash
python collect_icon_ensemble.py --once --dry-run
python collect_icon_ensemble.py            # loop; config: ICON_EPS_FORECAST_DAYS (6), ICON_CHECK_MINUTES (10)
```

**Volumen:** ~36 KB por fila y ~150 filas por día (41 ciudades × 2 corridas, 7 × 4, 5 × 8): unos **5 MB por día sin comprimir** (Postgres comprime el TEXT, en disco es bastante menos). Si pesa, bajar `ICON_EPS_FORECAST_DAYS` a 5.

Ojo: los metadatos de corridas del ensamble se leen de `api.open-meteo.com/data/dwd_icon_*_eps/...`; los de `ensemble-api.open-meteo.com` están desactualizados (dicen 6/10/2026).

## Backfill: tabla `icon_previous_runs`

El colector junta datos **de acá en adelante**. Para entrenar hace falta historia, y Open-Meteo no guarda las corridas completas pasadas. Lo que tiene es la [Previous Runs API](https://open-meteo.com/en/docs/previous-runs-api): para cada hora del pasado, qué pronosticaba ICON con 1, 2, …, 6 días de anticipación. Por ejemplo, Londres el 3/12 a las 14 UTC:

| `previous_day0` | `previous_day1` | `previous_day2` | `previous_day3` | `previous_day4` | `previous_day5` | `previous_day6` |
|---|---|---|---|---|---|---|
| 10.5 | 9.4 | 9.5 | 9.8 | 7.6 | 7.2 | 7.7 |

`previous_day0` es la estimación más reciente que tuvo ICON para esa hora. Es lo que se usó en el análisis de gambler.

**Una fila por ciudad y día UTC:**

| Columna | Qué es |
|---|---|
| `city`, `model` | Como arriba |
| `date` | Día UTC (`YYYY-MM-DD`). `UNIQUE (city, model, date)` |
| `fetched_at` | Cuándo se bajó |
| `data` | `{"time": [24 horas], "previous_day0": [24], …, "previous_day6": [24]}`, en °C |

Solo guarda días UTC completos (hasta ayer), porque después sus valores no cambian. Para la máxima del día local de una ciudad, juntar las filas de los días UTC que lo cubren.

```bash
python backfill_icon.py --dry-run --cities london   # probar
python backfill_icon.py                             # desde 2025-12-01 (o --start) hasta ayer
```

Es **incremental**: por ciudad, arranca el día siguiente al último guardado. Correrlo una vez por día (cron) la mantiene al día. El backfill inicial son ~53 ciudades × ~370 días ≈ 19.600 filas, unos 8 minutos.

### Límites de la historia
- No son corridas: no hay hora de inicio ni de disponibilidad, y de las 4 corridas diarias se ve una por día de anticipación.
- `previous_day7` en adelante viene vacío para ICON.
