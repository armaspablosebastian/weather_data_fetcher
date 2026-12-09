# Modelos deterministas de Open-Meteo: ICON, GFS, UKMO, GEM

`main_neon.py` guarda en Neon el pronóstico horario (`temperature_2m`) de cuatro modelos deterministas de Open-Meteo, más el ensamble de ICON, para cada ciudad de `cities_seen`. Lo hace `services/models_neon.py`: todas las variantes comparten el código.

| Variante | Modelo guardado | Tabla | `tipo` del aviso |
|---|---|---|---|
| `ICON_DETERMINISTIC` | `icon_seamless` (DWD) | `deterministic_forecasts` | `icon` |
| `GFS` | `gfs_seamless` (NOAA) | `deterministic_forecasts` | `gfs` |
| `UKMO` | `ukmo_seamless` (Met Office) | `deterministic_forecasts` | `ukmo` |
| `GEM` | `gem_seamless` (Canadá) | `deterministic_forecasts` | `gem` |
| `ICON_ENSEMBLE` | `icon_seamless_eps` | `icon_ensemble_forecasts` | `icon` |

Los deterministas comparten tabla (se distinguen por `model`). El ensamble de ICON va aparte porque cada fila trae 40 miembros; se junta "por las dudas", porque Open-Meteo no guarda su historia.

Por qué estos cuatro: en el experimento de EMOS multi-fuente (dic-2026), sumar ICON, GFS, GEM y UKMO al ensamble de ECMWF bajó el CRPS ~11%. JMA y CMA no aportaban.

Las tablas se crean solas al arrancar (`schema_postgres.sql`).

## Columnas

Mismo estilo que `openmeteo_forecasts` (timestamps en TEXT ISO8601 UTC y la respuesta JSON en TEXT):

| Columna | Qué es |
|---|---|
| `city` | Como en `cities_seen` |
| `model` | `icon_seamless`, `gfs_seamless`, `ukmo_seamless`, `gem_seamless` (o `icon_seamless_eps` en el ensamble) |
| `fetched_at` | Cuándo se bajó |
| `last_run_initialisation_time` | Inicio de la corrida del dominio más reciente que cubre la ciudad |
| `last_run_availability_time` | Cuándo estuvo disponible esa corrida en Open-Meteo. `UNIQUE (city, model, last_run_availability_time)` |
| `horizon` | `forecast_days` pedidos, desde hoy 00 UTC (6 → 144 h) |
| `data` | Respuesta de Open-Meteo para la ciudad (`hourly.time` en GMT, `hourly.temperature_2m` en °C; en el ensamble también `temperature_2m_member01..39`) más `last_run_availability_time` y `runs` |

## Dominios

`runs` guarda el inicio y la disponibilidad de cada dominio que cubre la ciudad, porque **los modelos "seamless" mezclan corridas**: usan el dominio más fino disponible y, cuando se termina su horizonte, siguen con el más grueso.

| Modelo | Dominio (`meta.json`) | Resolución | Corridas | Ciudades |
|---|---|---|---|---|
| ICON | `dwd_icon` | 13 km | cada 6 h, ~4 h de demora | todas |
| | `dwd_icon_eu` | 7 km | cada 3 h, ~3 h | Europa, Turquía, Israel, Rusia (caja fija) |
| | `dwd_icon_d2` | 2 km | cada 3 h, ~1 h | Europa central (caja fija) |
| GFS | `ncep_gfs025`, `ncep_gfs013` | 25 / 13 km | cada 6 h, ~5–6 h | todas |
| | `ncep_hrrr_conus` | 3 km | cada hora, ~2 h | EE.UU. y Toronto |
| UKMO | `ukmo_global_deterministic_10km` | 10 km | cada 6 h, ~8 h | todas |
| | `ukmo_uk_deterministic_2km` | 2 km | cada hora, ~4 h | Londres, París, Ámsterdam, Milán |
| GEM | `cmc_gem_gdps_15km` | 15 km | cada 12 h, ~6 h | todas |
| | `cmc_gem_rdps_10km` | 10 km | cada 6 h, ~4 h | Norteamérica y parte de Europa |
| | `cmc_gem_hrdps` | 2.5 km | cada 6 h, ~4.5 h | NYC, Chicago, Seattle, Toronto |

| Dominio del ensamble ICON | Miembros | Corridas | Horizonte | Demora aprox. |
|---|---|---|---|---|
| `dwd_icon_eps` (global) | 40 | cada 12 h (00/12Z) | 180 h | ~4 h |
| `dwd_icon_eu_eps` | 40 | cada 6 h | 120 h | ~3.5 h |
| `dwd_icon_d2_eps` | 20 | cada 3 h | 48 h | ~2 h |

**Qué dominios cubren cada ciudad:** para ICON, una caja fija. Para los demás, el servicio le pregunta a Open-Meteo por ese dominio solo en la ciudad (`ncep_hrrr_conus`, `ukmo_uk_deterministic_2km`, `gem_regional`, `gem_hrdps_continental`): si responde "No data is available for this location" o todo nulo, no la cubre. Lo hace una vez por ciudad cada vez que arranca el proceso (~200 consultas chicas) y lo loguea.

Ojo:
- Los metadatos de corridas se leen siempre de `api.open-meteo.com/data/<dominio>/static/meta.json`; los de `ensemble-api.open-meteo.com` están desactualizados.
- GEM cambió de grillas en mayo de 2026: `cmc_gem_gdps` y `cmc_gem_rdps` (las viejas) ya no se actualizan. Se usan `cmc_gem_gdps_15km` y `cmc_gem_rdps_10km`.
- Con HRRR y UKMO 2 km, las ciudades que cubren reciben una fila nueva por hora.

## Cómo funciona

Cada 10 minutos (`CHECK_INTERVAL_SECONDS`), por variante:

1. Lee la última corrida de cada dominio desde los metadatos de Open-Meteo.
2. Para cada ciudad, toma la más reciente entre los dominios que la cubren. Si es más nueva que la última guardada, la baja.
3. Pide las ciudades pendientes en lotes (50 por request los deterministas, 10 el ensamble) y las inserta lote por lote. `ON CONFLICT DO NOTHING` evita duplicados.
4. Si guardó algo, avisa por el canal `novedades` (ver [novedades.md](novedades.md)).

Los errores de red se reintentan; un error en una pasada se loguea y no corta el proceso.

**Volumen:** determinístico ~4 KB por fila. ICON 300–450 filas por día; GFS ~500 (4 corridas globales × 53 + HRRR cada hora × 12); UKMO ~300; GEM ~250. Ensamble ~36 KB por fila, ~150 filas por día. En total unos 12 MB por día sin comprimir (Postgres comprime el TEXT).

**Consultas a Open-Meteo:** cada lote de N ciudades cuenta como N consultas. Entre los cuatro deterministas son ~1.500–2.000 por día, dentro del límite gratis (10.000 por día).

## Para leerlo

```python
d = json.loads(row["data"])
times = d["hourly"]["time"]            # "2026-12-07T00:00", ... en UTC
temps = d["hourly"]["temperature_2m"]  # °C
# Tmax del día local: filtrar las horas del día local de la ciudad y tomar el máximo
```

Para entrenar sin ver el futuro, usar `last_run_availability_time`. Si el servicio estuvo caído, `fetched_at` puede ser bastante posterior: lo que realmente se sabía en un momento dado es `max(last_run_availability_time, fetched_at)`.

## Historia: `backfill_deterministic.py` → `deterministic_previous_runs`

El servicio junta datos **de acá en adelante**. Para entrenar la EMOS hace falta historia, y Open-Meteo no guarda las corridas completas pasadas. Lo que tiene es la [Previous Runs API](https://open-meteo.com/en/docs/previous-runs-api): para cada hora del pasado, qué pronosticaba el modelo con 0, 1, …, N días de anticipación. Por ejemplo, ICON para Londres el 1/12/2025 a las 14 UTC:

| `previous_day0` | `previous_day1` | `previous_day2` | `previous_day3` | `previous_day4` | `previous_day5` | `previous_day6` |
|---|---|---|---|---|---|---|
| 11.9 | 12.3 | 12.0 | 11.6 | 9.8 | 9.0 | 8.9 |

`previous_day0` es la estimación más reciente que tuvo el modelo para esa hora. N es 6 para ICON (`previous_day7` viene vacío) y 7 para GFS, UKMO y GEM.

**Una fila por ciudad, modelo y día UTC:**

| Columna | Qué es |
|---|---|
| `city`, `model` | Como arriba |
| `date` | Día UTC (`YYYY-MM-DD`). `UNIQUE (city, model, date)` |
| `fetched_at` | Cuándo se bajó |
| `data` | `{"time": [24 horas], "previous_day0": [24], …, "previous_dayN": [24]}`, en °C |

Solo guarda días UTC completos (hasta ayer), porque después sus valores no cambian. Para la máxima del día local de una ciudad, juntar las filas de los días UTC que lo cubren.

```bash
uv run python backfill_deterministic.py --dry-run --cities london   # probar (conexión de solo lectura)
uv run python backfill_deterministic.py --start 2024-11-01          # la primera vez: todo desde nov-2024
uv run python backfill_deterministic.py                             # completar huecos si se cortó
uv run python backfill_deterministic.py --models gfs_seamless       # uno solo
```

Usa la misma conexión que la app (`DATABASE_URL` o `postgress.txt`) y crea la tabla si no existe. **Rellena huecos:** por modelo y ciudad, pide los días que faltan desde el primero guardado (o `--start`) hasta ayer. Si se corta, se vuelve a correr y sigue. Alcanza con correrlo una vez: de ahí en adelante los datos los junta el servicio en vivo (`deterministic_forecasts`). Pausa 1 s entre consultas y, si Open-Meteo responde 429, espera a que se renueve el límite (por minuto, hora o día).

**Backfill inicial desde nov-2024:** ~53 ciudades × 4 modelos × ~770 días ≈ 160.000 filas, unos 45 minutos (~12 s por ciudad y modelo). Unos 300 MB en Neon.

### Límites de la historia
- No son corridas: no hay hora de inicio ni de disponibilidad, y de las corridas diarias se ve una por día de anticipación. Para entrenar sin ver el futuro, suponer que `previous_dayN` de la hora t salió de una corrida iniciada en t − 24·N h y sumarle la demora del modelo (tabla de dominios).
- Algunos días no tienen historia (`previous_day1` todo nulo): no se guardan y se vuelven a pedir en la próxima corrida.

## Migración desde las tablas de ICON (una sola vez)

Hasta dic-2026, ICON tenía tablas propias (`icon_forecasts`, `icon_previous_runs`). `migrate_deterministic.py` las pasa a las genéricas en una transacción: copia, verifica que no falte ninguna fila y borra las viejas. En los datos renombra la clave `icon_runs` a `runs`, también en `icon_ensemble_forecasts`. Si algo falla no cambia nada, y se puede volver a correr.

```bash
# con main_neon.py parado
git pull
uv run python migrate_deterministic.py --dry-run   # hace todo y vuelve atrás
uv run python migrate_deterministic.py
# arrancar main_neon.py de nuevo, y después el backfill
```
