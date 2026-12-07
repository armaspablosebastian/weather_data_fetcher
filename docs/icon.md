# ICON (DWD): pronósticos determinístico y ensamble

`main_neon.py` guarda en Neon el pronóstico horario de **ICON (DWD)** de Open-Meteo (`temperature_2m`) para cada ciudad de `cities_seen`. Lo hace `services/icon_neon.py`, con dos variantes que comparten el código:

| Variante | Modelo guardado | Tabla | API |
|---|---|---|---|
| `ICON_DETERMINISTIC` | `icon_seamless` | `icon_forecasts` | `api.open-meteo.com/v1/forecast` |
| `ICON_ENSEMBLE` | `icon_seamless_eps` | `icon_ensemble_forecasts` | `ensemble-api.open-meteo.com/v1/ensemble` |

El ensamble va en tabla propia para no mezclar modelos en la tabla que lee Zenith. Se junta "por las dudas": Open-Meteo no guarda historia del ensamble, así que solo se puede evaluar con lo que se junte de acá en adelante.

Las tablas se crean solas al arrancar (`schema_postgres.sql`).

## Columnas

Mismo estilo que `openmeteo_forecasts` (timestamps en TEXT ISO8601 UTC y la respuesta JSON en TEXT):

| Columna | Qué es |
|---|---|
| `city` | Como en `cities_seen` |
| `model` | `icon_seamless` o `icon_seamless_eps` |
| `fetched_at` | Cuándo se bajó |
| `last_run_initialisation_time` | Inicio de la corrida del dominio más reciente que cubre la ciudad |
| `last_run_availability_time` | Cuándo estuvo disponible esa corrida. `UNIQUE (city, model, last_run_availability_time)` |
| `horizon` | `forecast_days` pedidos, desde hoy 00 UTC (6 → 144 h) |
| `data` | Respuesta de Open-Meteo para la ciudad (`hourly.time` en GMT, `hourly.temperature_2m` en °C; en el ensamble también `temperature_2m_member01..39`) más `last_run_availability_time` e `icon_runs` |

## Dominios

`icon_runs` guarda el inicio y la disponibilidad de cada dominio que cubre la ciudad, porque **`icon_seamless` mezcla corridas**: usa el dominio más fino disponible y, cuando se termina, sigue con el más grueso.

| Dominio | Resolución | Corridas | Horizonte | Demora aprox. | Ciudades |
|---|---|---|---|---|---|
| `dwd_icon` | 13 km | cada 6 h | 00/12Z → 180 h; 06/18Z → 120 h | ~4 h | todas |
| `dwd_icon_eu` | 7 km | cada 3 h | 00/06/12/18Z → 120 h; resto → 30 h | ~3 h | Europa, Turquía, Israel, Rusia |
| `dwd_icon_d2` | 2 km | cada 3 h | 48 h | ~1 h | Londres, París, Milán, Múnich, Ámsterdam |

| Dominio del ensamble | Miembros | Corridas | Horizonte | Demora aprox. |
|---|---|---|---|---|
| `dwd_icon_eps` (global) | 40 | cada 12 h (00/12Z) | 180 h | ~4 h |
| `dwd_icon_eu_eps` | 40 | cada 6 h | 120 h | ~3.5 h |
| `dwd_icon_d2_eps` | 20 | cada 3 h | 48 h | ~2 h |

Ojo: los metadatos de corridas se leen siempre de `api.open-meteo.com/data/<dominio>/static/meta.json`; los de `ensemble-api.open-meteo.com` están desactualizados.

## Cómo funciona

Cada 10 minutos (`CHECK_INTERVAL_SECONDS`), por variante:

1. Lee la última corrida de cada dominio desde los metadatos de Open-Meteo.
2. Para cada ciudad, toma la más reciente entre los dominios que la cubren. Si es más nueva que la última guardada, la baja.
3. Pide las ciudades pendientes en lotes (50 por request el determinístico, 10 el ensamble) y las inserta lote por lote. `ON CONFLICT DO NOTHING` evita duplicados.

Los errores de red se reintentan; un error en una pasada se loguea y no corta el proceso.

**Volumen:** determinístico ~4 KB por fila, 300–450 filas por día. Ensamble ~36 KB por fila, ~150 filas por día: unos 5 MB por día sin comprimir (Postgres comprime el TEXT). Si pesa, bajar `forecast_days` de `ICON_ENSEMBLE` a 5.

## Para leerlo

```python
d = json.loads(row["data"])
times = d["hourly"]["time"]            # "2026-12-07T00:00", ... en UTC
temps = d["hourly"]["temperature_2m"]  # °C
# Tmax del día local: filtrar las horas del día local de la ciudad y tomar el máximo
```

## Historia (pendiente)

El servicio junta datos **de acá en adelante**. Para entrenar la EMOS hace falta historia, que se puede sacar de la [Previous Runs API](https://open-meteo.com/en/docs/previous-runs-api): para cada hora del pasado, qué pronosticaba ICON con 0–6 días de anticipación (`previous_day0..6`). La idea era una tabla `icon_previous_runs` (una fila por ciudad y día UTC, `UNIQUE (city, model, date)`) llenada por un `backfill_icon.py`, que no está en el repo.

Límites de esa historia: no son corridas (no hay hora de inicio ni de disponibilidad), de las 4 corridas diarias se ve una por día de anticipación, y `previous_day7` en adelante viene vacío para ICON.
