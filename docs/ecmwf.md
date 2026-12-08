# ECMWF ENS directo de ECMWF open data

`main_neon.py` baja el ensemble **IFS ENS 0.25°** de ECMWF directo de su open data apenas se publica, sin esperar a Open-Meteo, y lo guarda en Neon en la tabla `ecmwf_ens_forecasts`. `backfill_ecmwf.py` llena la misma tabla con la historia.

| Pieza | Qué hace |
|---|---|
| `services/ecmwf_opendata.py` | Descarga una corrida por rangos de bytes y la interpola a las estaciones (lo comparten el colector y el backfill) |
| `services/ecmwf_neon.py` | Colector en vivo (`EcmwfService`, corre dentro de `main_neon.py`) |
| `backfill_ecmwf.py` | Historia desde el espejo de Google |

## Por qué directo

Medido el 7 y 8/12/2026:

| Corrida | data.ecmwf.int | Open-Meteo `ecmwf_ifs025_ensemble` |
|---|---|---|
| 00z | 07:40:04–07:40:11 | después de 08:20 |
| 18z | 01:04 | 02:56 |

En el análisis de wallets de Polymarket, el día anterior al evento solo se gana neto (con la comisión) en los primeros ~15 min después de que ECMWF publica.

## Cuándo y de dónde

- **data.ecmwf.int** libera la corrida **entera a la hora del calendario**: 00z 07:40, 06z 13:04, 12z 19:40, 18z 01:04 UTC. Todos los pasos aparecen en segundos. Es la fuente que publica primero.
- **Google** (`storage.googleapis.com/ecmwf-open-data`) es un espejo: copia archivo por archivo. El paso 0 llega a los segundos y el paso 24 h ~2 min después; los últimos, ~6 min después. Baja más rápido y guarda toda la historia.
- **AWS S3** es igual a Google, pero bajo carga responde `503 SlowDown`, así que no se usa.

El colector se despierta 3 min antes de la hora y hace HEAD cada 5 s al `.index` del último paso que necesita (72 h), en ECMWF y en Google. Apenas aparece, baja cada paso de Google si ya lo copió y de ECMWF si no.

**Tiempos medidos:** la corrida completa (24 pasos × 51 miembros, ~380 MB) bajó en 38 s desde Google y en 45 s solo desde ECMWF. Así, la corrida queda en la tabla ~1 min después de publicada. En el servidor puede variar: el log dice cuánto tardó.

## Qué se baja

- **Parámetro:** `mx2t3`, la temperatura máxima a 2 m de las **3 horas anteriores** a cada paso (es el máximo del modelo, no una interpolación horaria). Ocho pasos cubren un día entero.
- **Pasos:** 3, 6, …, 72 h desde el inicio de la corrida.
- **Miembros:** 50 perturbados (`number` 1–50) más el control como `number` 0. Desde el ciclo 50r1 (mayo 2026), el control es el HRES y se toma del archivo `oper`; antes venía en el `enfo` como `cf`.
- **Interpolación:** bilineal a las coordenadas de `cities_seen`, desde la grilla de 0,25°.

Cada campo es global (~310 KB por miembro) y no se puede recortar por región, así que se baja todo el campo y se tira lo que no se usa.

## Tabla `ecmwf_ens_forecasts`

| Columna | Qué es |
|---|---|
| `city` | Como en `cities_seen` |
| `model` | `ifs025_ens` |
| `run_time` | Inicio de la corrida (UTC). `UNIQUE (city, model, run_time)` |
| `published_at` | Cuándo vimos la corrida en la fuente por primera vez. Es NULL en el backfill y al ponerse al día al arrancar |
| `fetched_at` | Cuándo se escribió la fila |
| `origin` | `live`, `catchup` (al arrancar, si faltaba la última corrida) o `backfill` |
| `horizon` | Último paso guardado (72) |
| `data` | JSON: `steps`, `valid_time` (fin de cada ventana de 3 h), `members`, `mx2t3` como matriz `[paso][miembro]` en °C, más `lat`, `lon`, `run` y, en vivo, `timing` (segundos y bytes por fuente) |

Máxima del día local de una ciudad: tomar los pasos cuya ventana `(valid_time − 3 h, valid_time]` cae en ese día, y el máximo de `mx2t3` por miembro. Si el día local no arranca en una hora múltiplo de 3 UTC, una ventana queda partida entre dos días.

## Backfill

```bash
uv run python backfill_ecmwf.py                    # 2024-11-15 .. ayer, corridas 00z y 12z
uv run python backfill_ecmwf.py --dry-run --start 2026-12-01 --end 2026-12-01 --cities london
uv run python backfill_ecmwf.py --start 2026-06-01 --runs 0,6,12,18 --max-step 48
```

- **Historia en Google:** sin huecos. Desde marzo 2024 hay solo `2t`; con `mx2t3` y `mn2t3` desde el **15/11/2024** (de ahí el default). Lo anterior es 0,4° desde julio 2023.
- **Incremental:** saltea las corridas que ya tienen todas las ciudades. Si agregás una ciudad, la próxima pasada baja de nuevo las corridas para completarla. Va de la más nueva a la más vieja, y se puede cortar y relanzar.
- **Volumen:** ~260–780 MB de descarga por corrida (los archivos viejos están menos comprimidos), entre 25 y 75 s cada una. Para 00z+12z desde el 15/11/2024 son ~1.500 corridas: **~1 día de descarga y ~0,5–1 TB de tráfico**, para guardar en Neon ~10 KB por fila: ~750 MB sin comprimir (Postgres comprime el TEXT, ~2–3 veces). En vivo son ~2 MB por día. `--max-step 48` baja todo a dos tercios.

## Dependencias

`eccodes` (el paquete de pip trae la librería binaria, no hace falta instalar nada del sistema) y `numpy`. Ya están en `requirements.txt`.
