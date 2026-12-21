# Canal de novedades (LISTEN/NOTIFY)

Cada vez que el fetcher guarda datos nuevos, manda un aviso al canal **`novedades`** de Postgres (Neon). Quien quiera reaccionar al instante (gambler, Zenith) se suscribe con `LISTEN` y recibe el aviso en milisegundos, sin consultar cada tanto. Los datos siguen en las tablas: el aviso solo dice qué hay de nuevo.

## Avisos

Todos son JSON con `tipo` y `enviado` (hora UTC del aviso). Se mandan **después** de guardar, así que los datos ya están en la tabla.

| `tipo` | Cuándo | Campos |
|---|---|---|
| `ecmwf` | Al terminar de guardar una corrida del ENS (todas las ciudades) | `tabla`, `modelo`, `run`, `publicado` (cuándo apareció en ECMWF; null en el catch-up, que solo avisa si es la corrida más nueva), `guardado`, `origen` (`live` / `catchup`), `filas`, `segundos` |
| `icon`, `gfs`, `ukmo`, `gem` | En cada pasada de ese modelo que guardó algo (ICON determinístico y ensamble, por separado). Ver [deterministas.md](deterministas.md) | `tabla`, `modelo`, `guardado`, `corridas` (inicio y disponibilidad por dominio), `ciudades` |
| `openmeteo` | Al guardar una corrida de ECMWF vía Open-Meteo | `tabla`, `modelo`, `run`, `guardado`, `filas` |
| `metar` | Por cada observación nueva | `tabla`, `city`, `icao`, `report_time`, `temp`, `metar_type` (`METAR` / `SPECI`), `receipt_time`, `raw` |

El backfill no avisa. Postgres limita cada aviso a 8 KB; si uno se pasa, sale solo con `tipo`, `enviado` y `recortado: true`.

## Escuchar

```bash
uv run python escuchar_novedades.py               # imprime todo
uv run python escuchar_novedades.py ecmwf metar   # solo esos tipos
```

Para un consumidor propio, con `asyncpg`:

```python
conn = await asyncpg.connect(DSN_DIRECTA)
await conn.add_listener("novedades", lambda conn, pid, canal, payload: manejar(json.loads(payload)))
```

## Cuidados

- **Conexión directa:** `LISTEN` no funciona a través del pooler de Neon. Hay que usar la URL **sin** `-pooler` en el host (`escuchar_novedades.py` la corrige solo). Para mandar avisos sirve cualquiera de las dos.
- **Los avisos no se guardan:** si el consumidor no estaba conectado, se los pierde. Al conectarse o reconectarse, tiene que buscar en las tablas lo más nuevo que todavía no procesó.
- **Reconexión:** si la conexión se corta (Neon suspendido, red), hay que reconectar. `escuchar_novedades.py` lo hace: detecta el corte con un `SELECT 1` cada 30 s y vuelve a intentar a los 1, 2, 5, 10 y 30 s.
- **Primera vez del METAR:** con la tabla vacía, la primera pasada guarda las últimas 24 h y avisa por cada observación. Con la tabla llena, solo avisa lo nuevo.
- **METAR atrasados:** una vez por hora el fetcher pide las últimas 24 h en vez de 3, para guardar los reportes que llegaron tarde a AWC (Lagos suele tardar 3–6 h). Esos avisos traen un `report_time` viejo: mirar `receipt_time` si importa cuándo llegó.
