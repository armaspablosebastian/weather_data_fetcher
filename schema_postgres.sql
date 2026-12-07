-- Postgres equivalent of schema.sql (SQLite). Column names are snake_case
-- here (reportTime -> report_time) to avoid Postgres quoted-identifier
-- pitfalls; db.py's queries will need to match once it's adapted.

CREATE TABLE IF NOT EXISTS cities_seen (
    city        TEXT PRIMARY KEY,
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    timezone    TEXT NOT NULL,
    icao        TEXT NOT NULL,
    first_seen  TEXT NOT NULL  -- UTC ISO8601
);

CREATE TABLE IF NOT EXISTS metar_observations (
    id           BIGSERIAL PRIMARY KEY,
    city         TEXT NOT NULL,
    icao         TEXT NOT NULL,
    report_time  TEXT NOT NULL,  -- UTC ISO8601
    temp         DOUBLE PRECISION,  -- °C
    data         TEXT NOT NULL,  -- full JSON observation blob
    UNIQUE (icao, report_time)
);

CREATE TABLE IF NOT EXISTS openmeteo_forecasts (
    id                          BIGSERIAL PRIMARY KEY,
    city                        TEXT NOT NULL,
    model                       TEXT NOT NULL,
    fetched_at                  TEXT NOT NULL,  -- UTC ISO8601
    last_run_availability_time TEXT NOT NULL,  -- UTC ISO8601
    horizon                     INTEGER NOT NULL,
    data                        TEXT NOT NULL,  -- full JSON response blob
    UNIQUE (city, model, last_run_availability_time)
);
