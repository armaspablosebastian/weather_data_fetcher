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

-- Deterministic model forecasts from Open-Meteo (services/models_neon.py): icon_seamless,
-- gfs_seamless, ukmo_seamless, gem_seamless. One row per city and model each time a run of
-- any domain of that model covering the city becomes available. See docs/deterministas.md.
CREATE TABLE IF NOT EXISTS deterministic_forecasts (
    id                            BIGSERIAL PRIMARY KEY,
    city                          TEXT NOT NULL,
    model                         TEXT NOT NULL,  -- icon_seamless, gfs_seamless, ukmo_seamless, gem_seamless
    fetched_at                    TEXT NOT NULL,  -- UTC ISO8601
    last_run_initialisation_time TEXT NOT NULL,  -- UTC ISO8601, most recent domain
    last_run_availability_time   TEXT NOT NULL,  -- UTC ISO8601
    horizon                       INTEGER NOT NULL,  -- forecast_days from today 00 UTC
    data                          TEXT NOT NULL,  -- full JSON response + runs (per domain)
    UNIQUE (city, model, last_run_availability_time)
);

-- ICON ensemble (control + temperature_2m_memberNN), same columns as deterministic_forecasts.
CREATE TABLE IF NOT EXISTS icon_ensemble_forecasts (
    id                            BIGSERIAL PRIMARY KEY,
    city                          TEXT NOT NULL,
    model                         TEXT NOT NULL,  -- icon_seamless_eps
    fetched_at                    TEXT NOT NULL,
    last_run_initialisation_time TEXT NOT NULL,
    last_run_availability_time   TEXT NOT NULL,
    horizon                       INTEGER NOT NULL,
    data                          TEXT NOT NULL,
    UNIQUE (city, model, last_run_availability_time)
);

-- Deterministic model history from Open-Meteo's Previous Runs API (backfill_deterministic.py).
-- One row per city, model and complete UTC day: what the model forecast for each hour
-- 0..N days ahead (N = 6 for ICON, 7 for GFS, UKMO and GEM).
CREATE TABLE IF NOT EXISTS deterministic_previous_runs (
    id          BIGSERIAL PRIMARY KEY,
    city        TEXT NOT NULL,
    model       TEXT NOT NULL,  -- icon_seamless, gfs_seamless, ukmo_seamless, gem_seamless
    date        TEXT NOT NULL,  -- UTC day, YYYY-MM-DD
    fetched_at  TEXT NOT NULL,  -- UTC ISO8601
    data        TEXT NOT NULL,  -- {"time": [24], "previous_day0": [24], ..., "previous_dayN": [24]}
    UNIQUE (city, model, date)
);

-- ECMWF IFS ENS 0.25° downloaded directly from ECMWF open data (services/ecmwf_neon.py live,
-- backfill_ecmwf.py history). One row per city and run, with every member and step interpolated
-- to the station (see docs/ecmwf.md).
CREATE TABLE IF NOT EXISTS ecmwf_ens_forecasts (
    id            BIGSERIAL PRIMARY KEY,
    city          TEXT NOT NULL,
    model         TEXT NOT NULL,  -- ifs025_ens
    run_time      TEXT NOT NULL,  -- UTC ISO8601, initialisation of the run
    published_at  TEXT,           -- UTC ISO8601, when we first saw the run on the source (NULL in backfill)
    fetched_at    TEXT NOT NULL,  -- UTC ISO8601, when this row was written
    origin        TEXT NOT NULL,  -- live | catchup | backfill
    horizon       INTEGER NOT NULL,  -- last step stored, hours from run_time
    data          TEXT NOT NULL,  -- JSON: steps, valid_time, members, mx2t3 [step][member] in °C, ...
    UNIQUE (city, model, run_time)
);
