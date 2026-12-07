-- Cities seen in Polymarket temperature markets
-- Append only, cities are never removed
CREATE TABLE IF NOT EXISTS cities_seen (
    city        TEXT PRIMARY KEY,
    lat         REAL NOT NULL,
    lon         REAL NOT NULL,
    timezone    TEXT NOT NULL,
    icao        TEXT NOT NULL,
    first_seen  TEXT NOT NULL  -- UTC ISO8601
);

-- METAR observations from aviationweather.gov
CREATE TABLE IF NOT EXISTS metar_observations (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    city      TEXT NOT NULL,
    icao      TEXT NOT NULL,
    reportTime  TEXT NOT NULL,  -- UTC ISO8601
    temp      REAL,           -- °C
    data      TEXT NOT NULL,  -- full JSON observation blob
    UNIQUE (icao, reportTime)
);

-- ECMWF ensemble forecasts from Open-Meteo
CREATE TABLE IF NOT EXISTS openmeteo_forecasts (
    id                          INTEGER PRIMARY KEY AUTOINCREMENT,
    city                        TEXT NOT NULL,
    model                       TEXT NOT NULL,
    fetched_at                  TEXT NOT NULL,  -- UTC ISO8601
    last_run_availability_time  TEXT NOT NULL,  -- UTC ISO8601
    horizon                     INTEGER NOT NULL,
    data                        TEXT NOT NULL,  -- full JSON response blob
    UNIQUE (city, model, last_run_availability_time)
);
