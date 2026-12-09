"""
ECMWF open data: download one IFS ENS 0.25° run and extract the stations.

Shared by the live collector (services/ecmwf_neon.py) and the backfill (backfill_ecmwf.py).
Everything here is blocking: call it through asyncio.to_thread.

Source layout (https://confluence.ecmwf.int/display/DAC/ECMWF+open+data):
    ROOT/YYYYMMDD/HHz/ifs/0p25/enfo/YYYYMMDDHH0000-<step>h-enfo-ef.grib2   (+ .index)
    ROOT/YYYYMMDD/HHz/ifs/0p25/oper/YYYYMMDDHH0000-<step>h-oper-fc.grib2   (+ .index)

Each .grib2 holds every parameter (~4 GB per step); the .index has one JSON line per field
with _offset/_length, so we download only the fields we need with HTTP Range requests
(~310 KB per field and member).

Members: the enfo file has the 50 perturbed members (type pf, number 1..50). Before IFS
cycle 50r1 (May 2026) it also had the control (type cf, number 0); since then the control
is identical to the HRES and lives in the oper file (type fc), which we store as number 0.

Where to download from (measured 2026-12-08, run 00z):
    data.ecmwf.int  releases the whole run at the scheduled time (ENS: 07:40:00, every step
                    within seconds); ~2 MB/s with 50 connections from our side.
    Google (GCS)    mirror, copies file by file: step 0 at 07:40:06, step 24 at 07:42,
                    the last ones ~6 min later; ~5 MB/s. Keeps the history since 2023.
    AWS S3          similar to GCS but answers 503 SlowDown under load: not used.
For each step we use GCS if it already has the file and data.ecmwf.int otherwise.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import eccodes
import numpy as np
import requests

logger = logging.getLogger(__name__)

ROOTS = {
    "ecmwf": "https://data.ecmwf.int/forecasts",
    "gcs": "https://storage.googleapis.com/ecmwf-open-data",
}
MODEL = "ifs025_ens"          # value stored in the `model` column

# Steps stored per run (hours from the run's init time; mx2t3 = max over the 3 h before).
# The table has to let a consumer use, at any moment, the newest run already published to
# forecast a whole local day up to ~3 days ahead. Worst case for the history, where only
# 00z/12z exist: the newest published run can be 12 h old plus 8h40 of publication delay
# (7h40 since Oct 2025) = 20h40; a day whose local midnight is 72 h after that moment ends
# 96 h after it; plus up to 3 h so the last 3-hour window closes after the local midnight:
# 20h40 + 96 + 3 = 119h40 <= 120. Zenith's longest lead today is 48 h, so 120 also leaves
# room for later reading the lead loosely (it snaps real leads to the nearest bucket).
MAX_STEP = 120
STEPS = list(range(3, MAX_STEP + 1, 3))
# Live collection is two-phase: the bot needs D0..D+2, which 72 h covers from any run, as
# fast as possible; the rest of the steps are appended to the same rows right after.
FAST_MAX_STEP = 72
HTTP_TIMEOUT = 60
HTTP_RETRIES = 4

_tls = threading.local()
_decode_lock = threading.Lock()  # one decode at a time: ~10 ms each, not the bottleneck


def _session() -> requests.Session:
    s = getattr(_tls, "s", None)
    if s is None:
        s = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8)
        s.mount("https://", adapter)
        _tls.s = s
    return s


def run_dir(run: datetime) -> str:
    return f"{run:%Y%m%d}/{run:%H}z/ifs/0p25"


def file_stem(run: datetime, stream: str, step: int) -> str:
    kind = "enfo-ef" if stream == "enfo" else "oper-fc"
    return f"{run_dir(run)}/{stream}/{run:%Y%m%d%H}0000-{step}h-{kind}"


def url(source: str, run: datetime, stream: str, step: int, ext: str) -> str:
    return f"{ROOTS[source]}/{file_stem(run, stream, step)}.{ext}"


def exists(source: str, run: datetime, stream: str, step: int) -> bool:
    """HEAD on the .index of a step. Never raises."""
    try:
        r = _session().head(url(source, run, stream, step, "index"), timeout=10)
        return r.status_code == 200
    except requests.RequestException:
        return False


def _get(u: str, headers: dict | None = None) -> bytes:
    last = None
    for attempt in range(HTTP_RETRIES):
        try:
            r = _session().get(u, headers=headers, timeout=HTTP_TIMEOUT)
            if r.status_code == 404:
                raise FileNotFoundError(u)
            r.raise_for_status()
            return r.content
        except FileNotFoundError:
            raise
        except Exception as e:  # network errors, 429, 5xx
            last = e
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"GET {u} failed after {HTTP_RETRIES} attempts: {last}")


def _index(source: str, run: datetime, stream: str, step: int) -> list[dict]:
    text = _get(url(source, run, stream, step, "index")).decode()
    return [json.loads(line) for line in text.splitlines() if line.strip()]


# --- grid ----------------------------------------------------------------------------

@dataclass
class Points:
    """Bilinear interpolation weights on the 0.25° global grid for a list of stations."""
    names: list[str]
    lats: np.ndarray
    lons: np.ndarray
    idx: np.ndarray = field(init=False)  # (n, 4) flat indices of the surrounding grid points
    w: np.ndarray = field(init=False)    # (n, 4) weights

    NI, NJ, D, LAT0, LON0 = 1440, 721, 0.25, 90.0, 180.0  # first point: 90N, 180E, west->east

    def __post_init__(self) -> None:
        y = (self.LAT0 - self.lats) / self.D                     # row, north -> south
        x = ((self.lons - self.LON0) % 360.0) / self.D           # column, wraps around
        j0 = np.clip(np.floor(y).astype(int), 0, self.NJ - 2)
        i0 = np.floor(x).astype(int) % self.NI
        i1 = (i0 + 1) % self.NI
        fy, fx = y - j0, x - np.floor(x)
        self.idx = np.stack([j0 * self.NI + i0, j0 * self.NI + i1,
                             (j0 + 1) * self.NI + i0, (j0 + 1) * self.NI + i1], axis=1)
        self.w = np.stack([(1 - fy) * (1 - fx), (1 - fy) * fx, fy * (1 - fx), fy * fx], axis=1)

    def extract(self, grib: bytes) -> np.ndarray:
        """Values at the stations in °C from one GRIB message."""
        with _decode_lock:
            h = eccodes.codes_new_from_message(grib)
            try:
                if (eccodes.codes_get(h, "Ni"), eccodes.codes_get(h, "Nj")) != (self.NI, self.NJ):
                    raise ValueError("unexpected grid")
                vals = eccodes.codes_get_values(h)
            finally:
                eccodes.codes_release(h)
        return (vals[self.idx] * self.w).sum(axis=1) - 273.15


# --- one run -------------------------------------------------------------------------

@dataclass
class RunResult:
    run: datetime
    steps: list[int]
    params: list[str]
    members: list[int]
    # values[param][station] -> array (len(steps), len(members)), NaN where missing
    values: dict[str, dict[str, np.ndarray]]
    bytes_by_source: dict[str, int]
    seconds: float


def fetch_run(run: datetime, steps: list[int], params: list[str], points: Points,
              sources: tuple[str, ...] = ("gcs", "ecmwf"), workers: int = 48) -> RunResult:
    """Download `params` for every member and step of one ENS run and extract `points`.

    For each step the first source in `sources` that already has the file is used, so with
    ("gcs", "ecmwf") the fast mirror serves what it already copied and ECMWF the rest.
    Raises if a step is missing everywhere."""
    t0 = time.time()

    def find_index(stream: str, step: int) -> tuple[str | None, list[dict]]:
        for src in sources:
            try:
                return src, _index(src, run, stream, step)
            except FileNotFoundError:
                continue
        return None, []

    def plan_step(step: int) -> list[tuple[str, str, dict]]:
        src, idx = find_index("enfo", step)
        if src is None:
            raise FileNotFoundError(f"{file_stem(run, 'enfo', step)} not found in {sources}")
        sel = [d for d in idx if d["param"] in params and d["type"] in ("pf", "cf")]
        if {d["param"] for d in sel} != set(params):
            raise FileNotFoundError(f"{file_stem(run, 'enfo', step)} has no {set(params) - {d['param'] for d in sel}}")
        jobs = [(src, file_stem(run, "enfo", step), d) for d in sel]
        if not any(d["type"] == "cf" for d in sel):
            # since 50r1 the control is the HRES, in the oper file (missing: keep 50 members)
            src, idx = find_index("oper", step)
            jobs += [(src, file_stem(run, "oper", step), d) for d in idx
                     if d["param"] in params and d["type"] == "fc"]
        return jobs

    with ThreadPoolExecutor(min(16, len(steps))) as ex:
        plans = dict(zip(steps, ex.map(plan_step, steps)))

    jobs = [(step, *j) for step, js in plans.items() for j in js]
    members = sorted({0 if d["type"] in ("cf", "fc") else int(d["number"]) for _, _, _, d in jobs})
    col = {m: k for k, m in enumerate(members)}
    row = {s: k for k, s in enumerate(steps)}
    values = {p: {n: np.full((len(steps), len(members)), np.nan) for n in points.names} for p in params}
    bytes_by_source = {s: 0 for s in sources}

    def work(job):
        step, src, stem, d = job
        rng = f"bytes={d['_offset']}-{d['_offset'] + d['_length'] - 1}"
        try:
            blob = _get(f"{ROOTS[src]}/{stem}.grib2", {"Range": rng})
        except Exception:
            other = [s for s in sources if s != src]
            if not other:
                raise
            src = other[0]  # same file and offsets on every mirror
            blob = _get(f"{ROOTS[src]}/{stem}.grib2", {"Range": rng})
        number = 0 if d["type"] in ("cf", "fc") else int(d["number"])  # the oper file has no `number`
        return step, d["param"], number, points.extract(blob), src, len(blob)

    with ThreadPoolExecutor(workers) as ex:
        for fut in as_completed([ex.submit(work, j) for j in jobs]):
            step, param, number, v, src, nbytes = fut.result()
            bytes_by_source[src] += nbytes
            for k, name in enumerate(points.names):
                values[param][name][row[step], col[number]] = v[k]

    return RunResult(run, steps, params, members, values, bytes_by_source, time.time() - t0)


def city_payload(res: RunResult, name: str, lat: float, lon: float) -> dict:
    """JSON stored in `data` for one city."""
    return {
        "lat": lat,
        "lon": lon,
        "interp": "bilinear 0.25deg",
        "run": res.run.isoformat(),
        "steps": res.steps,
        "valid_time": [(res.run + timedelta(hours=s)).isoformat() for s in res.steps],
        "members": res.members,
        **{p: [[None if np.isnan(x) else round(float(x), 2) for x in r] for r in res.values[p][name]]
           for p in res.params},
    }


def extend_payload(old: dict, new: dict) -> dict:
    """`old` (a stored row's JSON) with the steps of `new` that it lacks appended, members
    aligned by number (a member missing on one side stays None)."""
    have = set(old["steps"])
    add = [k for k, s in enumerate(new["steps"]) if s not in have]
    members = sorted(set(old["members"]) | set(new["members"]))
    out = dict(old, members=members)
    params = [p for p in new if isinstance(new[p], list) and p not in ("steps", "valid_time", "members")]
    for p in params:
        oc = {m: j for j, m in enumerate(old["members"])}
        nc = {m: j for j, m in enumerate(new["members"])}
        rows = [[r[oc[m]] if m in oc else None for m in members] for r in old.get(p, [])]
        rows += [[new[p][k][nc[m]] if m in nc else None for m in members] for k in add]
        out[p] = rows
    out["steps"] = old["steps"] + [new["steps"][k] for k in add]
    out["valid_time"] = old["valid_time"] + [new["valid_time"][k] for k in add]
    order = sorted(range(len(out["steps"])), key=lambda i: out["steps"][i])
    for key in ["steps", "valid_time"] + params:
        out[key] = [out[key][i] for i in order]
    return out


def latest_scheduled_run(now: datetime | None = None, schedule: dict | None = None) -> datetime:
    """Most recent run whose scheduled publication time has passed."""
    now = now or datetime.now(timezone.utc)
    schedule = schedule or PUBLISH_AFTER
    base = now.replace(minute=0, second=0, microsecond=0, hour=(now.hour // 6) * 6)
    for k in range(0, 12):
        run = base - timedelta(hours=6 * k)
        if run + schedule[run.hour] <= now:
            return run
    raise RuntimeError("no run found")


# Scheduled publication of the ENS on data.ecmwf.int, as delay after the run's init time.
PUBLISH_AFTER = {
    0: timedelta(hours=7, minutes=40),
    6: timedelta(hours=7, minutes=4),
    12: timedelta(hours=7, minutes=40),
    18: timedelta(hours=7, minutes=4),
}
