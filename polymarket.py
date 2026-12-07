import os
import json
import re
import requests
from datetime import datetime, timezone

SEARCH_URL = "https://gamma-api.polymarket.com/public-search"
COORDS_CACHE_FILE = "coords_cache.json"

def load_coords_cache() -> dict:
    if not os.path.exists(COORDS_CACHE_FILE):
        return {}
    with open(COORDS_CACHE_FILE, "r") as f:
        return json.load(f)


def save_coords_cache(coords: dict) -> None:
    with open(COORDS_CACHE_FILE, "w") as f:
        json.dump(coords, f, indent=2)


def extract_icao(resolution_source: str) -> str:
    """
    Extracts the ICAO station code from a market's resolution source.

    Handles two observed formats:
      - Wunderground pages, e.g.
        "https://www.wunderground.com/history/daily/cn/shanghai/ZSPD" -> "ZSPD"
      - Direct aviationweather.gov API links, e.g.
        "https://aviationweather.gov/api/data/metar?ids=UUWW&format=raw..." -> "UUWW"
    """
    match = re.search(r"[?&]ids=([A-Za-z0-9]+)", resolution_source)
    if match:
        return match.group(1)

    path = resolution_source.split("?")[0]
    return path.rstrip("/").split("/")[-1]


def get_station_coordinates(resolution_source: str) -> tuple[float, float] | None:
    """
    Given a market resolution source URL, extracts the ICAO station code
    and returns its exact coordinates via aviationweather.gov.

    Args:
        resolution_source: e.g. "https://www.wunderground.com/history/daily/cn/shanghai/ZSPD"

    Returns:
        (lat, lon) tuple or None if not found
    """
    if not resolution_source:
        return None

    station = extract_icao(resolution_source)

    url = f"https://aviationweather.gov/api/data/airport?ids={station}&format=json"
    resp = requests.get(url)
    resp.raise_for_status()
    data = resp.json()

    if not data:
        return None

    return data[0]["lat"], data[0]["lon"]

def get_city_coordinates_cached(city: str, resolution_source: str) -> tuple[float, float] | None:
    """
    Returns (lat, lon) for a city, using cache.
    If city is not in cache, fetches from aviationweather.gov and adds it.

    Args:
        city: city name e.g. "london"
        resolution_source: Wunderground URL e.g. "https://www.wunderground.com/history/daily/gb/london/EGLC"

    Returns:
        (lat, lon) tuple or None if not found
    """
    cache = load_coords_cache()

    if city in cache:
        return tuple(cache[city])

    # City not in cache — fetch and add
    coords = get_station_coordinates(resolution_source)
    if coords:
        cache[city] = list(coords)
        save_coords_cache(cache)

    return coords

def parse_city_and_date(title: str) -> tuple[str, str] | tuple[None, None]:
    """
    Extracts city and date from a title like:
    "Highest temperature in London on April 7?"

    Returns:
        (city, date) tuple or (None, None) if parsing fails
    """
    pattern = r"Highest temperature in (.+) on (\w+ \d+)\?"
    match = re.search(pattern, title, re.IGNORECASE)
    if not match:
        return None, None

    city = match.group(1).lower()
    date_raw = match.group(2)

    try:
        dt = datetime.strptime(f"{date_raw} 2026", "%B %d %Y")
        date = dt.strftime("%Y-%m-%d")
    except ValueError:
        return None, None

    return city, date

def get_active_temperature_markets() -> list[dict]:
    """
    Returns all active temperature markets from Polymarket with
    their outcomes, prices, volume and liquidity.

    Returns:ity": str,
            "date": str,
            "slug": str,
            "vol
        List of dicts with structure:
        {
            "title": str,
            "city": str,
            "date": str,
            "slug": str,
            "volume": float,
            "liquidity": float,
            "outcomes": [
                {
                    "label": str,
                    "price_yes": float,
                    "volume": float,
                    "liquidity": float,
                    "token_id_yes": str
                }
            ]
        }
    """

    now = datetime.now(timezone.utc)

    all_events = []
    page = 1

    while True:
        params = {
            "q": "highest temperature",
            "events_status": "active",
            "limit_per_type": 50,
            "keep_closed_markets": 0,
            "page": page
        }
        resp = requests.get(SEARCH_URL, params=params)
        resp.raise_for_status()
        data = resp.json()

        events = data.get("events", [])
        pagination = data.get("pagination", {})
        all_events.extend(events)

        if not pagination.get("hasMore"):
            break
        page += 1

    markets = []

    for event in all_events:
        if event.get("closed") or not event.get("active"):
            continue

        end_date_str = event.get("endDate", "")
        if not end_date_str:
            continue

        end_date = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
        if end_date <= now:
            continue

        title = event.get("title", "")
        city, date = parse_city_and_date(title)
        if not city or not date:
            continue

        outcomes = []
        for m in event.get("markets", []):
            label = m.get("groupItemTitle", "")
            if not label:
                continue

            outcome_prices = json.loads(m.get("outcomePrices", "[]"))
            if not outcome_prices:
                continue

            clob_ids = json.loads(m.get("clobTokenIds", "[]"))

            outcomes.append({
                "label":        label,
                "price_yes":    float(outcome_prices[0]),
                "volume":       float(m.get("volumeNum", 0)),
                "liquidity":    float(m.get("liquidityNum", 0)),
                "token_id_yes": clob_ids[0] if clob_ids else None
            })
        
        resolution_source = event.get("resolutionSource", "")

        markets.append({
            "title": title,
            "city": city,
            "date": date,
            "slug": event.get("slug", ""),
            "volume": float(event.get("volume", 0)),
            "liquidity": float(event.get("liquidity", 0)),
            "resolution_source": resolution_source,
            "station_coords": get_city_coordinates_cached(city, resolution_source),
            "outcomes": outcomes
            })

    return markets

if __name__ == "__main__":
    markets = get_active_temperature_markets()
    print(markets)
    