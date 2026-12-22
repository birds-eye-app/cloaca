"""Recent sightings, with no knowledge of who is asking.

The page holds the birder's own lists (parsed from their eBird export in the browser) and works
out for itself which of these sightings are birds they still need. Nothing here takes a list, a
file or a user: the same answer goes to everyone, so it can be cached by place.

  nearby(lat, lon)            the most recent sighting of every species within RADIUS_KM, plus
                              one per species from the rest of the surrounding state/province
  species(lat, lon, codes)    every recent place near here for a handful of species

Each sighting carries the country / state / county of its location, so a "county list" or
"state list" can be compared against the right list on the page. eBird gives that for hotspots
only, and about half of all sightings are at personal locations ("Random street"), so those
take the place of the nearest hotspot within NEAREST_HOTSPOT_KM and say so (place_exact:
false). Right except close to a county line.
"""

import asyncio
import math
import time
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

from cloaca.api.shared import (
    fetch_ebird_taxonomy_with_cache,
    get_phoebe_client,
    get_taxonomy_info_for_species_code,
    round_to_nearest_half,
    unwanted_scientific_names,
)

RADIUS_KM = 50
BACK_DAYS = 14
REGION_BACK_DAYS = 30
MAX_SPECIES_PER_CALL = 40
TTL_SECONDS = 60 * 60
PLACES_TTL_SECONDS = 24 * 60 * 60
NEAREST_HOTSPOT_KM = 10
# eBird answers 429 when asked about dozens of species at once (seen with 4 batches of 40 in
# flight), so the per-species lookups go a few at a time, and after a 429 they stop for a while:
# the caller is told which species were missed and still has every species' latest sighting.
SPECIES_CALLS_AT_ONCE = 4
BACK_OFF_SECONDS = 60
_species_gate = asyncio.Semaphore(SPECIES_CALLS_AT_ONCE)
_backing_off = {"until": 0.0}

# key -> (expires at, value)
_cache: Dict[str, Tuple[float, Any]] = {}


async def _cached(key: str, ttl: float, make):
    hit = _cache.get(key)
    if hit and hit[0] > time.time():
        return hit[1]
    value = await make()
    _cache[key] = (time.time() + ttl, value)
    return value


def clear_recent_cache() -> None:
    _cache.clear()
    _backing_off["until"] = 0.0


def _as_places(hotspots) -> Dict[str, Dict[str, Any]]:
    return {
        h.loc_id: {
            "country": h.country_code,
            "state": h.subnational1_code,
            "county": h.subnational2_code,
            "lat": h.lat,
            "lng": h.lng,
            "exact": True,
        }
        for h in hotspots
        if h.loc_id
    }


async def _places_near(lat: float, lon: float) -> Dict[str, Dict[str, Any]]:
    """loc_id -> {country, state, county, lat, lng} for every hotspot within RADIUS_KM."""

    async def make():
        return _as_places(
            await get_phoebe_client().ref.hotspot.geo.retrieve(
                lat=lat, lng=lon, dist=RADIUS_KM, fmt="json"
            )
        )

    return await _cached(f"places:{lat}:{lon}", PLACES_TTL_SECONDS, make)


async def _places_in(state: str) -> Dict[str, Dict[str, Any]]:
    """The same for every hotspot in a state, to place sightings beyond the radius."""

    async def make():
        return _as_places(
            await get_phoebe_client().ref.hotspot.list(region_code=state, fmt="json")
        )

    try:
        return await _cached(f"places:{state}", PLACES_TTL_SECONDS, make)
    except Exception as error:
        print(f"no hotspot list for {state}: {error}")
        return {}


async def _county_names(state: str) -> Dict[str, str]:
    """county code -> name, for one state (the birder's export names counties, eBird codes them)."""

    async def make():
        regions = await get_phoebe_client().ref.region.list.list(
            parent_region_code=state, region_type="subnational2"
        )
        return {r.code: r.name for r in regions if r.code and r.name}

    try:
        return await _cached(f"counties:{state}", PLACES_TTL_SECONDS, make)
    except Exception as error:  # a state with no counties, or eBird being unhelpful
        print(f"no county names for {state}: {error}")
        return {}


def _place_of(obs, places: Dict[str, Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Where a sighting is: its own hotspot, else the nearest hotspot if one is close."""
    own = places.get(obs.loc_id or "")
    if own or obs.lat is None or obs.lng is None:
        return own
    # flat-earth distance is plenty at 10 km
    width = math.cos(math.radians(obs.lat))
    best, best_km = None, float(NEAREST_HOTSPOT_KM)
    for place in places.values():
        if place["lat"] is None or place["lng"] is None:
            continue
        km = 111.2 * math.hypot(
            place["lat"] - obs.lat, (place["lng"] - obs.lng) * width
        )
        if km < best_km:
            best, best_km = place, km
    return {**best, "exact": False} if best else None


async def _row(obs, place: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    taxon = await get_taxonomy_info_for_species_code(obs.species_code or "")
    place = place or {}
    return {
        "species_code": obs.species_code,
        "common_name": obs.com_name or "",
        "scientific_name": obs.sci_name or "",
        "taxonomic_order": taxon.taxon_order or 0,
        "location": obs.loc_name or "",
        "location_id": obs.loc_id or "",
        "latitude": obs.lat or 0,
        "longitude": obs.lng or 0,
        "date": obs.obs_dt or "",
        "country": place.get("country"),
        "state": place.get("state"),
        "county": place.get("county"),
        "county_name": None,
        # true: eBird's own answer for a hotspot; false: taken from the nearest hotspot
        "place_exact": place.get("exact"),
        "nearby": True,
    }


async def _finish(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    states = {r["state"] for r in rows if r["state"] and r["county"]}
    names: Dict[str, str] = {}
    for found in await asyncio.gather(*(_county_names(s) for s in sorted(states))):
        names.update(found)
    for r in rows:
        r["county_name"] = names.get(r["county"]) if r["county"] else None
    return rows


def _wanted(obs) -> bool:
    return bool(obs.species_code) and obs.sci_name not in unwanted_scientific_names


async def nearby(latitude: float, longitude: float) -> Dict[str, Any]:
    lat, lon = round_to_nearest_half(latitude), round_to_nearest_half(longitude)

    async def make():
        client = get_phoebe_client()
        observations, places = await asyncio.gather(
            client.data.observations.geo.recent.list(
                lat=lat,
                lng=lon,
                dist=RADIUS_KM,
                back=BACK_DAYS,
                cat="species",
                include_provisional=False,
            ),
            _places_near(lat, lon),
        )
        rows = [await _row(o, _place_of(o, places)) for o in observations if _wanted(o)]

        # the state most of these hotspots are in: one more sighting per species from the rest
        # of it (nearby: false), so a bird 200 km away in the same state still shows up
        states = Counter(p["state"] for p in places.values() if p["state"])
        state = states.most_common(1)[0][0] if states else None
        if state:
            country = state.split("-")[0]
            regional, state_places = await asyncio.gather(
                client.data.observations.recent.list(
                    region_code=state,
                    back=REGION_BACK_DAYS,
                    cat="species",
                    hotspot=True,
                ),
                _places_in(state),
            )
            have = {(r["species_code"], r["location_id"]) for r in rows}
            for o in regional:
                if _wanted(o) and (o.species_code, o.loc_id) not in have:
                    place = (
                        state_places.get(o.loc_id or "")
                        or _place_of(o, places)
                        or {
                            "country": country,
                            "state": state,
                            "county": None,
                            "exact": False,
                        }
                    )
                    rows.append({**await _row(o, place), "nearby": False})
        return {
            "latitude": lat,
            "longitude": lon,
            "radius_km": RADIUS_KM,
            "back_days": BACK_DAYS,
            "state": state,
            "state_back_days": REGION_BACK_DAYS,
            "observations": await _finish(rows),
        }

    return await _cached(f"nearby:{lat}:{lon}", TTL_SECONDS, make)


async def species(
    latitude: float, longitude: float, codes: List[str]
) -> Dict[str, Any]:
    lat, lon = round_to_nearest_half(latitude), round_to_nearest_half(longitude)
    codes = sorted({c for c in codes if c.isalnum()})[:MAX_SPECIES_PER_CALL]
    places = await _places_near(lat, lon)

    async def one(code: str) -> List[Dict[str, Any]]:
        async def make():
            found = (
                await get_phoebe_client().data.observations.nearest.geo_species.list(
                    species_code=code,
                    lat=lat,
                    lng=lon,
                    dist=RADIUS_KM,
                    back=BACK_DAYS,
                    include_provisional=False,
                )
            )
            return [await _row(o, _place_of(o, places)) for o in found if _wanted(o)]

        key = f"species:{code}:{lat}:{lon}"
        hit = _cache.get(key)
        if hit and hit[0] > time.time():
            return hit[1]
        async with _species_gate:
            if time.time() < _backing_off["until"]:
                missed.append(code)
                return []
            try:
                return await _cached(key, TTL_SECONDS, make)
            except Exception as error:
                if "429" in str(error):
                    _backing_off["until"] = time.time() + BACK_OFF_SECONDS
                print(f"recent sightings of {code} not fetched: {error}")
                missed.append(code)
                return []

    missed: List[str] = []
    rows = [
        r for found in await asyncio.gather(*(one(c) for c in codes)) for r in found
    ]
    return {
        "latitude": lat,
        "longitude": lon,
        "species": codes,
        # asked for but not answered (eBird is rate-limiting, or failed): worth asking again later
        "missed": sorted(missed),
        "observations": await _finish([dict(r) for r in rows]),
    }


async def current_species() -> Dict[str, Any]:
    """Every species in eBird's current taxonomy, by scientific name.

    The page checks a birder's export against this, in the browser, to say when the export
    predates a taxonomy update (renamed or split species would otherwise look like targets).
    """
    taxonomy = await fetch_ebird_taxonomy_with_cache()
    names = sorted(
        item.sci_name
        for item in taxonomy.values()
        if item.category == "species" and item.sci_name
    )
    return {"count": len(names), "scientific_names": names}
