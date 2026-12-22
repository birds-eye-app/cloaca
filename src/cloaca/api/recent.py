"""Recent sightings, with no knowledge of who is asking.

The page holds the birder's own lists (parsed from their eBird export in the browser) and works
out for itself which of these sightings are birds they still need. Nothing here takes a list, a
file or a user: the same answer goes to everyone, so it can be cached by place.

  nearby(lat, lon)            the most recent sighting of every species within RADIUS_KM, plus
                              one per species from the rest of the surrounding state/province
  species(lat, lon, codes)    every recent place near here for a handful of species

Each sighting carries the country / state / county of its location where that is known (eBird
gives it for hotspots, not for personal locations), so a "county list" or "state list" can be
compared against the right list on the page.
"""

import asyncio
import time
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple

from cloaca.api.shared import (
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


async def _places_near(lat: float, lon: float) -> Dict[str, Dict[str, Optional[str]]]:
    """loc_id -> {country, state, county} for every hotspot within RADIUS_KM."""

    async def make():
        hotspots = await get_phoebe_client().ref.hotspot.geo.retrieve(
            lat=lat, lng=lon, dist=RADIUS_KM, fmt="json"
        )
        return {
            h.loc_id: {
                "country": h.country_code,
                "state": h.subnational1_code,
                "county": h.subnational2_code,
            }
            for h in hotspots
            if h.loc_id
        }

    return await _cached(f"places:{lat}:{lon}", PLACES_TTL_SECONDS, make)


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


async def _row(obs, place: Optional[Dict[str, Optional[str]]]) -> Dict[str, Any]:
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
        rows = [
            await _row(o, places.get(o.loc_id or ""))
            for o in observations
            if _wanted(o)
        ]

        # the state most of these hotspots are in: one more sighting per species from the rest
        # of it (nearby: false), so a bird 200 km away in the same state still shows up
        states = Counter(p["state"] for p in places.values() if p["state"])
        state = states.most_common(1)[0][0] if states else None
        if state:
            country = state.split("-")[0]
            regional = await client.data.observations.recent.list(
                region_code=state, back=REGION_BACK_DAYS, cat="species", hotspot=True
            )
            have = {(r["species_code"], r["location_id"]) for r in rows}
            for o in regional:
                if _wanted(o) and (o.species_code, o.loc_id) not in have:
                    place = places.get(o.loc_id or "") or {
                        "country": country,
                        "state": state,
                        "county": None,
                    }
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
            return [
                await _row(o, places.get(o.loc_id or "")) for o in found if _wanted(o)
            ]

        return await _cached(f"species:{code}:{lat}:{lon}", TTL_SECONDS, make)

    rows = [
        r for found in await asyncio.gather(*(one(c) for c in codes)) for r in found
    ]
    return {
        "latitude": lat,
        "longitude": lon,
        "species": codes,
        "observations": await _finish([dict(r) for r in rows]),
    }
