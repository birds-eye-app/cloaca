import asyncio
import os
import time
from typing import Dict, List, Any

import duckdb

from cloaca.api.bird_calls.get_audio_file import get_audio_file
from cloaca.api.bird_calls.get_bird_call import get_bird_call
from cloaca.api.get_lifers_by_location import get_lifers_by_location
from cloaca.api.get_nearby_observations import (
    clear_nearby_observations_cache,
    get_nearby_observations,
)
from cloaca.api.get_new_lifers_by_region import (
    get_filtered_lifers_for_region,
    get_regional_mapping,
)
from cloaca.api.get_popular_hotspots import get_popular_hotspots_api
from cloaca.api import recent

from cloaca.api.upload_lifers_csv import UploadLifersResponse, upload_lifers_csv
from cloaca.big_days import big_days
from cloaca.parsing.parsing_helpers import Lifer, LocationToLifers
from cloaca.species_map import parse_bounds, species_map

from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi_utilities import repeat_every


from fastapi import FastAPI, HTTPException, Request, UploadFile

from cloaca.db.db import get_db_connection_with_env

Cloaca_App = FastAPI()

Cloaca_App.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # todo: dont do this
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# A species-map or leaderboard response is a few hundred KB of repetitive JSON; ~10x smaller gzipped.
Cloaca_App.add_middleware(GZipMiddleware, minimum_size=2000)

is_dev = False
if env := os.getenv("ENVIRONMENT"):
    print("Environment:", env)
    if env == "development":
        is_dev = True
    else:
        is_dev = False


@Cloaca_App.middleware("http")
async def add_process_time_header(request: Request, call_next):
    start_time = time.time()
    response = await call_next(request)
    excluded_paths = [
        "/v1/health",
    ]
    if request.url.path not in excluded_paths:
        print(
            "Time took to process the request and return response is {} sec".format(
                time.time() - start_time
            )
        )
    return response


@Cloaca_App.get("/v1/health")
def health_check() -> Dict[str, str]:
    return {"status": "SQUAWK"}


@Cloaca_App.get("/v1/nearby_observations")
async def get_nearby_observations_api(
    latitude: float, longitude: float, file_id: str
) -> Dict[str, LocationToLifers]:
    return await get_nearby_observations(latitude, longitude, file_id)


@Cloaca_App.get("/v1/lifers_by_location")
async def get_lifers_by_location_api(
    latitude: float, longitude: float, file_id: str
) -> Dict[str, LocationToLifers]:
    return await get_lifers_by_location(latitude, longitude, file_id)


@Cloaca_App.post("/v1/upload_lifers_csv")
async def upload_lifers_csv_api(file: UploadFile) -> UploadLifersResponse:
    return await upload_lifers_csv(file)


@Cloaca_App.get("/v1/bird_calls/call")
async def get_bird_call_api(location_code: str | None, request: Request) -> str:
    domain = str(request.base_url)
    path = "v1/bird_calls/audio_file"
    return await get_bird_call(location_code, str(domain) + path)


@Cloaca_App.get("/v1/bird_calls/audio_file")
async def get_bird_call_audio_file(location_code: str | None):
    return await get_audio_file(location_code)


@Cloaca_App.get("/v1/regional_new_potential_lifers")
async def regional_lifers(
    latitude: float, longitude: float, file_id: str
) -> list[Lifer]:
    if is_dev:
        print("not fetching regional lifers in dev mode")
        return []
    regional_lifers = await get_filtered_lifers_for_region(latitude, longitude, file_id)

    print("returning", len(regional_lifers), "regional lifers")

    return regional_lifers


# Recent sightings for the Birds Eye targets map. These take no list and no upload: the page
# compares them with the birder's own lists in the browser. See cloaca/api/recent.py.
@Cloaca_App.get("/v1/recent/nearby")
async def recent_nearby(latitude: float, longitude: float) -> Dict[str, Any]:
    return await recent.nearby(latitude, longitude)


@Cloaca_App.get("/v1/taxonomy/species")
async def taxonomy_species() -> Dict[str, Any]:
    return await recent.current_species()


@Cloaca_App.get("/v1/recent/species")
async def recent_species(
    latitude: float, longitude: float, species: str
) -> Dict[str, Any]:
    return await recent.species(latitude, longitude, species.split(","))


def get_duck_db_conn_from_state() -> duckdb.DuckDBPyConnection:
    return Cloaca_App.state.duck_db_conn


@Cloaca_App.get("/v1/popular_hotspots")
async def get_popular_hotspots_endpoint(
    latitude: float, longitude: float, radius_km: float, month: int
) -> List[Dict[str, Any]]:
    return await get_popular_hotspots_api(
        get_duck_db_conn_from_state(), latitude, longitude, radius_km, month
    )


# Big Days (the personal site's /big-days page): fixed queries over two Parquet files found in
# BIG_DAYS_DIR. See cloaca/big_days/__init__.py for the shape and the rules.
@Cloaca_App.get("/v1/big_days/meta")
def big_days_meta() -> Dict[str, Any]:
    return big_days.meta


@Cloaca_App.get("/v1/big_days/regions")
def big_days_countries() -> Dict[str, Any]:
    return big_days.countries()


@Cloaca_App.get("/v1/big_days/regions/{code}")
def big_days_region(code: str, include_shared: bool = False) -> Dict[str, Any]:
    return big_days.region(code, include_shared)


@Cloaca_App.get("/v1/big_days/search")
def big_days_search(q: str) -> Dict[str, Any]:
    return big_days.search(q)


@Cloaca_App.get("/v1/big_days/top")
def big_days_top(
    region: str,
    year: int | None = None,
    month: int | None = None,
    include_shared: bool = False,
    event: bool = False,
    limit: int = 50,
) -> Dict[str, Any]:
    return big_days.top(region, year, month, include_shared, event, limit)


# Species map (Birds Eye's "Find a species" layer): where in a region a species is most reliably
# found, from four small Parquet files in SPECIES_MAP_DIR. See cloaca/species_map/__init__.py
# for what the numbers mean and which misleading indicators they are built to avoid.
@Cloaca_App.get("/v1/species_map/meta")
def species_map_meta() -> Dict[str, Any]:
    species_map.reload_if_changed()
    return species_map.meta


# Which mapped region a point is in (or none), for a map that follows where it is looking.
@Cloaca_App.get("/v1/species_map/locate")
def species_map_locate(
    latitude: float, longitude: float, reach_km: float = 0
) -> Dict[str, Any]:
    return species_map.locate(latitude, longitude, reach_km)


# The states or counties inside a country or state, for a menu.
@Cloaca_App.get("/v1/species_map/areas")
def species_map_areas(region: str) -> Dict[str, Any]:
    return species_map.areas(region)


@Cloaca_App.get("/v1/species_map/species")
def species_map_species(region: str) -> Dict[str, Any]:
    return species_map.species(region)


@Cloaca_App.get("/v1/species_map/cells")
def species_map_cells(
    region: str,
    species: str,
    month: int = 0,
    period: str = "auto",
    scale: int = 1,
    bounds: str | None = None,
) -> Dict[str, Any]:
    return species_map.cells(
        region, species, month, period, scale, parse_bounds(bounds)
    )


@Cloaca_App.get("/v1/species_map/hotspots")
def species_map_hotspots(
    region: str,
    species: str,
    month: int = 0,
    period: str = "auto",
    bounds: str | None = None,
) -> Dict[str, Any]:
    return species_map.hotspots(region, species, month, period, parse_bounds(bounds))


# What the busiest hotspots of one part of the map have in a month, for any list of targets: the
# list itself stays in the browser.
@Cloaca_App.get("/v1/species_map/likely")
def species_map_likely(bounds: str, month: int = 0) -> Dict[str, Any]:
    box = parse_bounds(bounds)
    if box is None:
        raise HTTPException(400, "bounds are required")
    return species_map.likely(box, month)


# The most birded hotspots of one part of the map in a month, and how many birds are common there.
@Cloaca_App.get("/v1/species_map/busiest")
def species_map_busiest(bounds: str, month: int = 0) -> Dict[str, Any]:
    box = parse_bounds(bounds)
    if box is None:
        raise HTTPException(400, "bounds are required")
    return species_map.busiest(box, month)


# Every bird reported from one hotspot in a month.
@Cloaca_App.get("/v1/species_map/hotspot")
def species_map_hotspot(
    id: str, latitude: float, longitude: float, month: int = 0
) -> Dict[str, Any]:
    return species_map.hotspot(id, latitude, longitude, month)


@Cloaca_App.on_event("startup")
@repeat_every(seconds=60 * 30)  # picks up new files without a restart
async def load_species_map():
    try:
        if not species_map.reload_if_changed():
            print(f"species map: no tables in {species_map.dir} yet")
    except Exception as e:
        print(f"species map: load failed: {e}")


@Cloaca_App.on_event("startup")
@repeat_every(seconds=60 * 30)  # picks up a new release's files without a restart
async def load_big_days():
    try:
        if not big_days.reload_if_changed():
            print(f"big days: no tables in {big_days.dir} yet")
    except Exception as e:
        print(f"big days: load failed: {e}")


# this is deprecated but I can't find another way to use the "repeat every" util without it
_piper_task: asyncio.Task | None = None


@Cloaca_App.on_event("startup")
async def start_piper():
    global _piper_task
    token = os.getenv("PIPER_DISCORD_BOT_TOKEN")
    if not token:
        print("PIPER_DISCORD_BOT_TOKEN not set, skipping piper")
        return
    from cloaca.piper.main import start as piper_start

    async def _run_piper():
        delay = 5
        while True:
            try:
                await piper_start()
            except asyncio.CancelledError:
                return
            except Exception as e:
                print(f"piper crashed: {e}, restarting in {delay}s")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 300)
            else:
                return

    _piper_task = asyncio.create_task(_run_piper())
    print("piper started")


@Cloaca_App.on_event("startup")
@repeat_every(seconds=60 * 60 * 1)  # every hour
async def refresh_regional_lifers():
    # dont do this on startup in local dev to not spam ebird
    if is_dev:
        print("not refreshing regional lifers in dev mode")
        return
    print("refreshing regional lifers")
    await get_regional_mapping()


@Cloaca_App.on_event("startup")
@repeat_every(seconds=60 * 30 * 1)  # every 30 minutes
async def refresh_observations_cache():
    print("clearing nearby observations cache")
    await clear_nearby_observations_cache()


@Cloaca_App.on_event("startup")
@repeat_every(seconds=60 * 30 * 1)  # every 30 minutes
async def connect_to_duck_db():
    print("Connecting to DuckDB at startup...")
    duck_db_conn = get_db_connection_with_env()
    print("Connected to DuckDB at startup")
    Cloaca_App.state.duck_db_conn = duck_db_conn


@Cloaca_App.on_event("shutdown")
async def shutdown_event():
    if Cloaca_App.state.duck_db_conn:
        try:
            Cloaca_App.state.duck_db_conn.close()
            print("DuckDB connection closed.")
        except Exception as e:
            print("Error closing DuckDB connection:", e)
    if _piper_task is not None:
        from cloaca.piper.main import bot
        from cloaca.piper.bird_query import close_duck_conn

        if not bot.is_closed():
            await bot.close()
        _piper_task.cancel()
        try:
            await _piper_task
        except asyncio.CancelledError:
            pass
        await close_duck_conn()
        from cloaca.piper.db_pool import close_engine

        await close_engine()
        print("piper stopped")
