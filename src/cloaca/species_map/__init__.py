"""Species map — where in a region a species is most reliably found, served to Birds Eye's
"Find a species" layer (beak-v2, src/birds-eye/).

The data is four small Parquet files derived from the eBird Basic Dataset by an external build
job and placed in SPECIES_MAP_DIR by the deployment; this process reads local files only:

  species_map_regions.parquet  region, name, release, first_year, last_year, cell_deg,
                               min_minutes, max_minutes, max_km, checklists, observers, cells,
                               species, south/north/west/east.
  species_map_cells.parquet    (region, period, month, cy, cx): n checklists, observers,
                               obs_eff, hotspot, hotspot_id, hotspots, county.
  species_map_obs.parquet      (region, species_code, period, month, cy, cx): k checklists that
                               reported the species, obs_det observers who did.
  species_map_species.parquet  (region, species_code): common_name, scientific_name,
                               taxon_order, family, k/n/cells per period, default `period`.

A cell is a square of `cell_deg` degrees whose south-west corner is (cy, cx) * cell_deg.
`period` is `day` (checklists started 05:00-17:59) or `night`; `month` is 0 for the whole year
or 1..12 for the three-month window centred on that month.

WHAT IS SERVED, AND WHY NOT THE OBVIOUS THING. The question is "where am I likely to find it",
so every number is a share of CHECKLISTS — k of the n standard outings in the cell reported the
species — never a count of records. Counts follow birders: by count, one person's yard was the
#5 Puerto Rican Tody site on the island with the bird on 14 % of its lists. Three more guards,
all applied here rather than left to the page:

  * SMALL SAMPLES. 6 of 6 is not better than 480 of 611. Cells are ranked by `low`, the lower
    end of the 95 % Wilson interval of k/n, and the interval is returned so it can be shown.
  * ONE OBSERVER. `support` is `strong` only with n >= 20 checklists AND an effective number of
    observers (inverse Simpson, `obs_eff`) of at least 3; `some` needs n >= 5 and obs_eff >= 2;
    everything else is `thin`. Strong and some cells are ranked together by `low` (the interval
    already charges a small sample for being small; a tier-first order put a strong cell at
    5 % above a `some` cell at 90 %). Thin cells are returned — the bird was found there — but
    carry no rank.
  * ABSENCE. Cells where the species was never reported are returned only when they were
    looked at properly (`support` strong) — "20 outings by several people, never found" is
    information; two outings is not. A cell that is not in the response was either not
    surveyed enough to say, or not surveyed at all.

Sensitive species are withheld from the source dataset and so never appear here: a species
missing from /species is "not mappable", not "not present".

TWO LAYOUTS. The files above are every region in one set (`species_map_<table>.parquet`).
Past a handful of regions that stops working: every region would be rewritten to add one, and
the species table would no longer fit in memory. So the same tables may instead be split by
region:

  species_map/regions.parquet           the index: one row per region that is ready to serve
  species_map/<REGION>/<table>.parquet  species, cells, obs and (optionally) hot, hot_obs

When the index exists it wins. Only the index is held in memory; a request reads its own
region's files and nothing else, so the cost of a request does not grow with the number of
regions. The index is written last by whoever places the files, and its change of mtime is what
drops the caches here.

Fixed, parameterised queries only; codes are regex-checked. The files may be absent (new
deployment, or a release not built yet): every endpoint answers 503 until they appear, and the
loader re-checks on cloaca's periodic timer so new files are picked up without a restart.
"""

import math
import os
import re
import threading
from functools import lru_cache
from typing import Any, Dict, List, Optional, Tuple

import duckdb
from fastapi import HTTPException

# a country ("PR") or a state / province ("US-NY")
REGION_RE = re.compile(r"^[A-Z]{2}(-[A-Z0-9]{1,3})?$")
# The two small tables are held in memory. `cells` and `obs` grow with every region (one US
# state is ~30x Puerto Rico), so they are queried in place: both files are sorted by region and
# then by the columns the queries filter on, and DuckDB skips the row groups that cannot match.
IN_MEMORY = ("regions", "species")
SPECIES_RE = re.compile(r"^[a-z0-9]{3,12}$")
PERIODS = ("day", "night")
FILES = ("regions", "cells", "obs", "species")
# The same pair again per eBird hotspot instead of per square. Optional: tables built before
# hotspots existed do not have them, and the map then simply has no pins.
HOTSPOT_FILES = ("hot", "hot_obs")
Z = 1.96  # 95 % interval
STRONG_N, STRONG_OBS = 20, 3.0
SOME_N, SOME_OBS = 5, 2.0
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def wilson(k: float, n: float) -> Tuple[float, float]:
    """95 % Wilson score interval for k successes in n trials."""
    if n <= 0:
        return (0.0, 1.0)
    p = k / n
    centre = p + Z * Z / (2 * n)
    half = Z * math.sqrt((p * (1 - p) + Z * Z / (4 * n)) / n)
    denom = 1 + Z * Z / n
    return (max(0.0, (centre - half) / denom), min(1.0, (centre + half) / denom))


# --- endemism ---------------------------------------------------------------------------
# The species table may carry where in the WORLD each species is recorded (see endemism()).
# Tables built before that existed do not have the columns; they are added as NULLs on load.
ENDEMIC_COLUMNS = {
    "range_cells": "BIGINT",
    "home_country": "VARCHAR",
    "home_share": "DOUBLE",
    "region_share": "DOUBLE",
    "country_share": "DOUBLE",
    "exotic_share": "DOUBLE",
}
ENDEMIC_SHARE = 0.99  # not 1.0: one misplaced pin or a vagrant must not undo an endemic
NEAR_SHARE = 0.90
# eBird has far more records from some countries than others, so "90 % of its records are in
# the US" is true of many widespread birds. A near-endemic must also have a small range.
NEAR_MAX_RANGE = 150
# 0.25 degree squares (about 27 km) holding 95 % of the records, anywhere in the world. No tier
# above 20: by 100 squares the count mostly measures how few birders a region has (it marked
# 93 Mexican species, Rivoli's Hummingbird among them).
RANGE_TIERS = ((5, "tiny"), (20, "small"))
# a small range only counts here if this is part of it, not where a vagrant turned up
RANGE_MIN_SHARE = 0.05
# Share of a species' records in this country that eBird marks as an introduced population.
# Past this the bird is here because people brought it: no marker, however few squares
# it occupies (an escaped cockatoo is not a small-range bird).
INTRODUCED_SHARE = 0.5


def place_name(raw: Optional[str]) -> Optional[str]:
    # A locality name as people wrote it. Names that hold quotes arrive from the source data
    # still CSV-quoted (wrapped in quotes, inner quotes doubled); undo that.
    if raw and len(raw) > 1 and raw.startswith('"') and raw.endswith('"'):
        return raw[1:-1].replace('""', '"')
    return raw


def endemism(
    region: str,
    range_cells: Optional[int],
    region_share: Optional[float],
    country_share: Optional[float],
    exotic_share: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """How special a species is to this region, or None for an ordinary bird (or no data).

    Two independent things, because a bird can be either without the other:
      level  "endemic"  >= 99 % of its records worldwide are in `place` (the region itself for
                        a state, else its country); "near" >= 90 % in the country AND a small
                        range; else None
      range  "tiny" / "small" by how few 0.25 degree squares hold 95 % of its
             records, ignoring borders - a bird of one mountain range astride a state or
             national line is "tiny" even though it is endemic to neither side
    """
    if range_cells is None or country_share is None:
        return None
    if (exotic_share or 0) >= INTRODUCED_SHARE:
        return None  # introduced here
    country = region.split("-")[0]
    level = place = None
    if "-" in region and (region_share or 0) >= ENDEMIC_SHARE:
        level, place = "endemic", region
    elif country_share >= ENDEMIC_SHARE:
        level, place = "endemic", country
    elif country_share >= NEAR_SHARE and range_cells <= NEAR_MAX_RANGE:
        level, place = "near", country
    tier = None
    if country_share >= RANGE_MIN_SHARE:
        tier = next((name for limit, name in RANGE_TIERS if range_cells <= limit), None)
    if level is None and tier is None:
        return None
    return {
        "level": level,
        "place": place,
        "range": tier,
        "range_cells": int(range_cells),
        "country_share": round(float(country_share), 3),
    }


# locate(): how many squares away from a surveyed one a point may be and still count as covered
# (5 squares of 0.02 degrees is about 11 km). Wide on purpose: in thinly birded country the
# surveyed squares are far apart, and "no data here" flickering on and off while the map is
# dragged across one region is worse than claiming a strip just outside a border.
LOCATE_REACH = 5
# A map looking at a whole country needs more: across thinly birded country (northern Mexico)
# surveyed squares are tens of km apart, and from that far out "near what the map shows" is a
# much bigger distance. The caller says how far it is willing to look; it is rounded up to one
# of these (in squares, up to about 165 km) so that answers stay cacheable.
LOCATE_REACHES = (5, 15, 40, 75)
KM_PER_DEG = 111.0
# A region's bbox holds 99 % of its checklists, not its border: look this far outside it too.
LOCATE_PAD_DEG = 1.0

# How many base squares on a side one returned square may cover: 1 is the data as built, the
# others are for a map zoomed out too far to show 2 km squares.
SCALES = (1, 5, 25)


def support(n: int, obs_eff: float) -> str:
    if n >= STRONG_N and obs_eff >= STRONG_OBS:
        return "strong"
    if n >= SOME_N and obs_eff >= SOME_OBS:
        return "some"
    return "thin"


def window(month: int) -> List[int]:
    """The calendar months pooled into `month` (0 = all twelve)."""
    if month == 0:
        return list(range(1, 13))
    return [(month + 10) % 12 + 1, month, month % 12 + 1]


class SpeciesMap:
    """The four tables behind one DuckDB connection, reopened when the files change."""

    def __init__(self, directory: Optional[str] = None):
        self.dir = (
            directory
            or os.environ.get("SPECIES_MAP_DIR")
            or os.environ.get("BIG_DAYS_DIR", "/var/data/big-days")
        )
        self._con: Optional[duckdb.DuckDBPyConnection] = None
        self._lock = threading.Lock()
        self._mtimes: tuple = ()
        self.meta: Dict[str, Any] = {"ready": False}
        # a widespread species in a large region is tens of thousands of cells: keep few
        self._cells = lru_cache(maxsize=48)(self._cells_uncached)
        self._species = lru_cache(maxsize=64)(self._species_uncached)
        self._hotspots = lru_cache(maxsize=32)(self._hotspots_uncached)
        self._locate = lru_cache(maxsize=4096)(self._locate_uncached)
        self.has_hotspots = False
        self._split = False  # the one-directory-per-region layout
        self._hot_regions: frozenset = frozenset()

    # --- loading ------------------------------------------------------------------------
    def paths(self) -> Dict[str, str]:
        return {f: os.path.join(self.dir, f"species_map_{f}.parquet") for f in FILES}

    def _split_dir(self) -> str:
        return os.path.join(self.dir, "species_map")

    def _t(self, table: str, region: str) -> str:
        """What to select `table` from for `region`. Callers have checked `region` against
        the loaded regions, so it is safe to put in a path."""
        if not self._split:
            return table
        path = os.path.join(self._split_dir(), region, f"{table}.parquet")
        return f"read_parquet('{path}')"

    def _has_hot(self, region: str) -> bool:
        return region in self._hot_regions if self._split else self.has_hotspots

    def _reload_split(self, index: str) -> bool:
        mtimes = ("split", os.path.getmtime(index))
        if self._con is not None and mtimes == self._mtimes:
            return True
        con = duckdb.connect()
        con.execute("SET memory_limit='256MB'; SET threads=2;")
        con.execute(f"CREATE TABLE regions AS SELECT * FROM read_parquet('{index}')")
        regions = self._regions_meta(con)
        hot = frozenset(
            r["code"]
            for r in regions
            if all(
                os.path.exists(
                    os.path.join(self._split_dir(), r["code"], f"{f}.parquet")
                )
                for f in HOTSPOT_FILES
            )
        )
        self._install(con, mtimes, regions, bool(hot), split=True, hot_regions=hot)
        return True

    def reload_if_changed(self) -> bool:
        """(Re)open the files if they appeared or changed. Returns whether data is ready."""
        index = os.path.join(self._split_dir(), "regions.parquet")
        if os.path.exists(index):
            return self._reload_split(index)
        paths = self.paths()
        if not all(os.path.exists(p) for p in paths.values()):
            return self._con is not None
        # the hotspot pair is part of what "changed" means: it can arrive after the others
        mtimes = tuple(os.path.getmtime(p) for p in paths.values()) + self._hot_mtimes()
        if self._con is not None and mtimes == self._mtimes:
            return True
        con = duckdb.connect()
        con.execute("SET memory_limit='256MB'; SET threads=2;")
        for name, path in paths.items():
            kind = "TABLE" if name in IN_MEMORY else "VIEW"
            con.execute(f"CREATE {kind} {name} AS SELECT * FROM read_parquet('{path}')")
        hot = {
            f: os.path.join(self.dir, f"species_map_{f}.parquet") for f in HOTSPOT_FILES
        }
        has_hotspots = all(os.path.exists(p) for p in hot.values())
        if has_hotspots:
            for name, path in hot.items():
                con.execute(
                    f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')"
                )
        have = {r[0] for r in con.execute("DESCRIBE species").fetchall()}
        for column, kind in ENDEMIC_COLUMNS.items():
            if column not in have:
                con.execute(f"ALTER TABLE species ADD COLUMN {column} {kind}")
        self._install(con, mtimes, self._regions_meta(con), has_hotspots)
        return True

    @staticmethod
    def _regions_meta(con: duckdb.DuckDBPyConnection) -> List[Dict[str, Any]]:
        return [
            {
                "code": r[0],
                "name": r[1],
                "release": r[2],
                "first_year": r[3],
                "last_year": r[4],
                "cell_deg": float(r[5]),
                "min_minutes": r[6],
                "max_minutes": r[7],
                "max_km": r[8],
                "checklists": r[9],
                "observers": r[10],
                "cells": r[11],
                "species": r[12],
                # [west, south, east, north], the order map libraries take
                "bbox": [round(float(r[i]), 4) for i in (15, 13, 16, 14)],
            }
            for r in con.execute(
                "SELECT region, name, release, first_year, last_year, cell_deg, min_minutes, "
                "max_minutes, max_km, checklists, observers, cells, species, south, north, "
                "west, east FROM regions ORDER BY name"
            ).fetchall()
        ]

    def _install(
        self,
        con: duckdb.DuckDBPyConnection,
        mtimes: tuple,
        regions: List[Dict[str, Any]],
        has_hotspots: bool,
        split: bool = False,
        hot_regions: frozenset = frozenset(),
    ) -> None:
        with self._lock:
            old, self._con, self._mtimes = self._con, con, mtimes
            self.has_hotspots = has_hotspots
            self._split, self._hot_regions = split, hot_regions
            self.meta = {
                "ready": True,
                "hotspots": has_hotspots,
                "regions": regions,
                "support": {
                    "strong": {"checklists": STRONG_N, "observers": STRONG_OBS},
                    "some": {"checklists": SOME_N, "observers": SOME_OBS},
                },
                "source": "eBird Basic Dataset, Cornell Lab of Ornithology",
            }
            self._cells.cache_clear()
            self._species.cache_clear()
            self._hotspots.cache_clear()
            self._locate.cache_clear()
        if old is not None:
            old.close()

    def _hot_mtimes(self) -> tuple:
        paths = [
            os.path.join(self.dir, f"species_map_{f}.parquet") for f in HOTSPOT_FILES
        ]
        if not all(os.path.exists(p) for p in paths):
            return ()
        return tuple(os.path.getmtime(p) for p in paths)

    def hotspots(
        self, region: str, species: str, month: int = 0, period: str = "auto"
    ) -> Dict[str, Any]:
        self._region(region)
        if not SPECIES_RE.match(species or ""):
            raise HTTPException(400, "bad species code")
        if not 0 <= month <= 12:
            raise HTTPException(400, "month must be 0 (all year) or 1-12")
        if period not in ("auto", *PERIODS):
            raise HTTPException(400, "period must be auto, day or night")
        return self._hotspots(region, species, month, period)

    def _hotspots_uncached(
        self, region: str, species: str, month: int, period: str
    ) -> Dict[str, Any]:
        """The hotspots where the species was found, each with its own share of outings.

        The same numbers and the same support rule as a square, over the standard outings filed
        AT the hotspot. Hotspots where it was never found are left out: the squares already say
        where it is absent, and a country has thousands of them.
        """
        sp = self._query(
            f"SELECT period FROM {self._t('species', region)} WHERE region = ? AND species_code = ?",
            [region, species],
        )
        if not sp:
            raise HTTPException(404, f"{species} is not mapped in {region}")
        used = sp[0][0] if period == "auto" else period
        out: List[Dict[str, Any]] = []
        if self._has_hot(region):
            rows = self._query(
                "SELECT h.locality_id, h.name, h.lat, h.lon, h.n, o.k, h.observers, h.obs_eff, "
                f"o.obs_det FROM (SELECT locality_id, k, obs_det FROM {self._t('hot_obs', region)} WHERE region = ? "
                f"AND species_code = ? AND period = ? AND month = ?) o JOIN {self._t('hot', region)} h "
                "USING (locality_id) WHERE h.region = ? AND h.period = ? AND h.month = ?",
                [region, species, used, month, region, used, month],
            )
            for hid, name, lat, lon, n, k, observers, obs_eff, obs_det in rows:
                low, high = wilson(k, n)
                out.append(
                    {
                        "id": hid,
                        "name": place_name(name),
                        "lat": float(lat),
                        "lon": float(lon),
                        "checklists": int(n),
                        "found": int(k),
                        "frequency": round(k / n, 4),
                        "low": round(low, 4),
                        "high": round(high, 4),
                        "observers": int(observers),
                        "observers_effective": round(float(obs_eff), 1),
                        "observers_found": int(obs_det),
                        "support": support(n, obs_eff),
                    }
                )
            out.sort(
                key=lambda h: (
                    h["support"] == "thin",
                    -h["low"],
                    -h["checklists"],
                    h["id"],
                )
            )
            rank = 0
            for h in out:
                if h["support"] != "thin":
                    rank += 1
                    h["rank"] = rank
        return {
            "region": region,
            "species": species,
            "period": used,
            "month": month,
            "available": self._has_hot(region),
            "hotspots": out,
        }

    def _query(self, sql: str, params: Optional[list] = None) -> List[tuple]:
        if self._con is None and not self.reload_if_changed():
            raise HTTPException(503, "species map tables are not available yet")
        assert self._con is not None
        # cursors make concurrent requests safe on one connection
        try:
            return self._con.cursor().execute(sql, params or []).fetchall()
        except duckdb.IOException:
            # a region in the index whose files are not (or not yet) all in place
            raise HTTPException(503, "species map tables are being updated")

    def _region(self, code: str) -> Dict[str, Any]:
        if not REGION_RE.match(code or ""):
            raise HTTPException(400, "bad region code")
        self._query("SELECT 1")  # 503 before 404 when nothing is loaded
        for r in self.meta.get("regions", []):
            if r["code"] == code:
                return r
        raise HTTPException(404, f"no species map for region {code}")

    # --- endpoints ----------------------------------------------------------------------
    def locate(self, lat: float, lon: float, reach_km: float = 0) -> Dict[str, Any]:
        """Which mapped region a point is in, so a map can follow where it is looking.

        There are no borders here, only surveyed squares, so "in" means: the region owning the
        nearest surveyed square within reach of the point. `region` is None where nothing is
        mapped (the sea, or a region not built yet). `area` is that square's county.

        `reach_km` is how far the caller will look (a zoomed-out map passes more); the default
        is LOCATE_REACH squares.
        """
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise HTTPException(400, "bad coordinates")
        if not 0 <= reach_km <= 1000:
            raise HTTPException(400, "bad reach")
        self._query("SELECT 1")  # 503 when nothing is loaded
        # answers are per 0.01 degree (about 1 km), which is also what makes them cacheable
        return self._locate(round(lat, 2), round(lon, 2), reach_km)

    def _locate_uncached(
        self, lat: float, lon: float, reach_km: float
    ) -> Dict[str, Any]:
        best: Optional[tuple] = None
        for r in self.meta.get("regions", []):
            west, south, east, north = r["bbox"]
            if not (
                south - LOCATE_PAD_DEG <= lat <= north + LOCATE_PAD_DEG
                and west - LOCATE_PAD_DEG <= lon <= east + LOCATE_PAD_DEG
            ):
                continue
            cy, cx = math.floor(lat / r["cell_deg"]), math.floor(lon / r["cell_deg"])
            wanted = reach_km / (KM_PER_DEG * r["cell_deg"])
            reach = next((n for n in LOCATE_REACHES if n >= wanted), LOCATE_REACHES[-1])
            rows = self._query(
                "SELECT (cy - ?) * (cy - ?) + (cx - ?) * (cx - ?) AS d, n, county "
                f"FROM {self._t('cells', r['code'])} WHERE region = ? AND period = 'day' "
                "AND month = 0 AND cy BETWEEN ? AND ? AND cx BETWEEN ? AND ? "
                "ORDER BY d, n DESC LIMIT 1",
                [
                    cy,
                    cy,
                    cx,
                    cx,
                    r["code"],
                    cy - reach,
                    cy + reach,
                    cx - reach,
                    cx + reach,
                ],
            )
            if rows:
                d, n, county = rows[0]
                # nearest square wins; between regions equally near, the better surveyed one
                candidate = (d, -n, r["code"], r["name"], county)
                if best is None or candidate < best:
                    best = candidate
        if best is None:
            return {"region": None, "name": None, "area": None}
        return {"region": best[2], "name": best[3], "area": best[4]}

    def species(self, region: str) -> Dict[str, Any]:
        self._region(region)
        return self._species(region)

    def _species_uncached(self, region: str) -> Dict[str, Any]:
        rows = self._query(
            "SELECT species_code, common_name, scientific_name, family, period, "
            "k_day, n_day, cells_day, k_night, n_night, cells_night, "
            "range_cells, region_share, country_share, exotic_share "
            f"FROM {self._t('species', region)} WHERE region = ? ORDER BY taxon_order",
            [region],
        )
        out = []
        for (
            code,
            name,
            sci,
            family,
            period,
            kd,
            nd,
            cd,
            kn,
            nn,
            cn,
            rc,
            rs,
            cs,
            xs,
        ) in rows:
            k, n, cells = (kn, nn, cn) if period == "night" else (kd, nd, cd)
            k, n = float(k or 0), float(n or 0)
            out.append(
                {
                    "code": code,
                    "name": name,
                    "scientific_name": sci,
                    "family": family,
                    "period": period,
                    # share of the region's standard checklists (in that period) reporting it
                    "frequency": round(k / n, 4) if n else 0.0,
                    "checklists": int(k),
                    "cells": int(cells),
                    "periods": [
                        p for p, kk in (("day", kd), ("night", kn)) if kk and kk > 0
                    ],
                    "endemic": endemism(region, rc, rs, cs, xs),
                }
            )
        return {"region": region, "species": out}

    def cells(
        self,
        region: str,
        species: str,
        month: int = 0,
        period: str = "auto",
        scale: int = 1,
    ) -> Dict[str, Any]:
        reg = self._region(region)
        if not SPECIES_RE.match(species or ""):
            raise HTTPException(400, "bad species code")
        if not 0 <= month <= 12:
            raise HTTPException(400, "month must be 0 (all year) or 1-12")
        if period not in ("auto", *PERIODS):
            raise HTTPException(400, "period must be auto, day or night")
        if scale not in SCALES:
            raise HTTPException(400, f"scale must be one of {list(SCALES)}")
        return self._cells(region, species, month, period, reg["cell_deg"], scale)

    def _cells_uncached(
        self,
        region: str,
        species: str,
        month: int,
        period: str,
        base_deg: float,
        scale: int = 1,
    ) -> Dict[str, Any]:
        cell_deg = round(base_deg * scale, 6)
        sp = self._query(
            "SELECT species_code, common_name, scientific_name, family, period, "
            "range_cells, region_share, country_share, exotic_share "
            f"FROM {self._t('species', region)} WHERE region = ? AND species_code = ?",
            [region, species],
        )
        if not sp:
            raise HTTPException(404, f"{species} is not mapped in {region}")
        code, name, sci, family, default_period, rc, rs, cs, xs = sp[0]
        used = default_period if period == "auto" else period

        rows = self._query(
            # With scale > 1 the squares are summed into blocks of scale x scale. Checklists and
            # detections add up exactly, and every square's checklists are in the sum whether or
            # not it would be shown on its own. Distinct observers do not add: the block gets
            # its best-covered square's figures, a floor. Its name is its busiest hotspot's.
            "SELECT CAST(floor(c.cy / ?) AS INTEGER) AS gy, CAST(floor(c.cx / ?) AS INTEGER) AS gx, "
            "sum(c.n), sum(coalesce(o.k, 0)), max(c.observers), max(c.obs_eff), "
            "max(coalesce(o.obs_det, 0)), arg_max(c.hotspot, c.n), arg_max(c.hotspot_id, c.n), "
            "sum(c.hotspots), arg_max(c.county, c.n), count(*), "
            "count(*) FILTER (WHERE coalesce(o.k, 0) > 0) "
            f"FROM {self._t('cells', region)} c LEFT JOIN (SELECT cy, cx, k, obs_det FROM {self._t('obs', region)} WHERE region = ? "
            "AND species_code = ? AND period = ? AND month = ?) o USING (cy, cx) "
            "WHERE c.region = ? AND c.period = ? AND c.month = ? GROUP BY 1, 2",
            [scale, scale, region, species, used, month, region, used, month],
        )
        cells = []
        total_n = total_k = 0
        for (
            cy,
            cx,
            n,
            k,
            observers,
            obs_eff,
            obs_det,
            hotspot,
            hid,
            hotspots,
            county,
            squares,
            squares_found,
        ) in rows:
            total_n += n
            total_k += k
            tier = support(n, obs_eff)
            if k == 0 and tier != "strong":
                continue  # never found, but not looked at enough to call that an absence
            low, high = wilson(k, n)
            cells.append(
                {
                    # south-west corner; the cell spans cell_deg in both directions
                    "lat": round(cy * cell_deg, 6),
                    "lon": round(cx * cell_deg, 6),
                    "checklists": int(n),
                    "found": int(k),
                    "frequency": round(k / n, 4),
                    "low": round(low, 4),
                    "high": round(high, 4),
                    "observers": int(observers),
                    "observers_effective": round(float(obs_eff), 1),
                    "observers_found": int(obs_det),
                    "support": tier,
                    "name": place_name(hotspot),
                    "hotspot_id": hid,
                    "hotspots": int(hotspots or 0),
                    "area": county,
                    # how many base squares are in this one, and in how many the bird was found
                    "squares": int(squares),
                    "squares_found": int(squares_found),
                }
            )
        cells.sort(
            key=lambda c: (
                c["found"] == 0,
                c["support"] == "thin",
                -c["low"],
                -c["checklists"],
                # exact ties: a fixed order, whatever order the rows were stored in
                c["lat"],
                c["lon"],
            )
        )
        rank = 0
        for c in cells:
            if c["found"] and c["support"] != "thin":
                rank += 1
                c["rank"] = rank

        # Region-wide frequency in each month's window: when is it here at all?
        season = {
            m: (n, k)
            for m, n, k in self._query(
                "SELECT c.month, c.n, coalesce(o.k, 0) FROM "
                f"(SELECT month, sum(n) AS n FROM {self._t('cells', region)} WHERE region = ? AND period = ? "
                f"AND month > 0 GROUP BY 1) c LEFT JOIN (SELECT month, sum(k) AS k FROM {self._t('obs', region)} "
                "WHERE region = ? AND species_code = ? AND period = ? AND month > 0 "
                "GROUP BY 1) o USING (month)",
                [region, used, region, species, used],
            )
        }
        return {
            "region": region,
            "species": {
                "code": code,
                "name": name,
                "scientific_name": sci,
                "family": family,
                "period": default_period,
                "endemic": endemism(region, rc, rs, cs, xs),
            },
            "period": used,
            "month": month,
            "months": window(month),
            "cell_deg": cell_deg,
            "scale": scale,
            "totals": {
                "checklists": int(total_n),
                "found": int(total_k),
                "frequency": round(total_k / total_n, 4) if total_n else 0.0,
                "cells_found": sum(1 for c in cells if c["found"]),
                "cells_ranked": rank,
            },
            "season": [
                {
                    "month": m,
                    "label": MONTHS[m - 1],
                    "checklists": int(season.get(m, (0, 0))[0]),
                    "frequency": (
                        round(season[m][1] / season[m][0], 4)
                        if season.get(m, (0, 0))[0]
                        else None
                    ),
                }
                for m in range(1, 13)
            ],
            "cells": cells,
        }


species_map = SpeciesMap()
