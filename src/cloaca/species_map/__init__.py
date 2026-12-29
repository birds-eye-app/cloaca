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

  species_map/areas.parquet             optional: every state and county inside those regions
                                        (region, level, area code, name, parent, outings, frame)

COUNTRY, STATE, COUNTY. The `region` of a request is any of the three (see Scope). A region in
the index is one set of files: a big country is mapped as one region per state, a small one
whole. So a country may be the sum of its regions, and a county (or a state of a small country)
is a filter on the squares of one. The numbers are the same shares of outings at every level,
except that distinct observers do not add up across regions and are left out for a country.

A WHOLE COUNTRY CAN BE TOO MUCH. American Robin is in 300,000 squares of the United States. A
response holds at most MAX_SQUARES; past that the squares asked for are summed into the next
bigger size (`scale` in the response says which), with the best 2 km squares of the whole
selection beside them in `top`. A map zoomed in asks again with `bounds` for the small squares
of the part it shows.

A TRUE PERCENTAGE CAN STILL MISLEAD, so three things are said beside it, only where they apply
and never by changing the number (see experience(), rarity() and _hotspots_uncached()):

  * a bird that experienced or accompanied birders find much more often than newcomers do
  * a hotspot whose reports are all old, or were mostly made by one birder
  * a bird that hardly ever turns up in the region at all, however many people went to see it

They need columns that older tables do not have; without them they are simply left out.

Fixed, parameterised queries only; codes are regex-checked. The files may be absent (new
deployment, or a release not built yet): every endpoint answers 503 until they appear, and the
loader re-checks on cloaca's periodic timer so new files are picked up without a restart.
"""

import math
import os
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from functools import lru_cache
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import duckdb
from fastapi import HTTPException

# a country ("PR"), a state / province ("US-NY") or a county ("US-NY-061")
REGION_RE = re.compile(r"^[A-Z]{2}(-[A-Z0-9]{1,3}){0,2}$")
# The two small tables are held in memory. `cells` and `obs` grow with every region (one US
# state is ~30x Puerto Rico), so they are queried in place: both files are sorted by region and
# then by the columns the queries filter on, and DuckDB skips the row groups that cannot match.
IN_MEMORY = ("regions", "species")
HOTSPOT_RE = re.compile(r"^L\d{1,12}$")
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


# --- experience -------------------------------------------------------------------------
# The tables compare outings alike in place, month, time of day and length: ones with an
# experienced birder along against newcomers on their own. Nearly every bird is found more
# often by the first (about twice, in New York), so only a gap well past that means "this one is
# hard to find", and only when it is not chance: the low end of its 99 % interval counts too.
# On New York's odd and even years apart, 94 % of the birds that passed on one half had a gap of
# 2 or more on the other.
GAP_RATIO = 2.5
GAP_LOW = 1.5
GAP_BIRDERS = 10
# A region too thinly birded to say takes the country's answer, unless its own figures already
# rule out a gap this big.
GAP_RULED_OUT = 2.0
EXPERIENCE_COLUMNS = (
    "gap_ratio",
    "gap_low",
    "gap_birders",
    "country_gap_ratio",
    "country_gap_low",
    "country_gap_birders",
)


def experience(
    region: str,
    ratio: Optional[float],
    low: Optional[float],
    birders: Optional[int],
    country_ratio: Optional[float] = None,
    country_low: Optional[float] = None,
    country_birders: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """{"ratio", "place"} for a bird that takes experience (or a guide) to find, else None."""

    def clear(r: Optional[float], lo: Optional[float], n: Optional[int]) -> bool:
        return (
            (r or 0) >= GAP_RATIO and (lo or 0) >= GAP_LOW and (n or 0) >= GAP_BIRDERS
        )

    if clear(ratio, low, birders):
        return {"ratio": round(float(ratio or 0), 1), "place": region}
    # the interval is symmetric around the ratio on a log scale
    high = ratio * ratio / low if ratio and low else math.inf
    if high >= GAP_RULED_OUT and clear(country_ratio, country_low, country_birders):
        return {
            "ratio": round(float(country_ratio or 0), 1),
            "place": region.split("-")[0],
        }
    return None


# A hotspot has too few newcomers' outings to speak for itself, so its own share is split by the
# bird's usual gap first, and what each group did there then counts for more the more of it there is.
GAP_PRIOR_OUTINGS = 30
GAP_MIN_FOUND = 8
GAP_MIN_SHOWN = 2.0


def by_experience(
    ratio: float, n: int, k: int, n_new: int, k_new: int, n_exp: int, k_exp: int
) -> Optional[Dict[str, float]]:
    """About how often a newcomer alone, and an experienced or accompanied birder, find a bird
    at one hotspot; None where there is too little to say, or little difference."""
    if k < GAP_MIN_FOUND or n < STRONG_N:
        return None
    # outings that are neither (a middling birder, a group of strangers) are put halfway
    other = n - n_new - n_exp
    base = k / (n_new + other * math.sqrt(ratio) + n_exp * ratio)
    prior = GAP_PRIOR_OUTINGS
    new = (k_new + prior * base) / (n_new + prior)
    exp = (k_exp + prior * min(1.0, base * ratio)) / (n_exp + prior)
    if exp < GAP_MIN_SHOWN * new:
        return None
    return {"new": round(new, 4), "experienced": round(exp, 4)}


# --- rarity -----------------------------------------------------------------------------
# Years, not reports: a Rufous Hummingbird that stayed a winter in a city park is on hundreds of
# checklists. Any approved record counts here, not only standard outings.
RARE_YEARS = 2
# in a region with few outings, "seen in two years out of eight" describes the birders
RARE_MIN_CHECKLISTS = 5_000


def rarity(
    years: Optional[int], first_year: int, last_year: int, checklists: int
) -> Optional[Dict[str, Any]]:
    """For a bird recorded in at most RARE_YEARS of the years covered. `years` has a bit per
    year, the lowest for `first_year`."""
    covered = last_year - first_year + 1
    if not years or checklists < RARE_MIN_CHECKLISTS or covered < 3 * RARE_YEARS:
        return None
    seen = [first_year + i for i in range(covered) if years >> i & 1]
    if not seen or len(seen) > RARE_YEARS:
        return None
    return {"years": seen, "of": covered, "first_year": first_year}


# --- old reports ------------------------------------------------------------------------
# A hotspot's reports are called old when there are none in at least this many later seasons,
# on outings enough that this many reports were to be expected at the earlier rate. (If nothing
# had changed, none at all would happen 1 time in 20.)
OLD_SEASONS = 2
OLD_EXPECTED = 3.0
# One birder made at least this share of the reports, of at least this many.
ONE_BIRDER_SHARE = 0.5
ONE_BIRDER_FOUND = 5


def is_old(k: int, n: int, n_since: int, seasons_since: int) -> bool:
    before = n - n_since
    return (
        seasons_since >= OLD_SEASONS
        and before > 0
        and n_since * k / before >= OLD_EXPECTED
    )


# People stop going to see a stray once it has left, so its hotspot never gets the later outings
# that is_old() asks for: in the winter of 2023-24, 164 of 211 outings at one in the Bronx reported
# a MacGillivray's Warbler, and no later winter has any outings there. A bird found on under this share of its region's outings is taken
# to have moved on once it goes unreported for OLD_SEASONS whole seasons, visited or not. Not so
# a bird that is regular around there: an unvisited hotspot most likely still has it.
STRAY_SHARE = 0.005


def last_whole_season(month: int, release: str) -> Optional[int]:
    """The latest season of a month's window that the data covers to its end. "relNov-2026" has
    all of Sep-Nov 2026, but only the first month of Nov-Jan 2026-27."""
    match = re.match(r"^rel([A-Z][a-z]{2})-(\d{4})$", release or "")
    if not match or match[1] not in MONTHS:
        return None
    end, year = MONTHS.index(match[1]) + 1, int(match[2])
    if month == 12:  # ends in January of the year after
        return year - 1
    return year if end >= (month + 1 if month else 12) else year - 1


def moved_on(last_season: int, whole: Optional[int], share: Optional[float]) -> bool:
    """`share`: of the region's outings, all year, that report the species."""
    return (
        whole is not None
        and share is not None
        and share < STRAY_SHARE
        and whole - last_season >= OLD_SEASONS
    )


def season_name(month: int, year: int) -> str:
    """The season a year stands for in a month's three-month window: "2022–23" for the two
    windows that run over New Year."""
    if month == 12:
        return f"{year}–{(year + 1) % 100:02d}"
    if month == 1:
        return f"{year - 1}–{year % 100:02d}"
    return str(year)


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


# Most squares in one response (about 1 MB zipped), and most pins. All of New York fits; only
# California, Ontario, Texas and the bigger countries go past it, for their common species.
MAX_SQUARES = 25_000
MAX_PINS = 20_000
TOP_SQUARES = 25
# A part of the map asked for with `bounds` is widened to whole blocks of this many squares (of
# the size asked for), so that a map being dragged around keeps asking for the same few parts.
BOUNDS_BLOCK = 50
# likely(): this many hotspots at most (the ones with the most outings), each with at least this many
# outings, and only birds seen there at least twice and on this share of them. A few hundred
# hotspots with a hundred birds each is about 100 kB zipped.
MAX_LIKELY_HOTSPOTS = 300
LIKELY_MIN_OUTINGS = SOME_N
LIKELY_MIN_FOUND = 2
LIKELY_MIN_SHARE = 0.02
# busiest(): this many hotspots at most, each with at least this many outings, and the birds
# counted there: those on at least this share of them. The share decides how fair the count is to
# a quiet place. Taking 10 outings at random from well-birded hotspots (New York, Oaxaca, Mexico
# City), a count of birds on 1 % of outings comes to about 63 % of what all their outings give,
# because more birding finds more birds; at 5 % it comes to about 100 %, and never drifts by more
# than a quarter either way from there up. Below 10 outings it still falls short by about a fifth.
MAX_BUSIEST_HOTSPOTS = 1000
BUSIEST_MIN_OUTINGS = SOME_N
COMMON_SHARE = 0.05
# How many squares / pins the answers kept in memory may hold together: a common species in a
# large region is tens of thousands, a rare one a handful, so counting answers says little.
CACHED_SQUARES = 120_000
CACHED_PINS = 60_000
# A country is framed without its far-off corners: up to this share of its outings may be left
# out, a region at a time, where that takes at least a fifth off the area. Hawaii and Alaska are
# 1 % of the United States' outings and would move the middle of the map to Canada.
FRAME_LEAVES_OUT = 0.03
FRAME_SAVES = 0.2

# The lower end of the Wilson interval (see wilson()) of k / n, for ordering inside a query.
LOW_SQL = (
    f"((k / n + {Z * Z / 2} / n - {Z} * sqrt((k / n * (1 - k / n) + {Z * Z / 4} / n) / n))"
    f" / (1 + {Z * Z} / n))"
)

Bounds = Tuple[float, float, float, float]  # west, south, east, north


def smallest_frame(spans: Iterable[Tuple[float, float]]) -> Tuple[float, float]:
    """The narrowest (west, east) around all the spans of longitude. One that crosses the date
    line has an east above 180, which is how map libraries take it."""
    merged: List[List[float]] = []
    for west, east in sorted(spans):
        if merged and west <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], east)
        else:
            merged.append([west, east])
    # leave out the widest gap between neighbours, going all the way round
    gaps = [
        (merged[(i + 1) % len(merged)][0] - m[1]) % 360 for i, m in enumerate(merged)
    ]
    i = gaps.index(max(gaps))
    west, east = merged[(i + 1) % len(merged)][0], merged[i][1]
    return (west, east if east >= west else east + 360)


def frame_around(regions: List[Dict[str, Any]]) -> Bounds:
    """[west, south, east, north] of a country, from the frames of its regions."""

    def around(parts: List[Dict[str, Any]]) -> Bounds:
        west, east = smallest_frame((r["bbox"][0], r["bbox"][2]) for r in parts)
        south = min(r["bbox"][1] for r in parts)
        return (west, south, east, max(r["bbox"][3] for r in parts))

    def area(frame: Bounds) -> float:
        return (frame[2] - frame[0]) * (frame[3] - frame[1])

    kept, frame = list(regions), around(regions)
    spare = FRAME_LEAVES_OUT * sum(r["checklists"] for r in regions)
    while len(kept) > 1:
        options = []
        for r in kept:
            if r["checklists"] <= spare:
                rest = [k for k in kept if k is not r]
                options.append((area(around(rest)), r["code"], r, rest))
        if not options:
            break
        smaller, _, left_out, rest = min(options, key=lambda o: o[:2])
        if smaller > (1 - FRAME_SAVES) * area(frame):
            break
        kept, frame, spare = rest, around(rest), spare - left_out["checklists"]
    return frame


@dataclass(frozen=True)
class Scope:
    """What a request's `region` stands for: a mapped region, a country that is mapped as
    several of them, or a state or county inside one."""

    code: str
    name: str
    country: str
    country_name: Optional[str]
    cell_deg: float
    cells: int  # surveyed squares in those regions
    regions: Tuple[str, ...]  # the mapped regions whose files hold it
    column: Optional[str] = (
        None  # the column that picks it out of its region, if a part
    )
    names: Dict[str, str] = field(default_factory=dict, compare=False)


class SizedCache:
    """Keeps the most recently used answers while their sizes add up to at most `budget`."""

    def __init__(self, budget: int, size: Callable[[Any], int]):
        self.budget, self.size = budget, size
        self._kept: "OrderedDict[tuple, Any]" = OrderedDict()
        self._total = 0
        self._lock = threading.Lock()

    def get(self, key: tuple, make: Callable[[], Any]) -> Any:
        with self._lock:
            if key in self._kept:
                self._kept.move_to_end(key)
                return self._kept[key]
        value = make()
        with self._lock:
            if key not in self._kept:
                self._kept[key] = value
                self._total += self.size(value)
            while self._total > self.budget and len(self._kept) > 1:
                _, old = self._kept.popitem(last=False)
                self._total -= self.size(old)
        return value

    def clear(self) -> None:
        with self._lock:
            self._kept.clear()
            self._total = 0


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
        # one row costs what a square does, so the empty answers count a little too
        self._cells = SizedCache(CACHED_SQUARES, lambda r: 100 + len(r["cells"]))
        self._species = lru_cache(maxsize=64)(self._species_uncached)
        self._hotspots = SizedCache(CACHED_PINS, self._pins)
        self._locate = lru_cache(maxsize=4096)(self._locate_uncached)
        self._extents = lru_cache(maxsize=32)(self._extents_uncached)
        self.has_hotspots = False
        self._split = False  # the one-directory-per-region layout
        self._hot_regions: frozenset = frozenset()
        self._scopes: Dict[str, Scope] = {}
        self._has_areas = False  # the squares carry state and county codes
        self._has_who = False  # the tables say who found a bird, and when

    # --- loading ------------------------------------------------------------------------
    @staticmethod
    def _pins(answer: Dict[str, Any]) -> int:
        """How much an answer about hotspots weighs in the cache; a bird at a hotspot is a
        fraction of a pin where it is just a pair of numbers."""
        pins = answer.get("hotspots", answer.get("birds", []))
        return 100 + len(pins) + sum(len(h.get("birds", ())) for h in pins) // 4

    def paths(self) -> Dict[str, str]:
        return {f: os.path.join(self.dir, f"species_map_{f}.parquet") for f in FILES}

    def _split_dir(self) -> str:
        return os.path.join(self.dir, "species_map")

    def _from(self, table: str, scope: Scope) -> Tuple[str, List[Any]]:
        """`table WHERE <the rows of this scope>` and its parameters. The regions of a scope
        come from the loaded index, so they are safe to put in a path."""
        if self._split:
            paths = ", ".join(
                "'" + os.path.join(self._split_dir(), r, f"{table}.parquet") + "'"
                for r in scope.regions
            )
            sql, params = f"read_parquet([{paths}]) WHERE true", []
        else:
            sql, params = f"{table} WHERE region = ?", [scope.regions[0]]
        # what a species did is stored per square or hotspot, which is what knows its county
        if scope.column and table in ("cells", "hot"):
            sql, params = f"{sql} AND {scope.column} = ?", [*params, scope.code]
        return sql, params

    def _has_hot(self, scope: Scope) -> bool:
        if self._split:
            return all(r in self._hot_regions for r in scope.regions)
        return self.has_hotspots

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
        areas = os.path.join(self._split_dir(), "areas.parquet")
        if os.path.exists(areas):
            con.execute(f"CREATE TABLE areas AS SELECT * FROM read_parquet('{areas}')")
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
        # an index built before countries were mapped by state does not name the country
        have = {r[0] for r in con.execute("DESCRIBE regions").fetchall()}
        country = (
            "country, country_name"
            if {"country", "country_name"} <= have
            else "split_part(region, '-', 1), NULL"
        )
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
                "country": r[17],
                "country_name": r[18],
            }
            for r in con.execute(
                "SELECT region, name, release, first_year, last_year, cell_deg, min_minutes, "
                "max_minutes, max_km, checklists, observers, cells, species, south, north, "
                f"west, east, {country} FROM regions ORDER BY name, region"
            ).fetchall()
        ]

    @staticmethod
    def _countries(regions: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """The countries mapped as several regions, each as the sum of them."""
        by: Dict[str, List[Dict[str, Any]]] = {}
        for r in regions:
            by.setdefault(r["country"], []).append(r)
        out = []
        for code, parts in by.items():
            if len(parts) < 2:
                continue
            total = sum(r["checklists"] for r in parts)
            frame = frame_around(parts)
            out.append(
                {
                    **parts[0],
                    "code": code,
                    "name": parts[0]["country_name"] or code,
                    "checklists": total,
                    "cells": sum(r["cells"] for r in parts),
                    # the same people and species are in many of the parts
                    "observers": None,
                    "species": None,
                    "bbox": [round(v, 4) for v in frame],
                }
            )
        return sorted(out, key=lambda c: c["name"])

    @staticmethod
    def _make_scopes(
        regions: List[Dict[str, Any]],
        countries: List[Dict[str, Any]],
        areas: List[tuple],
    ) -> Dict[str, Scope]:
        scopes: Dict[str, Scope] = {}
        names = {r["code"]: r["name"] for r in regions}
        names.update({c["code"]: c["name"] for c in countries})
        names.update(
            {r["country"]: r["country_name"] for r in regions if r["country_name"]}
        )
        by_code = {r["code"]: r for r in regions}

        def add(code: str, name: str, r: Dict[str, Any], parts, column=None):
            country = r["country"]
            scopes[code] = Scope(
                code,
                name,
                country,
                names.get(country),
                r["cell_deg"],
                r["cells"],
                tuple(parts),
                column,
                {code: name, **({country: names[country]} if country in names else {})},
            )

        for region, level, code, name in areas:
            if region in by_code:
                add(code, name, by_code[region], [region], f"{level}_code")
        # a region's own files win over the state of the same code
        for r in regions:
            add(r["code"], r["name"], r, [r["code"]])
        for c in countries:
            parts = [r["code"] for r in regions if r["country"] == c["code"]]
            if c["code"] not in by_code:
                add(c["code"], c["name"], c, parts)
        return scopes

    def _install(
        self,
        con: duckdb.DuckDBPyConnection,
        mtimes: tuple,
        regions: List[Dict[str, Any]],
        has_hotspots: bool,
        split: bool = False,
        hot_regions: frozenset = frozenset(),
    ) -> None:
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        areas = (
            con.execute(
                "SELECT region, level, area, name FROM areas WHERE level IN ('state', 'county')"
            ).fetchall()
            if "areas" in tables
            else []
        )
        countries = self._countries(regions)
        scopes = self._make_scopes(regions, countries, areas)
        has_who = split and self._tables_say_who(con, sorted(hot_regions))
        with self._lock:
            old, self._con, self._mtimes = self._con, con, mtimes
            self._scopes, self._has_areas = scopes, bool(areas)
            self._has_who = has_who
            self.has_hotspots = has_hotspots
            self._split, self._hot_regions = split, hot_regions
            self.meta = {
                "ready": True,
                "hotspots": has_hotspots,
                # there is a /likely and a /hotspot to ask
                "birds": split and bool(hot_regions),
                "regions": regions,
                # countries that are mapped as several regions; the others are in `regions`
                "countries": countries,
                "support": {
                    "strong": {"checklists": STRONG_N, "observers": STRONG_OBS},
                    "some": {"checklists": SOME_N, "observers": SOME_OBS},
                },
                "source": "eBird Basic Dataset, Cornell Lab of Ornithology",
            }
            self._cells.clear()
            self._species.cache_clear()
            self._hotspots.clear()
            self._locate.cache_clear()
            self._extents.cache_clear()
        if old is not None:
            old.close()

    def _tables_say_who(
        self, con: duckdb.DuckDBPyConnection, regions: List[str]
    ) -> bool:
        """Whether the tables have the columns behind experience(), rarity() and is_old(). The
        index is written last and all regions come from one build, so one of them will do."""
        if not regions:
            return False
        want = {
            "species": {*EXPERIENCE_COLUMNS, "region_years", "country_years"},
            "hot": {"n_new", "n_exp"},
            "hot_obs": {"k_top", "k_new", "k_exp", "last_season", "n_since"},
        }
        for table, columns in want.items():
            path = os.path.join(self._split_dir(), regions[0], f"{table}.parquet")
            have = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')")
            if not columns <= {r[0] for r in have.fetchall()}:
                return False
        return True

    def _hot_mtimes(self) -> tuple:
        paths = [
            os.path.join(self.dir, f"species_map_{f}.parquet") for f in HOTSPOT_FILES
        ]
        if not all(os.path.exists(p) for p in paths):
            return ()
        return tuple(os.path.getmtime(p) for p in paths)

    def hotspots(
        self,
        region: str,
        species: str,
        month: int = 0,
        period: str = "auto",
        bounds: Optional[Bounds] = None,
    ) -> Dict[str, Any]:
        scope = self._scope(region)
        self._check(species, month, period)
        snapped = self._snap(bounds, scope.cell_deg)
        return self._hotspots.get(
            (region, species, month, period, snapped),
            lambda: self._hotspots_uncached(scope, species, month, period, snapped),
        )

    def _hotspots_uncached(
        self,
        scope: Scope,
        species: str,
        month: int,
        period: str,
        bounds: Optional[Bounds],
    ) -> Dict[str, Any]:
        """The hotspots where the species was found, each with its own share of outings.

        The same numbers and the same support rule as a square, over the standard outings filed
        AT the hotspot. Hotspots where it was never found are left out: the squares already say
        where it is absent, and a country has thousands of them. Past MAX_PINS the most reliable
        ones are kept.
        """
        sp = self._one_species(scope, species)
        used = sp["period"] if period == "auto" else period
        out: List[Dict[str, Any]] = []
        if self._has_hot(scope):
            part = self._within(scope, bounds)
            hot, hot_params = self._from("hot", part)
            obs, obs_params = self._from("hot_obs", part)
            about, about_params = self._from("species", part)
            inside, inside_params = "", []
            if bounds:
                west, south, east, north = bounds
                across = "OR" if west > east else "AND"
                inside = f"AND lat BETWEEN ? AND ? AND (lon >= ? {across} lon <= ?)"
                inside_params = [south, north, west, east]
            who_h, who_o = "NULL, NULL", "NULL, NULL, NULL, NULL, NULL, NULL"
            if self._has_who:
                who_h = "h.n_new, h.n_exp"
                who_o = (
                    "o.k_top, o.k_new, o.k_exp, o.last_season, o.n_since, "
                    "o.seasons_since"
                )
            rows = self._query(
                "SELECT h.region, s.share, "
                "h.locality_id, h.name, h.lat, h.lon, h.n, o.k, h.observers, h.obs_eff, "
                f"o.obs_det, {who_h}, {who_o} "
                f"FROM (SELECT * FROM {hot} AND period = ? AND month = ? {inside}) h "
                f"JOIN (SELECT * FROM {obs} "
                "AND species_code = ? AND period = ? AND month = ?) o "
                "USING (region, locality_id) "
                f"LEFT JOIN (SELECT region, k_{used} / nullif(n_{used}, 0) AS share "
                f"FROM {about} AND species_code = ?) s USING (region) "
                f"ORDER BY {LOW_SQL} DESC LIMIT {MAX_PINS}",
                [*hot_params, used, month, *inside_params]
                + [*obs_params, species, used, month, *about_params, species],
            )
            whole = self._whole_seasons(month)
            gap = (sp.get("experience") or {}).get("ratio")
            for row in rows:
                region, share, hid, name, lat, lon, n, k, observers, *more = row
                obs_eff, obs_det, *who = more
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
                        **self._who_and_when(
                            month, int(n), int(k), gap, whole[region], share, *who
                        ),
                    }
                )
            # places it has not been reported from for years go below those where it still is
            out.sort(
                key=lambda h: (
                    h["support"] == "thin",
                    "old" in h,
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
            "region": scope.code,
            "species": species,
            "period": used,
            "month": month,
            "bounds": bounds,
            "available": self._has_hot(scope),
            "hotspots": out,
        }

    def _whole_seasons(self, month: int) -> Dict[str, Optional[int]]:
        """last_whole_season() of every mapped region."""
        return {
            r["code"]: last_whole_season(month, r["release"])
            for r in self.meta["regions"]
        }

    @staticmethod
    def _who_and_when(
        month: int,
        n: int,
        k: int,
        gap: Optional[float],
        whole: Optional[int],
        share: Optional[float],
        n_new: Optional[int],
        n_exp: Optional[int],
        k_top: Optional[int],
        k_new: Optional[int],
        k_exp: Optional[int],
        last_season: Optional[int],
        n_since: Optional[int],
        seasons_since: Optional[int],
    ) -> Dict[str, Any]:
        """What to say beside a hotspot's percentage; most have none of these.

        old            its reports all date from before (is_old(), moved_on()): the last season
                       with one, and the outings in later seasons, up to the end of the data.
                       There may have been none.
        one_birder     how many of the reports the same person made
        by_experience  for a bird that takes experience to find: see by_experience()
        """
        out: Dict[str, Any] = {}
        if k_top is None or last_season is None:
            return out
        if is_old(k, n, n_since or 0, seasons_since or 0) or moved_on(
            last_season, whole, share
        ):
            out["old"] = {
                "last": season_name(month, last_season),
                "checklists_since": int(n_since or 0),
                "seasons_since": int(seasons_since or 0),
            }
        if k >= ONE_BIRDER_FOUND and k_top >= ONE_BIRDER_SHARE * k:
            out["one_birder"] = int(k_top)
        if gap and "old" not in out:
            split = by_experience(
                gap, n, k, n_new or 0, k_new or 0, n_exp or 0, k_exp or 0
            )
            if split:
                out["by_experience"] = split
        return out

    def likely(self, bounds: Bounds, month: int = 0) -> Dict[str, Any]:
        """What the busiest hotspots in one part of the map have in a month: every bird with the
        share of outings that report it. Which of them someone still needs is worked out by the
        caller, so that a life list never has to be sent here.

        `hotspots[].birds` holds [index into `species`, outings that found it]; the share is of
        the hotspot's `day` or `night` outings, by the species' `period`. Old reports (is_old,
        moved_on) are left out: they are no reason to go now.
        """
        self._check("any", month, "auto")
        self._query("SELECT 1")  # 503 when nothing is loaded
        # a coarse grid of requests, so that a map being dragged around keeps hitting the cache
        snapped = self._snap(bounds, 0.002)
        assert snapped is not None
        return self._hotspots.get(
            ("likely", month, snapped), lambda: self._likely_uncached(snapped, month)
        )

    def _likely_uncached(self, bounds: Bounds, month: int) -> Dict[str, Any]:
        west, south, east, north = bounds
        inside = f"lat BETWEEN ? AND ? AND (lon >= ? {'OR' if west > east else 'AND'} lon <= ?)"
        found: List[tuple] = []
        for scope in self._regions_in(bounds):
            hot, params = self._from("hot", scope)
            obs, obs_params = self._from("hot_obs", scope)
            found += self._birds_at(
                f"SELECT * FROM {hot} AND month = ? AND {inside}",
                [*params, month, south, north, west, east],
                obs,
                [*obs_params, month],
                "o.k >= ? AND o.k >= ? * h.n",
                [LIKELY_MIN_FOUND, LIKELY_MIN_SHARE],
                busiest=True,
            )
        species: Dict[str, int] = {}
        out_species: List[Dict[str, Any]] = []
        places: Dict[str, Dict[str, Any]] = {}
        for row in found:
            place, bird = self._bird_at(month, row)
            if "old" in bird:
                continue
            code = bird["code"]
            if code not in species:
                species[code] = len(out_species)
                about = ("code", "name", "scientific_name", "period", "endemic")
                marks = ("experience", "rarity")
                out_species.append({k: bird[k] for k in (*about, *marks) if k in bird})
            kept = places.setdefault(place["id"], {**place, "birds": []})
            kept[bird["period"]] = place[bird["period"]] or kept[bird["period"]]
            kept["birds"].append([species[code], bird["found"]])
        ranked = sorted(places.values(), key=lambda p: (-(p["day"] or 0), p["id"]))
        return {
            "month": month,
            "bounds": bounds,
            "species": out_species,
            "hotspots": ranked[:MAX_LIKELY_HOTSPOTS],
            "capped": len(ranked) > MAX_LIKELY_HOTSPOTS,
        }

    def busiest(self, bounds: Bounds, month: int = 0) -> Dict[str, Any]:
        """The most birded hotspots in one part of the map in a month, each with how many birds
        are commonly found there: on at least COMMON_SHARE of its outings. By day only, which is
        when nearly all outings are. Unlike likely() it takes a view of any size.
        """
        self._check("any", month, "auto")
        self._query("SELECT 1")  # 503 when nothing is loaded
        # a coarse grid of requests, coarser for a bigger view, so that dragging hits the cache
        west, south, east, north = bounds
        scale = next((s for s in SCALES if north - south <= 2 * s), SCALES[-1])
        snapped = self._snap(bounds, 0.002, scale)
        assert snapped is not None
        return self._hotspots.get(
            ("busiest", month, snapped), lambda: self._busiest_uncached(snapped, month)
        )

    def _busiest_uncached(self, bounds: Bounds, month: int) -> Dict[str, Any]:
        west, south, east, north = bounds
        rows: List[tuple] = []
        regions = [r["code"] for r in self._regions_near(bounds)]
        if regions:
            files = [self._hot_file(r, "hot") for r in regions]
            across = "OR" if west > east else "AND"
            rows = self._query(
                "SELECT locality_id, name, lat, lon, n, region "
                "FROM read_parquet(?) WHERE period = 'day' AND month = ? AND n >= ? "
                f"AND lat BETWEEN ? AND ? AND (lon >= ? {across} lon <= ?) "
                f"ORDER BY n DESC, locality_id LIMIT {MAX_BUSIEST_HOTSPOTS + 1}",
                [files, month, BUSIEST_MIN_OUTINGS, south, north, west, east],
            )
        capped = len(rows) > MAX_BUSIEST_HOTSPOTS
        rows = rows[:MAX_BUSIEST_HOTSPOTS]
        birds: Dict[Tuple[str, str], int] = {}
        if rows:
            found = sorted({r[5] for r in rows})
            # a bird that has stopped turning up is not one to count on (see is_old())
            still = ""
            if self._has_who:
                still = (
                    f"AND NOT (seasons_since >= {OLD_SEASONS} AND n > n_since "
                    f"AND n_since * k >= {OLD_EXPECTED} * (n - n_since))"
                )
            counts = self._query(
                "WITH h AS (SELECT region, locality_id, n FROM read_parquet(?) "
                "WHERE period = 'day' AND month = ? AND list_contains(?, locality_id)) "
                "SELECT region, locality_id, count(*) FROM read_parquet(?) o "
                "JOIN h USING (region, locality_id) "
                f"WHERE period = 'day' AND month = ? AND k >= {COMMON_SHARE} * n {still} "
                "GROUP BY ALL",
                [
                    [self._hot_file(r, "hot") for r in found],
                    month,
                    [r[0] for r in rows],
                    [self._hot_file(r, "hot_obs") for r in found],
                    month,
                ],
            )
            birds = {(r[0], r[1]): int(r[2]) for r in counts}
        out: Dict[str, Dict[str, Any]] = {}
        for hid, name, lat, lon, n, region in rows:
            # one on a border can have a part in two regions: the bigger part speaks for it
            out.setdefault(
                hid,
                {
                    "id": hid,
                    "name": place_name(name),
                    "lat": float(lat),
                    "lon": float(lon),
                    "outings": int(n),
                    "species": birds.get((region, hid), 0),
                },
            )
        return {
            "month": month,
            "bounds": bounds,
            "common_share": COMMON_SHARE,
            "hotspots": list(out.values()),
            "capped": capped,
        }

    def _hot_file(self, region: str, table: str) -> str:
        # only for codes out of the loaded index
        return os.path.join(self._split_dir(), region, f"{table}.parquet")

    def hotspot(
        self, hotspot_id: str, lat: float, lon: float, month: int = 0
    ) -> Dict[str, Any]:
        """Every bird reported from one hotspot in a month, the likeliest first. `lat` and `lon`
        say where to look for it: the tables are filed by region."""
        self._check("any", month, "auto")
        if not HOTSPOT_RE.match(hotspot_id or ""):
            raise HTTPException(400, "bad hotspot id")
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise HTTPException(400, "bad coordinates")
        self._query("SELECT 1")
        return self._hotspots.get(
            ("hotspot", hotspot_id, month, round(lat, 1), round(lon, 1)),
            lambda: self._hotspot_uncached(hotspot_id, lat, lon, month),
        )

    def _hotspot_uncached(
        self, hotspot_id: str, lat: float, lon: float, month: int
    ) -> Dict[str, Any]:
        near = (lon - 0.05, max(-90, lat - 0.05), lon + 0.05, min(90, lat + 0.05))
        for scope in self._regions_in(near):
            hot, params = self._from("hot", scope)
            obs, obs_params = self._from("hot_obs", scope)
            rows = self._birds_at(
                f"SELECT * FROM {hot} AND month = ? AND locality_id = ?",
                [*params, month, hotspot_id],
                obs,
                [*obs_params, month],
            )
            if not rows:
                continue
            place, _ = self._bird_at(month, rows[0])
            birds = []
            for row in rows:
                at, bird = self._bird_at(month, row)
                place[bird["period"]] = at[bird["period"]]
                birds.append(bird)
            birds.sort(key=lambda b: ("old" in b, -b["frequency"], b["name"]))
            release = next(
                r["release"] for r in self.meta["regions"] if r["code"] == scope.code
            )
            return {"month": month, "release": release, **place, "birds": birds}
        raise HTTPException(404, f"no outings from hotspot {hotspot_id} in that month")

    def _regions_near(self, bounds: Bounds) -> List[Dict[str, Any]]:
        """The mapped regions with hotspots whose frame reaches into `bounds`, or nearly."""
        west, south, east, north = bounds
        out = []
        for r in self.meta["regions"]:
            if r["code"] not in self._hot_regions:
                continue
            # the frame leaves out the outermost 1 %: look a little past it before opening files
            w, s, e, n = r["bbox"]
            pad = LOCATE_PAD_DEG
            if s - pad > north or n + pad < south:
                continue
            across = west > east or w > e or e - w > 180
            if not across and (w - pad > east or e + pad < west):
                continue
            out.append(r)
        return out

    def _regions_in(self, bounds: Bounds) -> List[Scope]:
        """The mapped regions with hotspots whose surveyed squares reach into `bounds`."""
        west, south, east, north = bounds
        out = []
        for r in self._regions_near(bounds):
            w, _, e, _ = r["bbox"]
            across = west > east or w > e or e - w > 180
            scope = self._scopes[r["code"]]
            if any(
                bottom <= north
                and top >= south
                and (across or (left <= east and right >= west))
                for _, left, bottom, right, top in self._extents(scope)
            ):
                out.append(scope)
        return out

    def _birds_at(
        self,
        hot: str,
        hot_params: List[Any],
        obs: str,
        obs_params: List[Any],
        keep: str = "true",
        keep_params: List[Any] = [],
        busiest: bool = False,
    ) -> List[tuple]:
        """One row per hotspot and bird, over the part of the day the bird is looked for in."""
        who = "h.n_new, h.n_exp, o.k_top, o.k_new, o.k_exp, o.last_season, o.n_since, "
        who += "o.seasons_since"
        few = (
            f"JOIN (SELECT locality_id FROM hot WHERE period = 'day' "
            f"AND n >= {LIKELY_MIN_OUTINGS} ORDER BY n DESC, locality_id "
            f"LIMIT {MAX_LIKELY_HOTSPOTS + 1}) USING (locality_id)"
        )
        rows = self._query(
            f"WITH hot AS MATERIALIZED ({hot}) SELECT h.region, h.locality_id, h.name, h.lat, "
            "h.lon, h.state_code, h.county_code, h.period, h.n, h.obs_eff, o.species_code, o.k, "
            f"{who if self._has_who else ', '.join(['NULL'] * 8)} "
            f"FROM hot h {few if busiest else ''} JOIN (SELECT * FROM {obs} AND month = ?) o "
            f"USING (locality_id, period) WHERE {keep}",
            [*hot_params, *obs_params, *keep_params],
        )
        if not rows:
            return []
        about = {
            s["code"]: s for s in self._species(self._scopes[rows[0][0]])["species"]
        }
        return [
            (about[r[10]], *r)
            for r in rows
            if r[10] in about and about[r[10]]["period"] == r[7]
        ]

    def _bird_at(self, month: int, row: tuple) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """A row of _birds_at as (the hotspot, the bird there)."""
        about, region, hid, name, lat, lon, state, county, period, n, eff, code, k = (
            row[:13]
        )
        county_scope = self._scopes.get(county or "")
        place = {
            "id": hid,
            "name": place_name(name),
            "lat": float(lat),
            "lon": float(lon),
            "country": self._scopes[region].country,
            "state": state,
            "county_name": county_scope.name if county_scope else None,
            # outings in this month, by day and after dark
            "day": int(n) if period == "day" else None,
            "night": int(n) if period == "night" else None,
        }
        release = next(
            r["release"] for r in self.meta["regions"] if r["code"] == region
        )
        whole = last_whole_season(month, release)
        share = about["frequency"]
        warnings = self._who_and_when(
            month, int(n), int(k), None, whole, share, *row[13:]
        )
        bird = {
            **about,
            "period": period,
            "found": int(k),
            "checklists": int(n),
            "frequency": round(k / n, 4),
            "support": support(n, eff),
            **warnings,
        }
        for of_the_region in ("cells", "periods", "family"):
            bird.pop(of_the_region, None)
        return place, bird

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

    def _scope(self, code: str) -> Scope:
        if not REGION_RE.match(code or ""):
            raise HTTPException(400, "bad region code")
        self._query("SELECT 1")  # 503 before 404 when nothing is loaded
        scope = self._scopes.get(code)
        if scope is None:
            raise HTTPException(404, f"no species map for region {code}")
        return scope

    @staticmethod
    def _check(species: str, month: int, period: str) -> None:
        if not SPECIES_RE.match(species or ""):
            raise HTTPException(400, "bad species code")
        if not 0 <= month <= 12:
            raise HTTPException(400, "month must be 0 (all year) or 1-12")
        if period not in ("auto", *PERIODS):
            raise HTTPException(400, "period must be auto, day or night")

    @staticmethod
    def _snap(
        bounds: Optional[Bounds], cell_deg: float, scale: int = 1
    ) -> Optional[Bounds]:
        """`bounds` widened to whole blocks (BOUNDS_BLOCK). West above east means that it
        crosses the date line."""
        if bounds is None:
            return None
        west, south, east, north = bounds
        if not (
            -180 <= west <= 180 and -180 <= east <= 180 and -90 <= south <= north <= 90
        ):
            raise HTTPException(400, "bad bounds")
        step = cell_deg * scale * BOUNDS_BLOCK
        down = lambda v: round(math.floor(round(v / step, 6)) * step, 6)  # noqa: E731
        up = lambda v: round(math.ceil(round(v / step, 6)) * step, 6)  # noqa: E731
        return (
            max(-180.0, down(west)),
            max(-90.0, down(south)),
            min(180.0, up(east)),
            min(90.0, up(north)),
        )

    def _extents_uncached(self, scope: Scope) -> List[tuple]:
        """The part of the world each region of a country has squares in. The frames in the
        index leave out the outermost 1 %."""
        cells, params = self._from("cells", scope)
        d = scope.cell_deg
        return self._query(
            f"SELECT region, min(cx) * {d}, min(cy) * {d}, (max(cx) + 1) * {d}, "
            f"(max(cy) + 1) * {d} FROM {cells} GROUP BY 1",
            params,
        )

    def _within(self, scope: Scope, bounds: Optional[Bounds]) -> Scope:
        """A country narrowed to its regions that reach into `bounds`: no need to open the
        files of fifty states for the streets of one city."""
        if bounds is None or len(scope.regions) < 2:
            return scope
        west, south, east, north = bounds
        near = []
        for region, w, s, e, n in self._extents(scope):
            across = west > east
            beside = (e < west and w > east) if across else (e < west or w > east)
            if not beside and s <= north and n >= south:
                near.append(region)
        # nothing there: any one region gives the empty answer
        return replace(scope, regions=tuple(sorted(near)) or scope.regions[:1])

    # --- endpoints ----------------------------------------------------------------------
    def locate(self, lat: float, lon: float, reach_km: float = 0) -> Dict[str, Any]:
        """Which mapped region a point is in, so a map can follow where it is looking.

        There are no borders here, only surveyed squares, so "in" means: the region owning the
        nearest surveyed square within reach of the point. `region` is None where nothing is
        mapped (the sea, or a region not built yet). `area` is that square's county.
        `country`, `state` and `county` are the codes to ask for each level by; the last two
        are None where the tables do not say.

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
            cells, params = self._from("cells", self._scopes[r["code"]])
            codes = "state_code, county_code" if self._has_areas else "NULL, NULL"
            rows = self._query(
                f"SELECT (cy - ?) * (cy - ?) + (cx - ?) * (cx - ?) AS d, n, county, {codes} "
                f"FROM {cells} AND period = 'day' "
                "AND month = 0 AND cy BETWEEN ? AND ? AND cx BETWEEN ? AND ? "
                "ORDER BY d, n DESC LIMIT 1",
                [
                    cy,
                    cy,
                    cx,
                    cx,
                    *params,
                    cy - reach,
                    cy + reach,
                    cx - reach,
                    cx + reach,
                ],
            )
            if rows:
                d, n, county, state_code, county_code = rows[0]
                # nearest square wins; between regions equally near, the better surveyed one
                candidate = (d, -n, r["code"], county, state_code, county_code)
                if best is None or candidate[:3] < best[:3]:
                    best = candidate
        if best is None:
            return {"region": None, "name": None, "area": None}
        scope = self._scopes[best[2]]
        state = self._scopes.get(best[4] or "")
        return {
            "region": scope.code,
            "name": scope.name,
            "area": best[3],
            "country": scope.country,
            "country_name": scope.country_name,
            "state": state.code if state else None,
            "state_name": state.name if state else None,
            "county": best[5] if best[5] in self._scopes else None,
        }

    def areas(self, region: str) -> Dict[str, Any]:
        """The states or counties directly inside a country, region or state, by name."""
        scope = self._scope(region)
        out = []
        if len(scope.regions) > 1:
            out = [
                {k: r[k] for k in ("code", "name", "checklists", "observers", "bbox")}
                for r in self.meta["regions"]
                if r["code"] in scope.regions
            ]
        elif self._has_areas:
            for code, name, n, observers, west, south, east, north in self._query(
                "SELECT area, name, checklists, observers, west, south, east, north "
                "FROM areas WHERE parent = ? AND area <> region ORDER BY name, area",
                [region],
            ):
                out.append(
                    {
                        "code": code,
                        "name": name,
                        "checklists": n,
                        "observers": observers,
                        "bbox": [
                            round(float(v), 4) for v in (west, south, east, north)
                        ],
                    }
                )
        return {"region": region, "areas": out}

    def species(self, region: str) -> Dict[str, Any]:
        return self._species(self._scope(region))

    def _one_species(self, scope: Scope, species: str) -> Dict[str, Any]:
        for s in self._species(scope)["species"]:
            if s["code"] == species:
                return s
        raise HTTPException(404, f"{species} is not mapped in {scope.code}")

    def _species_uncached(self, scope: Scope) -> Dict[str, Any]:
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
            *extra,
        ) in self._species_rows(scope):
            k, n, cells = (kn, nn, cn) if period == "night" else (kd, nd, cd)
            k, n = float(k or 0), float(n or 0)
            endemic = endemism(scope.code, rc, rs, cs, xs)
            if endemic and endemic["place"]:
                endemic["place_name"] = scope.names.get(endemic["place"])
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
                    "endemic": endemic,
                    **self._marks(scope, *extra),
                }
            )
        return {"region": scope.code, "species": out}

    def _marks(self, scope: Scope, *extra: Any) -> Dict[str, Any]:
        """A species' `experience` and `rarity`, each None for most. They are worked out for a
        mapped region or its country; a state or county inside a region gets the region's."""
        if not extra:
            return {}
        *gaps, region_years, country_years = extra
        whole = len(scope.regions) > 1
        code = scope.country if whole else scope.regions[0]
        gap = experience(code, *(gaps[3:] if whole else gaps))
        parts = [r for r in self.meta["regions"] if r["code"] in scope.regions]
        rare = rarity(
            country_years if whole else region_years,
            parts[0]["first_year"],
            parts[0]["last_year"],
            sum(r["checklists"] for r in parts),
        )
        for mark, place in ((gap, gap and gap["place"]), (rare, code)):
            if mark:
                mark["place"] = place
                named = self._scopes.get(place)
                mark["place_name"] = named.name if named else scope.names.get(place)
        return {"experience": gap, "rarity": rare}

    def _species_rows(self, scope: Scope) -> List[tuple]:
        """One row per species. A mapped region has them ready; a country adds up its regions,
        and a state or county inside a region is counted from its squares."""
        table, params = self._from("species", scope)
        columns = (
            "species_code, common_name, scientific_name, family, period, "
            "k_day, n_day, cells_day, k_night, n_night, cells_night, "
            "range_cells, region_share, country_share, exotic_share "
        )
        marks = [*EXPERIENCE_COLUMNS, "region_years", "country_years"]
        marks = marks if self._has_who else []
        columns += "".join(f", {c}" for c in marks)
        if scope.column is None and len(scope.regions) == 1:
            return self._query(
                f"SELECT {columns} FROM {table} ORDER BY taxon_order", params
            )
        if scope.column is None:
            # Outings with no sight of a species count too, so n is every region's, not only
            # that of the regions that have it. All rows of a region carry the same n.
            counts = (
                "SELECT species_code, sum(k_day) AS k_day, sum(cells_day) AS cells_day, "
                "sum(k_night) AS k_night, sum(cells_night) AS cells_night, "
                "max(country_share) AS region_share FROM species GROUP BY 1"
            )
            effort = (
                "SELECT sum(n_day) AS n_day, sum(n_night) AS n_night FROM (SELECT region, "
                "max(n_day) AS n_day, max(n_night) AS n_night FROM species GROUP BY 1)"
            )
            extra: List[Any] = []
            squares = ""
        else:
            cells, cell_params = self._from("cells", scope)
            obs, obs_params = self._from("obs", scope)
            squares = (
                f", squares AS (SELECT period, cy, cx, n FROM {cells} AND month = 0)"
            )
            shares = "SELECT NULL::VARCHAR AS species_code, NULL::DOUBLE AS share WHERE false"
            share_params: List[Any] = []
            path = os.path.join(
                self._split_dir(), scope.regions[0], "area_share.parquet"
            )
            if os.path.exists(path):
                shares = f"SELECT species_code, share FROM read_parquet('{path}') WHERE area = ?"
                share_params = [scope.code]
            counts = (
                f"SELECT o.*, coalesce(s.share, 0) AS region_share FROM ("
                "SELECT species_code, "
                "coalesce(sum(k) FILTER (WHERE period = 'day'), 0) AS k_day, "
                "count(*) FILTER (WHERE period = 'day') AS cells_day, "
                "coalesce(sum(k) FILTER (WHERE period = 'night'), 0) AS k_night, "
                "count(*) FILTER (WHERE period = 'night') AS cells_night "
                f"FROM (SELECT * FROM {obs} AND month = 0) JOIN squares "
                f"USING (period, cy, cx) GROUP BY 1) o LEFT JOIN ({shares}) s "
                "USING (species_code)"
            )
            effort = (
                "SELECT coalesce(sum(n) FILTER (WHERE period = 'day'), 0) AS n_day, "
                "coalesce(sum(n) FILTER (WHERE period = 'night'), 0) AS n_night FROM squares"
            )
            extra = [*obs_params, *share_params]
            params = [*params, *cell_params]
        return self._query(
            f"WITH species AS MATERIALIZED (SELECT * FROM {table}){squares}, "
            "about AS (SELECT species_code, min(common_name) AS common_name, "
            "min(scientific_name) AS scientific_name, min(family) AS family, "
            "min(taxon_order) AS taxon_order, max(range_cells) AS range_cells, "
            "max(country_share) AS country_share, max(exotic_share) AS exotic_share"
            f"{''.join(f', max({c}) AS {c}' for c in marks)} "
            "FROM species GROUP BY 1) "
            # the same rule for a night bird as for a region: night is clearly where it is found
            "SELECT species_code, common_name, scientific_name, family, "
            "CASE WHEN k_night >= 10 AND n_night > 0 AND "
            "k_night / n_night > 5 * k_day / greatest(n_day, 1) THEN 'night' ELSE 'day' END, "
            "k_day, n_day, cells_day, k_night, n_night, cells_night, "
            "range_cells, region_share, country_share, exotic_share"
            f"{''.join(f', {c}' for c in marks)} "
            f"FROM ({counts}) JOIN about USING (species_code), ({effort}) "
            "ORDER BY taxon_order",
            [*params, *extra],
        )

    def cells(
        self,
        region: str,
        species: str,
        month: int = 0,
        period: str = "auto",
        scale: int = 1,
        bounds: Optional[Bounds] = None,
    ) -> Dict[str, Any]:
        scope = self._scope(region)
        self._check(species, month, period)
        if scale not in SCALES:
            raise HTTPException(400, f"scale must be one of {list(SCALES)}")
        snapped = self._snap(bounds, scope.cell_deg, scale)
        return self._cells.get(
            (region, species, month, period, scale, snapped),
            lambda: self._cells_uncached(scope, species, month, period, scale, snapped),
        )

    def _selection(
        self,
        scope: Scope,
        species: str,
        month: int,
        period: str,
        bounds: Optional[Bounds],
        only: Optional[List[Tuple[int, int]]] = None,
    ) -> Tuple[str, List[Any]]:
        """The base squares of a selection joined with what the species did in each. A square
        astride a border between two regions has a row in each of them. `only`: just these.
        """
        cells, cell_params = self._from("cells", scope)
        obs, obs_params = self._from("obs", scope)
        inside, inside_params = "", []
        if bounds:
            d = scope.cell_deg
            west, south, east, north = (round(v / d) for v in bounds)
            across = "OR" if west > east else "AND"
            inside = f"AND cy >= ? AND cy < ? AND (cx >= ? {across} cx < ?)"
            inside_params = [south, north, west, east]
        if only is not None:
            pairs = ", ".join(f"({int(cy)}, {int(cx)})" for cy, cx in only)
            inside += f" AND (cy, cx) IN ({pairs})"
        return (
            f"(SELECT * FROM {cells} AND period = ? AND month = ? {inside}) c "
            f"LEFT JOIN (SELECT region, cy, cx, k, obs_det FROM {obs} AND species_code = ? "
            f"AND period = ? AND month = ? {inside}) o USING (region, cy, cx)",
            [*cell_params, period, month, *inside_params]
            + [*obs_params, species, period, month, *inside_params],
        )

    def _count(self, scale: int, selection: Tuple[str, List[Any]]) -> int:
        """How many squares of this size a response would hold."""
        sql, params = selection
        return self._query(
            "SELECT count(*) FROM (SELECT sum(n) AS n, max(k) AS k, max(obs_eff) AS obs_eff "
            f"FROM {sql} GROUP BY floor(cy / {scale}), floor(cx / {scale})) "
            f"WHERE k > 0 OR (n >= {STRONG_N} AND obs_eff >= {STRONG_OBS})",
            params,
        )[0][0]

    def _top(
        self, scope: Scope, species: str, month: int, period: str
    ) -> Dict[str, Any]:
        """The best base squares of a selection too big to send whole."""
        sql, params = self._selection(scope, species, month, period, None)
        # on numbers alone: the names of half a million squares do not fit in memory
        best = self._query(
            "SELECT cy, cx, count(*) OVER () FROM (SELECT cy, cx, sum(n) AS n, sum(k) AS k, "
            f"max(obs_eff) AS obs_eff FROM {sql} GROUP BY 1, 2) WHERE k > 0 "
            f"AND n >= {SOME_N} AND obs_eff >= {SOME_OBS} "
            f"ORDER BY {LOW_SQL} DESC, n DESC, cy, cx LIMIT {TOP_SQUARES}",
            params,
        )
        squares = []
        if best:
            sql, params = self._selection(
                scope, species, month, period, None, [(r[0], r[1]) for r in best]
            )
            rows = self._query(
                f"SELECT {self._summed(1)} FROM {sql} GROUP BY 1, 2", params
            )
            squares = [self._square(row, scope.cell_deg) for row in rows]
            self._rank(squares)
        return {
            "cell_deg": scope.cell_deg,
            "ranked": int(best[0][2]) if best else 0,
            "cells": squares,
        }

    @staticmethod
    def _summed(scale: int) -> str:
        """The columns of one returned square, in the order _square() takes them."""
        # With scale > 1 the squares are summed into blocks of scale x scale. Checklists and
        # detections add up exactly, and every square's checklists are in the sum whether or
        # not it would be shown on its own. Distinct observers do not add: the block gets
        # its best-covered square's figures, a floor. Its name is its busiest hotspot's.
        return (
            f"CAST(floor(cy / {scale}) AS INTEGER) AS gy, "
            f"CAST(floor(cx / {scale}) AS INTEGER) AS gx, "
            "sum(n) AS n, sum(coalesce(k, 0)) AS k, max(observers) AS observers, "
            "max(obs_eff) AS obs_eff, max(coalesce(obs_det, 0)) AS obs_det, "
            "arg_max(hotspot, n), arg_max(hotspot_id, n), sum(hotspots), arg_max(county, n), "
            "count(DISTINCT cy::BIGINT * 1000000 + cx), "
            "count(DISTINCT cy::BIGINT * 1000000 + cx) FILTER (WHERE k > 0)"
        )

    @staticmethod
    def _square(row: tuple, cell_deg: float) -> Dict[str, Any]:
        (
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
        ) = row
        low, high = wilson(k, n)
        return {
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
            "support": support(n, obs_eff),
            "name": place_name(hotspot),
            "hotspot_id": hid,
            "hotspots": int(hotspots or 0),
            "area": county,
            # how many base squares are in this one, and in how many the bird was found
            "squares": int(squares),
            "squares_found": int(squares_found),
        }

    @staticmethod
    def _rank(cells: List[Dict[str, Any]]) -> int:
        """Sort squares best first and number the ones worth ranking; returns how many."""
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
        return rank

    def _cells_uncached(
        self,
        scope: Scope,
        species: str,
        month: int,
        period: str,
        asked: int = 1,
        bounds: Optional[Bounds] = None,
    ) -> Dict[str, Any]:
        sp = self._one_species(scope, species)
        used = sp["period"] if period == "auto" else period

        selection = self._selection(
            self._within(scope, bounds), species, month, used, bounds
        )
        scale = asked
        if scope.cells > MAX_SQUARES:  # else it fits whatever the species
            while scale < SCALES[-1] and self._count(scale, selection) > MAX_SQUARES:
                scale = SCALES[SCALES.index(scale) + 1]
        sql, params = selection
        rows = self._query(
            f"SELECT {self._summed(scale)} FROM {sql} GROUP BY 1, 2", params
        )
        cell_deg = round(scope.cell_deg * scale, 6)
        cells = []
        total_n = total_k = 0
        for row in rows:
            total_n += int(row[2])
            total_k += int(row[3])
            if not row[3] and support(row[2], row[5]) != "strong":
                continue  # never found, but not looked at enough to call that an absence
            cells.append(self._square(row, cell_deg))
        rank = self._rank(cells)
        top = None
        if scale > 1 and asked == 1 and bounds is None:
            top = self._top(scope, species, month, used)

        return {
            "region": scope.code,
            "species": {
                "code": sp["code"],
                "name": sp["name"],
                "scientific_name": sp["scientific_name"],
                "family": sp["family"],
                "period": sp["period"],
                "endemic": sp["endemic"],
                "experience": sp.get("experience"),
                "rarity": sp.get("rarity"),
            },
            "period": used,
            "month": month,
            "months": window(month),
            "cell_deg": cell_deg,
            "scale": scale,
            # the part of the region that this covers, if not all of it
            "bounds": bounds,
            "totals": {
                "checklists": total_n,
                "found": total_k,
                "frequency": round(total_k / total_n, 4) if total_n else 0.0,
                "cells_found": sum(1 for c in cells if c["found"]),
                "cells_ranked": rank,
            },
            # one part of the map is not a place with a season of its own
            "season": [] if bounds else self._season(scope, species, used),
            "top": top,
            "cells": cells,
        }

    def _season(self, scope: Scope, species: str, period: str) -> List[Dict[str, Any]]:
        """Region-wide frequency in each month's window: when is it here at all?"""
        cells, cell_params = self._from("cells", scope)
        obs, obs_params = self._from("obs", scope)
        found = f"SELECT * FROM {obs} AND species_code = ? AND period = ? AND month > 0"
        if scope.column:
            found = (
                f"SELECT o.* FROM ({found}) o SEMI JOIN squares USING (month, cy, cx)"
            )
        season = {
            m: (int(n), int(k))
            for m, n, k in self._query(
                f"WITH squares AS (SELECT month, cy, cx, n FROM {cells} AND period = ? "
                "AND month > 0) SELECT c.month, c.n, coalesce(o.k, 0) FROM "
                "(SELECT month, sum(n) AS n FROM squares GROUP BY 1) c LEFT JOIN "
                f"(SELECT month, sum(k) AS k FROM ({found}) GROUP BY 1) o USING (month)",
                [*cell_params, period, *obs_params, species, period],
            )
        }
        return [
            {
                "month": m,
                "label": MONTHS[m - 1],
                "checklists": season.get(m, (0, 0))[0],
                "frequency": (
                    round(season[m][1] / season[m][0], 4)
                    if season.get(m, (0, 0))[0]
                    else None
                ),
            }
            for m in range(1, 13)
        ]


def parse_bounds(text: Optional[str]) -> Optional[Bounds]:
    """ "west,south,east,north" in degrees."""
    if not text:
        return None
    try:
        west, south, east, north = (float(v) for v in text.split(","))
    except ValueError:
        raise HTTPException(400, "bounds must be west,south,east,north")
    return (west, south, east, north)


species_map = SpeciesMap()
