"""The species-map endpoints over a tiny synthetic set of tables in the documented shape.

The cells are chosen so each guard has something to do: a heavily birded cell where the bird is
scarce, a well-covered cell where it is common, a 6-for-6 cell, one person's patch, a
well-covered cell where it was never found, and a barely visited one.
"""

import duckdb
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from cloaca import species_map as species_map_module
from cloaca.species_map import (
    SizedCache,
    SpeciesMap,
    by_experience,
    endemism,
    experience,
    frame_around,
    is_old,
    last_whole_season,
    moved_on,
    place_name,
    rarity,
    season_name,
    smallest_frame,
    support,
    wilson,
    window,
)

# (cy, cx, n, observers, obs_eff, hotspot, hotspot_id, county, k for the tody, k observers)
DAY_CELLS = [
    (900, -3350, 3000, 400, 120.0, "Popular Lagoon", "L1", "Lajas", 300, 150),  # 10 %
    (901, -3350, 600, 300, 90.0, "Dry Forest", "L2", "Guánica", 510, 260),  # 85 %
    (902, -3350, 6, 5, 4.5, None, None, "Camuy", 6, 5),  # 6 of 6
    (
        903,
        -3350,
        640,
        9,
        1.3,
        None,
        None,
        "Trujillo Alto",
        500,
        4,
    ),  # one person's patch
    (
        904,
        -3350,
        200,
        80,
        30.0,
        "Salt Flats",
        "L5",
        "Cabo Rojo",
        0,
        0,
    ),  # looked, not found
    (905, -3350, 2, 2, 2.0, None, None, "Ponce", 0, 0),  # barely visited
]


def make_tables(directory, with_obs=True):
    con = duckdb.connect()
    con.execute("""CREATE TABLE regions AS SELECT 'PR' AS region, 'Puerto Rico' AS name,
           'relJul-2026' AS release, 2019 AS first_year, 2026 AS last_year, 0.02 AS cell_deg,
           20 AS min_minutes, 180 AS max_minutes, 5 AS max_km, 4448 AS checklists,
           4000 AS checklists_day, 700 AS observers, 6 AS cells, 2 AS species,
           17.88 AS south, 18.54 AS north, -67.96 AS west, -65.22 AS east""")
    con.execute(
        """CREATE TABLE cells (region VARCHAR, period VARCHAR, month TINYINT, cy INTEGER,
           cx INTEGER, n INTEGER, observers INTEGER, obs_eff FLOAT, hotspot VARCHAR,
           hotspot_id VARCHAR, hotspots BIGINT, county VARCHAR)"""
    )
    con.execute(
        """CREATE TABLE obs (region VARCHAR, species_code VARCHAR, period VARCHAR,
           month TINYINT, cy INTEGER, cx INTEGER, k BIGINT, obs_det BIGINT)"""
    )
    for cy, cx, n, observers, eff, hot, hid, county, k, kobs in DAY_CELLS:
        for month in (
            0,
            3,
        ):  # the whole year, and the Feb-Apr window with half the effort
            scale = 1 if month == 0 else 2
            con.execute(
                "INSERT INTO cells VALUES ('PR','day',?,?,?,?,?,?,?,?,?,?)",
                [
                    month,
                    cy,
                    cx,
                    n // scale,
                    observers,
                    eff,
                    hot,
                    hid,
                    1 if hot else 0,
                    county,
                ],
            )
            if k:
                con.execute(
                    "INSERT INTO obs VALUES ('PR','purtod1','day',?,?,?,?,?)",
                    [month, cy, cx, k // scale, kobs],
                )
    # night: one cell, where the owl is and the tody is not
    con.execute(
        "INSERT INTO cells VALUES ('PR','night',0,901,-3350,40,12,6.0,'Dry Forest','L2',1,'Guánica')"
    )
    con.execute("INSERT INTO obs VALUES ('PR','prsowl','night',0,901,-3350,30,10)")
    con.execute("INSERT INTO obs VALUES ('PR','prsowl','day',0,901,-3350,12,8)")
    con.execute("""CREATE TABLE species AS SELECT * FROM (VALUES
           ('PR','purtod1','Puerto Rican Tody','Todus mexicanus',100.0,'Todies',
            1316.0,4448.0,4.0,0.0,40.0,0.0,'day'),
           ('PR','prsowl','Puerto Rican Owl','Gymnasio nudipes',50.0,'Owls',
            12.0,4448.0,1.0,30.0,40.0,1.0,'night'))
           t(region, species_code, common_name, scientific_name, taxon_order, family,
             k_day, n_day, cells_day, k_night, n_night, cells_night, period)""")
    for name in ("regions", "cells", "species") + (("obs",) if with_obs else ()):
        con.execute(
            f"COPY {name} TO '{directory}/species_map_{name}.parquet' (FORMAT parquet)"
        )


@pytest.fixture
def client(tmp_path, monkeypatch):
    make_tables(tmp_path)
    from cloaca import main

    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    return TestClient(main.Cloaca_App)


def cells_by_area(body):
    return {c["area"]: c for c in body["cells"]}


def test_wilson_and_support_and_window():
    low, high = wilson(6, 6)
    assert 0.6 < low < 0.62 and high == 1.0
    assert wilson(0, 0) == (0.0, 1.0)
    assert (
        wilson(510, 600)[0] > wilson(6, 6)[0]
    )  # more evidence beats a perfect small sample
    assert support(20, 3.0) == "strong"
    assert support(640, 1.3) == "thin"  # one person's patch, however many lists
    assert support(19, 30.0) == "some"
    assert support(4, 4.0) == "thin"
    assert window(0) == list(range(1, 13))
    assert (
        window(1) == [12, 1, 2] and window(12) == [11, 12, 1] and window(6) == [5, 6, 7]
    )


def test_meta_and_species(client):
    meta = client.get("/v1/species_map/meta").json()
    assert meta["ready"] is True
    (pr,) = meta["regions"]
    assert pr["code"] == "PR" and pr["name"] == "Puerto Rico"
    assert pr["bbox"] == [-67.96, 17.88, -65.22, 18.54]  # west, south, east, north
    assert pr["cell_deg"] == 0.02 and pr["min_minutes"] == 20

    species = client.get("/v1/species_map/species", params={"region": "PR"}).json()[
        "species"
    ]
    assert [s["code"] for s in species] == ["prsowl", "purtod1"]  # taxonomic order
    owl, tody = species
    assert owl["period"] == "night" and owl["frequency"] == 0.75
    assert owl["periods"] == ["day", "night"]
    assert tody["period"] == "day" and tody["periods"] == ["day"]
    assert tody["frequency"] == round(1316 / 4448, 4)


def test_ranking_is_by_reliability_not_by_count(client):
    body = client.get(
        "/v1/species_map/cells", params={"region": "PR", "species": "purtod1"}
    ).json()
    assert body["period"] == "day" and body["month"] == 0 and len(body["months"]) == 12
    by = cells_by_area(body)

    # the common-here cell outranks the cell with the most records
    assert by["Guánica"]["rank"] == 1
    assert by["Lajas"]["found"] > by["Camuy"]["found"]
    assert by["Lajas"]["rank"] > by["Guánica"]["rank"]
    assert by["Lajas"]["frequency"] == 0.1 and by["Guánica"]["frequency"] == 0.85

    # 6 of 6 from five observers: an honest interval puts it below 510 of 600, and it is
    # ranked on that interval with the strong cells, not after all of them
    camuy = by["Camuy"]
    assert camuy["frequency"] == 1.0 and camuy["support"] == "some"
    assert camuy["low"] < by["Guánica"]["low"]
    assert camuy["rank"] == 2 and by["Lajas"]["rank"] == 3

    # one person's patch: 500 detections, still unranked
    patch = by["Trujillo Alto"]
    assert patch["support"] == "thin" and "rank" not in patch and patch["found"] == 500
    assert patch["observers"] == 9 and patch["observers_effective"] == 1.3

    # looked properly and never found is reported; two visits and never found is not
    assert by["Cabo Rojo"]["found"] == 0 and by["Cabo Rojo"]["support"] == "strong"
    assert "rank" not in by["Cabo Rojo"]
    assert "Ponce" not in by

    # order: found cells first (ranked, then thin), then the not-found ones
    assert [c["area"] for c in body["cells"]] == [
        "Guánica",
        "Camuy",
        "Lajas",
        "Trujillo Alto",
        "Cabo Rojo",
    ]
    assert body["totals"] == {
        "checklists": 4448,
        "found": 1316,
        "frequency": round(1316 / 4448, 4),
        "cells_found": 4,
        "cells_ranked": 3,
    }
    # geometry: the south-west corner of the cell
    assert by["Guánica"]["lat"] == 18.02 and by["Guánica"]["lon"] == -67.0
    assert by["Guánica"]["name"] == "Dry Forest" and by["Guánica"]["hotspot_id"] == "L2"
    assert by["Camuy"]["name"] is None


def test_bigger_squares_sum_the_small_ones(client):
    fine = client.get("/v1/species_map/cells?region=PR&species=purtod1").json()
    assert fine["scale"] == 1 and fine["cell_deg"] == 0.02
    assert all(c["squares"] == 1 for c in fine["cells"])

    wide = client.get("/v1/species_map/cells?region=PR&species=purtod1&scale=5").json()
    assert wide["scale"] == 5 and wide["cell_deg"] == 0.1
    # rows 900-904 fall in one block, 905 (2 lists, never found) in the next and is dropped
    assert len(wide["cells"]) == 1
    block = wide["cells"][0]
    assert (block["lat"], block["lon"]) == (18.0, -67.0)
    # every square's lists count, including the 6-list one and the never-found one
    assert block["checklists"] == 3000 + 600 + 6 + 640 + 200
    assert block["found"] == 300 + 510 + 6 + 500
    assert block["squares"] == 5 and block["squares_found"] == 4
    assert block["name"] == "Popular Lagoon"  # the busiest hotspot in the block
    assert block["observers"] == 400  # a floor: the best-covered square's
    # the totals do not depend on the scale
    assert wide["totals"]["checklists"] == fine["totals"]["checklists"]
    assert wide["totals"]["found"] == fine["totals"]["found"]

    assert (
        client.get(
            "/v1/species_map/cells?region=PR&species=purtod1&scale=3"
        ).status_code
        == 400
    )


def test_endemism_levels():
    # (range_cells, region_share, country_share)
    assert endemism("MX", 2, 1.0, 1.0) == {
        "level": "endemic",
        "place": "MX",
        "range": "tiny",
        "range_cells": 2,
        "country_share": 1.0,
    }
    # a mountain range astride a border: tiny range, endemic to neither country
    guan = endemism("MX", 5, 0.24, 0.24)
    assert (guan["level"], guan["range"]) == (None, "tiny")
    # nearly all in one country, modest range: near-endemic without a range tier
    robin = endemism("MX", 147, 0.94, 0.94)
    assert (robin["level"], robin["place"], robin["range"]) == ("near", "MX", None)
    # 90 % of a widespread bird's records being in one country says where the birders are
    assert endemism("US-NY", 5249, 0.03, 0.92) is None
    # endemic to the country but not to the state it is being looked at in
    sparrow = endemism("US-NY", 87, 0.14, 1.0)
    assert (sparrow["level"], sparrow["place"]) == ("endemic", "US")
    assert endemism("US-CA", 3, 1.0, 1.0)["place"] == "US-CA"
    # a vagrant from a tiny range elsewhere is not a local speciality
    assert endemism("MX", 3, 0.002, 0.002) is None
    # tables built before the range scan
    assert endemism("PR", None, None, None) is None
    # an introduced population gets no marker, however small its range
    assert endemism("PR", 3, 0.4, 0.4, 0.97) is None
    assert endemism("PR", 3, 0.4, 0.4, 0.02)["range"] == "tiny"


def test_species_carry_endemism_when_the_tables_have_it(tmp_path, monkeypatch):
    make_tables(tmp_path)
    plain = SpeciesMap(str(tmp_path)).species("PR")["species"]
    assert all(s["endemic"] is None for s in plain)  # old tables: columns added as NULL

    con = duckdb.connect()
    con.execute(
        f"""COPY (SELECT *, CASE species_code WHEN 'purtod1' THEN 15 ELSE 900 END AS range_cells,
                   'PR' AS home_country, 1.0 AS home_share,
                   CASE species_code WHEN 'purtod1' THEN 1.0 ELSE 0.2 END AS region_share,
                   CASE species_code WHEN 'purtod1' THEN 1.0 ELSE 0.2 END AS country_share
                   FROM '{tmp_path}/species_map_species.parquet')
            TO '{tmp_path}/with_range.parquet' (FORMAT parquet)"""
    )
    (tmp_path / "with_range.parquet").replace(tmp_path / "species_map_species.parquet")
    sm = SpeciesMap(str(tmp_path))
    by_code = {s["code"]: s["endemic"] for s in sm.species("PR")["species"]}
    assert (
        by_code["purtod1"]["level"] == "endemic"
        and by_code["purtod1"]["range"] == "small"
    )
    assert by_code["prsowl"] is None
    assert sm.cells("PR", "purtod1")["species"]["endemic"]["place"] == "PR"


def test_hotspots_are_optional_and_ranked_like_squares(tmp_path, monkeypatch):
    make_tables(tmp_path)
    sm = SpeciesMap(str(tmp_path))
    none = sm.hotspots("PR", "purtod1")
    assert none["available"] is False and none["hotspots"] == []
    assert sm.meta["hotspots"] is False

    con = duckdb.connect()
    con.execute(f"""COPY (SELECT * FROM (VALUES
              ('PR','day',0,'L1','Popular Lagoon',18.01,-67.0,3000,400,120.0),
              ('PR','day',0,'L2','Dry Forest',18.03,-67.0,600,300,90.0),
              ('PR','day',0,'L9','Quiet Trail',18.05,-67.0,6,5,4.5),
              ('PR','day',0,'L5','Salt Flats',18.09,-67.0,200,80,30.0))
              t(region, period, month, locality_id, name, lat, lon, n, observers, obs_eff))
            TO '{tmp_path}/species_map_hot.parquet' (FORMAT parquet)""")
    con.execute(f"""COPY (SELECT * FROM (VALUES
              ('PR','purtod1','day',0,'L1',300,150),
              ('PR','purtod1','day',0,'L2',510,260),
              ('PR','purtod1','day',0,'L9',6,5))
              t(region, species_code, period, month, locality_id, k, obs_det))
            TO '{tmp_path}/species_map_hot_obs.parquet' (FORMAT parquet)""")
    # the pair arriving later is picked up without a restart
    assert sm.reload_if_changed()
    got = sm.hotspots("PR", "purtod1")
    assert got["available"] is True and sm.meta["hotspots"] is True
    names = [h["name"] for h in got["hotspots"]]
    # by the lower bound, as for squares: 85 % of 600 beats 6 of 6 beats 10 % of 3000;
    # the hotspot where it was never found is not a pin
    assert names == ["Dry Forest", "Quiet Trail", "Popular Lagoon"]
    top = got["hotspots"][0]
    assert (top["found"], top["checklists"], top["support"], top["rank"]) == (
        510,
        600,
        "strong",
        1,
    )
    assert got["hotspots"][1]["support"] == "some"
    with pytest.raises(Exception):
        sm.hotspots("PR", "nosuch1")


def test_month_window_and_season(client):
    body = client.get(
        "/v1/species_map/cells",
        params={"region": "PR", "species": "purtod1", "month": 3},
    ).json()
    assert body["months"] == [2, 3, 4]
    assert cells_by_area(body)["Guánica"]["checklists"] == 300
    season = {s["label"]: s for s in body["season"]}
    assert len(body["season"]) == 12
    assert season["Mar"]["frequency"] == round(658 / 2224, 4)
    assert season["Jul"]["frequency"] is None and season["Jul"]["checklists"] == 0


def test_period_defaults_to_where_the_species_is_found(client):
    auto = client.get(
        "/v1/species_map/cells", params={"region": "PR", "species": "prsowl"}
    ).json()
    assert auto["period"] == "night" and auto["species"]["period"] == "night"
    assert auto["cells"][0]["found"] == 30 and auto["cells"][0]["checklists"] == 40
    day = client.get(
        "/v1/species_map/cells",
        params={"region": "PR", "species": "prsowl", "period": "day"},
    ).json()
    assert day["period"] == "day"
    assert cells_by_area(day)["Guánica"]["frequency"] == 0.02


def test_bad_input(client):
    get = client.get
    assert get("/v1/species_map/species", params={"region": "pr"}).status_code == 400
    assert get("/v1/species_map/species", params={"region": "US"}).status_code == 404
    assert get("/v1/species_map/species", params={"region": "US-NY"}).status_code == 404
    assert get("/v1/species_map/species", params={"region": "US-ny"}).status_code == 400
    cells = "/v1/species_map/cells"
    ok = {"region": "PR", "species": "purtod1"}
    assert get(cells, params={**ok, "species": "x'; DROP"}).status_code == 400
    assert get(cells, params={**ok, "species": "nosuch1"}).status_code == 404
    assert get(cells, params={**ok, "month": 13}).status_code == 400
    assert get(cells, params={**ok, "period": "dusk"}).status_code == 400


def test_missing_files_answer_503_then_recover(tmp_path, monkeypatch):
    from cloaca import main

    fresh = SpeciesMap(str(tmp_path))
    monkeypatch.setattr(main, "species_map", fresh)
    client = TestClient(main.Cloaca_App)
    assert client.get("/v1/species_map/meta").json() == {"ready": False}
    assert (
        client.get("/v1/species_map/species", params={"region": "PR"}).status_code
        == 503
    )
    make_tables(tmp_path, with_obs=False)  # three of four files: still not ready
    assert (
        client.get("/v1/species_map/species", params={"region": "PR"}).status_code
        == 503
    )
    make_tables(tmp_path)
    assert (
        client.get("/v1/species_map/species", params={"region": "PR"}).status_code
        == 200
    )


def test_place_names_lose_their_csv_quoting():
    assert place_name('"Museum--""Back Forty"""') == 'Museum--"Back Forty"'
    assert place_name("Cobbs Hill Park") == "Cobbs Hill Park"
    assert place_name(None) is None


def split_by_region(directory):
    """The same tables again, laid out one directory per region."""
    con = duckdb.connect()
    base = directory / "species_map"
    base.mkdir()
    regions = [
        r[0]
        for r in con.execute(
            f"SELECT region FROM '{directory}/species_map_regions.parquet'"
        ).fetchall()
    ]
    # a split build always carries the world-range columns; the fixture's species table has none
    extra = (
        ", NULL::BIGINT AS range_cells, NULL::DOUBLE AS region_share, "
        "NULL::DOUBLE AS country_share, NULL::DOUBLE AS exotic_share"
    )
    for region in regions:
        (base / region).mkdir()
        for name in ("species", "cells", "obs", "hot", "hot_obs"):
            src = directory / f"species_map_{name}.parquet"
            if src.exists():
                con.execute(
                    f"COPY (SELECT *{extra if name == 'species' else ''} FROM '{src}' WHERE region = '{region}') "
                    f"TO '{base}/{region}/{name}.parquet' (FORMAT parquet)"
                )
    con.execute(
        f"COPY (SELECT * FROM '{directory}/species_map_regions.parquet') "
        f"TO '{base}/regions.parquet' (FORMAT parquet)"
    )
    return regions


def test_tables_split_by_region_answer_the_same(tmp_path):
    make_tables(tmp_path)
    whole = SpeciesMap(str(tmp_path))
    whole.reload_if_changed()
    code = whole.species("PR")["species"][0]["code"]
    want = (
        whole.meta["regions"],
        whole.species("PR"),
        whole.cells("PR", code),
        whole.cells("PR", code, month=5, scale=5),
        whole.hotspots("PR", code),
    )
    split_by_region(tmp_path)
    # only the split layout is left: nothing can be answered from the single files
    for f in tmp_path.glob("species_map_*.parquet"):
        f.unlink()
    split = SpeciesMap(str(tmp_path))
    assert split.reload_if_changed()
    got = (
        split.meta["regions"],
        split.species("PR"),
        split.cells("PR", code),
        split.cells("PR", code, month=5, scale=5),
        split.hotspots("PR", code),
    )
    assert got == want
    assert split.meta["hotspots"] is False


def test_split_region_missing_its_files_answers_503(tmp_path):
    make_tables(tmp_path)
    split_by_region(tmp_path)
    (tmp_path / "species_map" / "PR" / "obs.parquet").unlink()
    sm = SpeciesMap(str(tmp_path))
    code = sm.species("PR")["species"][0]["code"]
    with pytest.raises(HTTPException) as e:
        sm.cells("PR", code)
    assert e.value.status_code == 503


def test_locate_finds_the_region_of_the_nearest_surveyed_square(client):
    meta = client.get("/v1/species_map/meta").json()
    region = meta["regions"][0]
    code = client.get(f"/v1/species_map/species?region={region['code']}").json()[
        "species"
    ][0]["code"]
    cell = client.get(
        f"/v1/species_map/cells?region={region['code']}&species={code}"
    ).json()["cells"][0]
    deg = region["cell_deg"]
    # inside a surveyed square
    inside = client.get(
        f"/v1/species_map/locate?latitude={cell['lat'] + deg / 2}&longitude={cell['lon'] + deg / 2}"
    ).json()
    assert inside == {
        "region": region["code"],
        "name": region["name"],
        "area": cell["area"],
        "country": region["code"],
        "country_name": region["name"],
        # tables without areas do not say which state or county this is
        "state": None,
        "state_name": None,
        "county": None,
    }
    # far from every square: nothing mapped there
    nowhere = client.get("/v1/species_map/locate?latitude=-60&longitude=100").json()
    assert nowhere == {"region": None, "name": None, "area": None}
    assert (
        client.get("/v1/species_map/locate?latitude=95&longitude=0").status_code == 400
    )
    # 20 squares (about 44 km) north of a surveyed one: out of reach by default, in reach for
    # a map that is looking from further out
    top = max(
        client.get(
            f"/v1/species_map/cells?region={region['code']}&species={code}"
        ).json()["cells"],
        key=lambda c: c["lat"],
    )
    far = f"latitude={top['lat'] + 20 * deg}&longitude={top['lon']}"
    assert client.get(f"/v1/species_map/locate?{far}").json()["region"] is None
    assert (
        client.get(f"/v1/species_map/locate?{far}&reach_km=80").json()["region"]
        == region["code"]
    )
    assert client.get(f"/v1/species_map/locate?{far}&reach_km=-1").status_code == 400


# --- countries, states and counties -------------------------------------------------------


def make_world(directory):
    """Mexico as two regions (one per state, with counties) and Belize whole, in the layout and
    columns of the worldwide tables. The jay is only in Oaxaca; one square lies astride the
    border between the two states and has a row in each."""
    con = duckdb.connect()
    out = directory / "species_map"
    # region, state, county, cy, cx, n, k of the jay, k of the owl (at night: n 40)
    squares = [
        ("MX-OAX", "MX-OAX", "MX-OAX-001", 850, -4830, 100, 50, 0),
        ("MX-OAX", "MX-OAX", "MX-OAX-001", 851, -4830, 40, 30, 0),
        ("MX-OAX", "MX-OAX", "MX-OAX-002", 860, -4835, 200, 0, 20),
        ("MX-OAX", "MX-OAX", "MX-OAX-002", 870, -4840, 30, 3, 0),
        ("MX-CHP", "MX-CHP", "MX-CHP-009", 870, -4840, 10, 1, 0),
        ("MX-CHP", "MX-CHP", "MX-CHP-009", 840, -4650, 620, 0, 30),
        ("BZ", "BZ-CY", None, 860, -4420, 300, 0, 0),
        ("BZ", "BZ-TOL", None, 805, -4440, 100, 0, 25),
    ]
    con.execute(
        "CREATE TABLE sq (region VARCHAR, state_code VARCHAR, county_code VARCHAR, "
        "cy INTEGER, cx INTEGER, n INTEGER, jay INTEGER, owl INTEGER)"
    )
    con.executemany("INSERT INTO sq VALUES (?,?,?,?,?,?,?,?)", squares)
    con.execute(
        """CREATE TABLE cells AS SELECT region, period, CAST(month AS TINYINT) AS month, cy, cx,
             CASE period WHEN 'day' THEN n ELSE 40 END AS n, 10 AS observers,
             CAST(8 AS FLOAT) AS obs_eff, NULL::VARCHAR AS hotspot, NULL::VARCHAR AS hotspot_id,
             0::BIGINT AS hotspots, coalesce(county_code, state_code) AS county,
             state_code, county_code
           FROM sq, (VALUES ('day'), ('night')) p(period), (VALUES (0), (3)) m(month)"""
    )
    con.execute("""CREATE TABLE obs AS
           SELECT region, 'dwajay1' AS species_code, 'day' AS period, month::TINYINT AS month,
                  cy, cx, jay::BIGINT AS k, 2::BIGINT AS obs_det
             FROM sq, (VALUES (0), (3)) m(month) WHERE jay > 0
           UNION ALL
           SELECT region, 'motowl', 'night', month::TINYINT, cy, cx, owl::BIGINT, 2::BIGINT
             FROM sq, (VALUES (0), (3)) m(month) WHERE owl > 0""")
    con.execute("""CREATE TABLE species AS
           WITH effort AS (SELECT region, sum(n) FILTER (WHERE period = 'day') AS n_day,
                  sum(n) FILTER (WHERE period = 'night') AS n_night
                  FROM cells WHERE month = 0 GROUP BY 1),
                got AS (SELECT region, species_code,
                  coalesce(sum(k) FILTER (WHERE period = 'day'), 0) AS k_day,
                  count(*) FILTER (WHERE period = 'day') AS cells_day,
                  coalesce(sum(k) FILTER (WHERE period = 'night'), 0) AS k_night,
                  count(*) FILTER (WHERE period = 'night') AS cells_night
                  FROM obs WHERE month = 0 GROUP BY 1, 2)
           SELECT region, species_code,
             CASE species_code WHEN 'dwajay1' THEN 'Dwarf Jay' ELSE 'Mottled Owl' END AS common_name,
             'Genus species' AS scientific_name, 'Family' AS family,
             CASE species_code WHEN 'dwajay1' THEN 2.0 ELSE 1.0 END AS taxon_order,
             k_day, n_day, cells_day, k_night, n_night, cells_night,
             CASE species_code WHEN 'dwajay1' THEN 'day' ELSE 'night' END AS period,
             CASE species_code WHEN 'dwajay1' THEN 2 ELSE 900 END AS range_cells,
             CASE WHEN species_code = 'dwajay1' AND region = 'MX-OAX' THEN 0.995 ELSE 0.005 END
               AS region_share,
             CASE species_code WHEN 'dwajay1' THEN 1.0 ELSE 0.3 END AS country_share,
             0.0 AS exotic_share
           FROM got JOIN effort USING (region)""")
    con.execute(
        """CREATE TABLE hot AS SELECT region, 'day' AS period, 0::TINYINT AS month,
             'L' || cy || region AS locality_id, 'Spot ' || cy AS name,
             (cy * 0.02 + 0.01)::FLOAT AS lat, (cx * 0.02 + 0.01)::FLOAT AS lon, n,
             10 AS observers, 8::FLOAT AS obs_eff, state_code, county_code FROM sq"""
    )
    con.execute(
        """CREATE TABLE hot_obs AS SELECT region, 'dwajay1' AS species_code, 'day' AS period,
             0::TINYINT AS month, 'L' || cy || region AS locality_id, jay::BIGINT AS k,
             2::BIGINT AS obs_det FROM sq WHERE jay > 0"""
    )
    for region in ("MX-OAX", "MX-CHP", "BZ"):
        (out / region).mkdir(parents=True)
        for table in ("cells", "obs", "species", "hot", "hot_obs"):
            con.execute(
                f"COPY (SELECT * FROM {table} WHERE region = '{region}') "
                f"TO '{out}/{region}/{table}.parquet' (FORMAT parquet)"
            )
    con.execute(
        f"""COPY (SELECT 'MX-OAX' AS region, 'MX-OAX-001' AS area, 'dwajay1' AS species_code,
              0.992 AS share) TO '{out}/MX-OAX/area_share.parquet' (FORMAT parquet)"""
    )
    con.execute(f"""COPY (SELECT * FROM (VALUES
              ('MX-OAX', 'state', 'MX-OAX', 'Oaxaca', 'MX', 370),
              ('MX-OAX', 'county', 'MX-OAX-001', 'Ixtlán', 'MX-OAX', 140),
              ('MX-OAX', 'county', 'MX-OAX-002', 'Centro', 'MX-OAX', 230),
              ('MX-CHP', 'state', 'MX-CHP', 'Chiapas', 'MX', 630),
              ('MX-CHP', 'county', 'MX-CHP-009', 'Arriaga', 'MX-CHP', 630),
              ('BZ', 'state', 'BZ-CY', 'Cayo', 'BZ', 300),
              ('BZ', 'state', 'BZ-TOL', 'Toledo', 'BZ', 100))
              t(region, level, area, name, parent, checklists),
              (SELECT 5 AS observers, 16.0 AS south, 17.5 AS north, -97.0 AS west, -93.0 AS east))
            TO '{out}/areas.parquet' (FORMAT parquet)""")
    con.execute(
        f"""COPY (SELECT region, name, 'relJul-2026' AS release, 2019 AS first_year,
              2026 AS last_year, 0.02 AS cell_deg, 20 AS min_minutes, 180 AS max_minutes,
              5 AS max_km, checklists, 10 AS observers, 3 AS cells, 2 AS species,
              south, north, west, east, country, country_name FROM (VALUES
              ('MX-OAX', 'Oaxaca', 370, 16.0, 18.0, -98.0, -94.0, 'MX', 'Mexico'),
              ('MX-CHP', 'Chiapas', 630, 15.0, 17.5, -94.0, -91.0, 'MX', 'Mexico'),
              ('BZ', 'Belize', 400, 16.0, 18.5, -89.0, -88.0, 'BZ', 'Belize'))
              t(region, name, checklists, south, north, west, east, country, country_name))
            TO '{out}/regions.parquet' (FORMAT parquet)"""
    )


@pytest.fixture
def world(tmp_path, monkeypatch):
    make_world(tmp_path)
    from cloaca import main

    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    return TestClient(main.Cloaca_App)


def get(client, path, **params):
    response = client.get(f"/v1/species_map/{path}", params=params)
    assert response.status_code == 200, response.text
    return response.json()


def test_meta_lists_the_countries_made_of_several_regions(world):
    meta = get(world, "meta")
    assert {r["code"]: r["country_name"] for r in meta["regions"]} == {
        "BZ": "Belize",
        "MX-CHP": "Mexico",
        "MX-OAX": "Mexico",
    }
    (mexico,) = meta["countries"]
    assert (mexico["code"], mexico["name"]) == ("MX", "Mexico")
    assert mexico["checklists"] == 1000 and mexico["observers"] is None
    assert mexico["bbox"] == [-98.0, 15.0, -91.0, 18.0]


def test_areas_go_down_one_level_at_a_time(world):
    def names(region):
        return [a["name"] for a in get(world, "areas", region=region)["areas"]]

    assert names("MX") == ["Chiapas", "Oaxaca"]
    assert names("MX-OAX") == ["Centro", "Ixtlán"]
    assert names("BZ") == ["Cayo", "Toledo"]
    assert names("MX-OAX-001") == []


def test_a_country_adds_up_its_regions(world):
    owl, jay = get(world, "species", region="MX")["species"]
    # the jay's 84 finds are over every outing in the country, whether or not its state has it
    assert (jay["checklists"], jay["frequency"]) == (84, 0.084)
    assert (owl["period"], owl["checklists"], owl["frequency"]) == ("night", 50, 0.2083)
    assert jay["endemic"]["place"] == "MX" and jay["endemic"]["place_name"] == "Mexico"

    body = get(world, "cells", region="MX", species="dwajay1")
    assert body["totals"]["checklists"] == 1000 and body["totals"]["found"] == 84
    assert body["scale"] == 1 and body["top"] is None and body["bounds"] is None
    # the square astride the border is one square, with the outings of both sides
    (astride,) = [c for c in body["cells"] if c["lat"] == 17.4]
    assert (astride["checklists"], astride["found"], astride["squares"]) == (40, 4, 1)
    season = {s["label"]: s["frequency"] for s in body["season"]}
    assert season["Mar"] == 0.084 and season["Jul"] is None

    pins = get(world, "hotspots", region="MX", species="dwajay1")["hotspots"]
    assert [p["name"] for p in pins] == ["Spot 851", "Spot 850", "Spot 870", "Spot 870"]


def test_a_county_is_part_of_its_region(world):
    (jay,) = get(world, "species", region="MX-OAX-001")["species"]
    assert (jay["checklists"], jay["frequency"], jay["cells"]) == (80, 0.5714, 2)
    assert jay["endemic"]["place"] == "MX-OAX-001"
    assert jay["endemic"]["place_name"] == "Ixtlán"
    owl, jay = get(world, "species", region="MX-OAX-002")["species"]
    assert owl["period"] == "night" and jay["frequency"] == round(3 / 230, 4)
    # nearly all its records are in the other county: endemic to the country, not to this place
    assert jay["endemic"]["place"] == "MX"

    body = get(world, "cells", region="MX-OAX-001", species="dwajay1")
    assert body["totals"]["checklists"] == 140 and len(body["cells"]) == 2
    assert {s["label"]: s["frequency"] for s in body["season"]}["Mar"] == 0.5714
    pins = get(world, "hotspots", region="MX-OAX-001", species="dwajay1")["hotspots"]
    assert [p["name"] for p in pins] == ["Spot 851", "Spot 850"]


def test_a_state_of_a_country_mapped_whole(world):
    (owl,) = get(world, "species", region="BZ-TOL")["species"]
    assert owl["frequency"] == 0.625
    assert get(world, "species", region="BZ-CY")["species"] == []
    assert (
        world.get("/v1/species_map/cells?region=BZ-CY&species=motowl").status_code
        == 404
    )


def test_too_many_squares_come_back_bigger_with_the_best_small_ones(world, monkeypatch):
    fine = get(world, "cells", region="MX", species="dwajay1")
    monkeypatch.setattr(species_map_module, "MAX_SQUARES", 4)
    from cloaca import main

    main.species_map._cells.clear()
    body = get(world, "cells", region="MX", species="dwajay1")
    assert body["scale"] == 5 and body["cell_deg"] == 0.1
    assert body["totals"]["found"] == fine["totals"]["found"]
    # the list is still of real places
    ranked = [c for c in fine["cells"] if "rank" in c]
    assert body["top"] == {"cell_deg": 0.02, "ranked": len(ranked), "cells": ranked}
    # asked for bigger squares outright: they are what was asked for, nothing beside them
    assert get(world, "cells", region="MX", species="dwajay1", scale=5)["top"] is None


def test_bounds_give_the_small_squares_of_one_part(world):
    body = get(
        world,
        "cells",
        region="MX",
        species="dwajay1",
        bounds="-96.65,17.0,-96.55,17.05",
    )
    # widened to whole blocks of 50 squares (1 degree)
    assert body["bounds"] == [-97.0, 17.0, -96.0, 18.0]
    assert sorted(c["lat"] for c in body["cells"]) == [17.0, 17.02, 17.2, 17.4]
    assert body["season"] == [] and body["top"] is None
    pins = get(
        world, "hotspots", region="MX", species="dwajay1", bounds="-93,16,-92,17"
    )
    assert pins["available"] is True and pins["hotspots"] == []
    # west above east is a map across the date line
    across = get(
        world, "cells", region="MX", species="dwajay1", bounds="170,10,-90.5,20"
    )
    assert len(across["cells"]) == len(
        get(world, "cells", region="MX", species="dwajay1")["cells"]
    )
    for bad in ("1,2,3", "a,b,c,d", "0,50,10,40", "-200,0,0,10", "nan,0,1,1"):
        assert (
            world.get(
                f"/v1/species_map/cells?region=MX&species=dwajay1&bounds={bad}"
            ).status_code
            == 400
        )


def test_locate_names_every_level(world):
    got = get(world, "locate", latitude=17.01, longitude=-96.59)
    assert got["region"] == "MX-OAX" and got["name"] == "Oaxaca"
    assert (got["country"], got["country_name"]) == ("MX", "Mexico")
    assert (got["state"], got["county"]) == ("MX-OAX", "MX-OAX-001")
    belize = get(world, "locate", latitude=16.11, longitude=-88.79)
    assert (belize["region"], belize["state"], belize["state_name"]) == (
        "BZ",
        "BZ-TOL",
        "Toledo",
    )
    assert belize["county"] is None


def test_smallest_frame_can_cross_the_date_line():
    assert smallest_frame([(-98, -94), (-94, -91)]) == (-98, -91)
    assert smallest_frame([(166, 179), (-177, -175)]) == (166, 185)
    assert smallest_frame([(10, 20)]) == (10, 20)
    assert smallest_frame([(-10, 50), (0, 5)]) == (-10, 50)


def test_a_country_is_framed_without_its_far_corners():
    def region(code, checklists, *bbox):
        return {"code": code, "checklists": checklists, "bbox": list(bbox)}

    east = region("US-NY", 600, -80, 40, -72, 45)
    west = region("US-CA", 380, -124, 32, -114, 42)
    alaska = region("US-AK", 10, -172, 52, -131, 71)
    hawaii = region("US-HI", 10, -160, 19, -155, 22)
    assert frame_around([east, west, alaska, hawaii]) == (-124, 32, -72, 45)
    # a far corner where a real share of the outings are is part of the country
    assert frame_around([east, west, {**alaska, "checklists": 200}])[0] == -172
    assert frame_around([alaska]) == (-172, 52, -131, 71)


def test_sized_cache_drops_the_least_used_past_its_budget():
    cache, made = SizedCache(10, len), []

    def make(key, n):
        return cache.get((key,), lambda: made.append(key) or "x" * n)

    make("a", 4), make("b", 4), make("a", 4)
    make("c", 4)  # 12 > 10: b was used least recently
    make("a", 4), make("b", 4)
    assert made == ["a", "b", "c", "b"]
    make("huge", 50)  # kept until something else is asked for
    make("huge", 50)
    assert made.count("huge") == 1


# --- what is said beside a percentage: experience, rarity, old and one-person reports ---


def test_experience_needs_a_large_gap_that_is_not_chance():
    assert experience("US-NY", 2.9, 2.1, 300) == {"ratio": 2.9, "place": "US-NY"}
    assert experience("US-NY", 2.2, 2.1, 300) is None  # certain, but not large
    assert experience("US-NY", 4.0, 1.2, 300) is None  # large, but could well be chance
    assert experience("US-NY", 4.0, 2.0, 4) is None  # four people's say-so
    assert experience("US-NY", None, None, None) is None

    # too few birders to say: what holds in the country...
    country = (3.0, 2.5, 80)
    assert experience("MX-OAX", 2.8, 0.7, 4, *country) == {"ratio": 3.0, "place": "MX"}
    assert experience("MX-OAX", None, None, None, *country)["place"] == "MX"
    # ... unless it is plainly not so here
    assert experience("MX-OAX", 1.2, 1.0, 40, *country) is None


def test_a_hotspots_share_splits_by_experience():
    # 12 % overall; newcomers' own outings are few, so the bird's usual gap does most of the work
    split = by_experience(3.0, n=400, k=48, n_new=30, k_new=0, n_exp=250, k_exp=38)
    assert split is not None
    assert split["new"] < 0.05 and 0.13 < split["experienced"] < 0.18
    # newcomers did as well here: nothing to warn about at this place
    assert by_experience(3.0, 400, 72, 150, 27, 150, 30) is None
    assert by_experience(3.0, 400, 7, 30, 0, 250, 7) is None  # too few finds
    # never past 100 %
    high = by_experience(5.0, 100, 80, 60, 40, 40, 40)
    assert high is None or high["experienced"] <= 1


def test_rarity_counts_years_not_reports():
    assert rarity(0b00000010, 2019, 2026, 50_000) == {
        "years": [2020],
        "of": 8,
        "first_year": 2019,
    }
    assert rarity(0b10000010, 2019, 2026, 50_000)["years"] == [2020, 2026]
    assert rarity(0b10010010, 2019, 2026, 50_000) is None
    assert rarity(0b00000010, 2019, 2026, 900) is None  # hardly anybody was looking
    assert rarity(None, 2019, 2026, 50_000) is None
    assert rarity(0, 2019, 2026, 50_000) is None


def test_old_reports_need_later_seasons_with_enough_outings():
    assert is_old(k=105, n=403, n_since=146, seasons_since=3)
    assert not is_old(k=105, n=403, n_since=146, seasons_since=1)  # one bad winter
    assert not is_old(k=3, n=300, n_since=100, seasons_since=3)  # 1.5 to be expected
    assert not is_old(k=5, n=10, n_since=10, seasons_since=3)
    assert season_name(0, 2022) == season_name(6, 2022) == "2022"
    assert season_name(12, 2022) == "2022–23" and season_name(1, 2023) == "2022–23"


def add_who(directory):
    """The columns of newer tables, on the files of make_world."""
    con = duckdb.connect()

    def add(region, table, columns):
        path = f"{directory}/species_map/{region}/{table}.parquet"
        con.execute(
            f"CREATE OR REPLACE TABLE t AS SELECT *, {columns} FROM read_parquet('{path}')"
        )
        con.execute(f"COPY t TO '{path}' (FORMAT parquet)")

    for region in ("MX-OAX", "MX-CHP", "BZ"):
        jay = "species_code = 'dwajay1'"
        add(
            region,
            "species",
            f"""CASE WHEN {jay} AND region = 'MX-OAX' THEN 2.8 END AS gap_ratio,
                CASE WHEN {jay} AND region = 'MX-OAX' THEN 0.7 END AS gap_low,
                CASE WHEN {jay} AND region = 'MX-OAX' THEN 4 END AS gap_birders,
                CASE WHEN {jay} THEN 3.0 END AS country_gap_ratio,
                CASE WHEN {jay} THEN 2.0 END AS country_gap_low,
                CASE WHEN {jay} THEN 60 END AS country_gap_birders,
                CASE WHEN region = 'MX-CHP' THEN 1 ELSE 255 END AS region_years,
                255 AS country_years""",
        )
        add(region, "hot", "(n * 0.2)::INTEGER AS n_new, (n * 0.6)::INTEGER AS n_exp")
        # Spot 851: old; Spot 850: one birder made 40 of the 50 reports
        add(
            region,
            "hot_obs",
            """CASE locality_id WHEN 'L850MX-OAX' THEN 40 ELSE 1 END AS k_top,
               0 AS k_new, (k * 0.8)::INTEGER AS k_exp,
               CASE locality_id WHEN 'L851MX-OAX' THEN 2021 ELSE 2026 END AS last_season,
               CASE locality_id WHEN 'L851MX-OAX' THEN 6 ELSE 0 END AS n_since,
               CASE locality_id WHEN 'L851MX-OAX' THEN 4 ELSE 0 END AS seasons_since""",
        )


def test_marks_and_warnings_come_with_newer_tables(tmp_path, monkeypatch):
    make_world(tmp_path)
    add_who(tmp_path)
    monkeypatch.setattr(species_map_module, "RARE_MIN_CHECKLISTS", 100)
    sm = SpeciesMap(str(tmp_path))
    assert sm.reload_if_changed()

    def marks(region):
        return {
            s["name"]: (s["experience"], s["rarity"])
            for s in sm.species(region)["species"]
        }

    mexico = {"ratio": 3.0, "place": "MX", "place_name": "Mexico"}
    # the state cannot say by itself, and a county gets what its state gets
    for region in ("MX-OAX", "MX-OAX-001", "MX"):
        assert marks(region)["Dwarf Jay"] == (mexico, None)
    assert marks("MX-OAX")["Mottled Owl"] == (None, None)
    assert marks("MX-CHP")["Mottled Owl"][1] == {
        "years": [2019],
        "of": 8,
        "first_year": 2019,
        "place": "MX-CHP",
        "place_name": "Chiapas",
    }
    assert sm.cells("MX-OAX", "dwajay1")["species"]["experience"] == mexico

    pins = sm.hotspots("MX-OAX", "dwajay1")["hotspots"]
    by = {p["name"]: p for p in pins}
    # the best share of all, but none since 2021: after the ones where it is still found
    assert [p["name"] for p in pins] == ["Spot 850", "Spot 870", "Spot 851"]
    assert by["Spot 851"]["old"] == {
        "last": "2021",
        "checklists_since": 6,
        "seasons_since": 4,
    }
    assert "by_experience" not in by["Spot 851"]
    assert by["Spot 850"]["one_birder"] == 40 and "old" not in by["Spot 850"]
    split = by["Spot 850"]["by_experience"]
    assert split["new"] < 0.5 < split["experienced"]
    assert not {"old", "one_birder", "by_experience"} & set(by["Spot 870"])


def test_last_whole_season():
    assert last_whole_season(12, "relNov-2026") == 2025
    assert last_whole_season(1, "relNov-2026") == 2026
    assert last_whole_season(10, "relNov-2026") == 2026
    assert last_whole_season(11, "relNov-2026") == 2025
    assert last_whole_season(0, "relNov-2026") == 2025
    assert last_whole_season(0, "relDec-2026") == 2026
    assert last_whole_season(5, "whatever") is None


def test_moved_on_is_for_strays_only():
    assert moved_on(2023, 2025, 0.0002)
    assert not moved_on(2024, 2025, 0.0002)  # one winter without it
    assert not moved_on(2023, 2025, 0.03)  # regular here: nobody has been to look
    assert not moved_on(2023, None, 0.0002) and not moved_on(2023, 2025, None)


def test_a_stray_nobody_visits_any_more_is_old(tmp_path, monkeypatch):
    make_world(tmp_path)
    add_who(tmp_path)
    file = f"{tmp_path}/species_map/MX-OAX/hot_obs.parquet"
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t AS SELECT * REPLACE (0 AS n_since, 0 AS seasons_since) "
        f"FROM read_parquet('{file}')"
    )
    con.execute(f"COPY t TO '{file}' (FORMAT parquet)")

    def spot_851(sm):
        assert sm.reload_if_changed()
        pins = sm.hotspots("MX-OAX", "dwajay1")["hotspots"]
        whole = sm.hotspots("MX", "dwajay1")["hotspots"]
        likely = sm.likely((-97.5, 15.5, -90, 18.5))["hotspots"]
        return (
            next(p for p in pins if p["name"] == "Spot 851").get("old"),
            next(p for p in whole if p["name"] == "Spot 851").get("old"),
            "Spot 851" in [h["name"] for h in likely],
        )

    # a jay that is regular in the state: still to be expected where nobody has looked
    assert spot_851(SpeciesMap(str(tmp_path))) == (None, None, True)
    monkeypatch.setattr(species_map_module, "STRAY_SHARE", 1.1)
    old = {"last": "2021", "checklists_since": 0, "seasons_since": 0}
    assert spot_851(SpeciesMap(str(tmp_path))) == (old, old, False)


def test_older_tables_have_no_marks(world):
    assert "experience" not in get(world, "species", region="MX-OAX")["species"][0]
    for pin in get(world, "hotspots", region="MX-OAX", species="dwajay1")["hotspots"]:
        assert not {"old", "one_birder", "by_experience"} & set(pin)


def test_likely_and_hotspot_list_birds_place_by_place(tmp_path, monkeypatch):
    make_world(tmp_path)
    add_who(tmp_path)
    from cloaca import main

    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    client = TestClient(main.Cloaca_App)

    # both states and Belize reach into this box; only Oaxaca and Chiapas have jays
    body = get(client, "likely", bounds="-97.5,15.5,-87,18.5")
    assert [s["name"] for s in body["species"]] == ["Dwarf Jay"]
    assert body["species"][0]["experience"]["ratio"] == 3.0
    spots = {h["name"]: h for h in body["hotspots"]}
    # one report is not enough (Chiapas's half of Spot 870), and old ones are no reason to go
    assert set(spots) == {"Spot 850", "Spot 870"}
    assert spots["Spot 850"]["birds"] == [[0, 50]]
    assert spots["Spot 850"]["day"] == 100 and spots["Spot 850"]["night"] is None
    assert spots["Spot 850"]["state"] == "MX-OAX"
    assert spots["Spot 850"]["county_name"] == "Ixtlán"
    assert not body["capped"]

    # the busiest ones when there are too many
    monkeypatch.setattr(species_map_module, "MAX_LIKELY_HOTSPOTS", 1)
    body = get(client, "likely", bounds="-97.5,15.5,-90,18.5")
    assert [h["name"] for h in body["hotspots"]] == ["Spot 850"]

    # eBird's ids are digits only
    path = tmp_path / "species_map" / "MX-OAX"
    con = duckdb.connect()
    for table in ("hot", "hot_obs"):
        file = f"{path}/{table}.parquet"
        con.execute(
            "CREATE OR REPLACE TABLE t AS SELECT * REPLACE "
            f"(replace(locality_id, 'MX-OAX', '') AS locality_id) FROM read_parquet('{file}')"
        )
        con.execute(f"COPY t TO '{file}' (FORMAT parquet)")
    body = get(client, "hotspot", id="L851", latitude=17.03, longitude=-96.59)
    assert body["name"] == "Spot 851" and body["release"] == "relJul-2026"
    [jay] = body["birds"]
    assert (jay["found"], jay["checklists"], jay["frequency"]) == (30, 40, 0.75)
    assert jay["old"]["last"] == "2021" and jay["endemic"]["level"] == "endemic"


def test_busiest_counts_the_birds_common_at_each_hotspot(tmp_path, monkeypatch):
    make_world(tmp_path)
    from cloaca import main

    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    client = TestClient(main.Cloaca_App)
    everywhere = "-98,15,-87,19"

    body = get(client, "busiest", bounds=everywhere)
    spots = [(h["name"], h["outings"], h["species"]) for h in body["hotspots"]]
    # the busiest first, also those where nothing is common
    assert spots == [
        ("Spot 840", 620, 0),
        ("Spot 860", 300, 0),
        ("Spot 860", 200, 0),
        ("Spot 805", 100, 0),
        ("Spot 850", 100, 1),
        ("Spot 851", 40, 1),
        ("Spot 870", 30, 1),
        ("Spot 870", 10, 1),
    ]
    assert not body["capped"] and body["common_share"] == 0.05

    # only what is in view
    body = get(client, "busiest", bounds="-96.7,16.95,-96.5,17.05")
    assert {h["name"] for h in body["hotspots"]} == {"Spot 850", "Spot 851"}
    # nowhere near a mapped region
    assert get(client, "busiest", bounds="10,40,11,41")["hotspots"] == []

    # a bird seen on fewer outings than that is not common there
    monkeypatch.setattr(species_map_module, "COMMON_SHARE", 0.6)
    monkeypatch.setattr(species_map_module, "MAX_BUSIEST_HOTSPOTS", 6)
    client = TestClient(main.Cloaca_App)
    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    body = get(client, "busiest", bounds=everywhere)
    assert body["capped"] and len(body["hotspots"]) == 6
    assert [h["name"] for h in body["hotspots"] if h["species"]] == ["Spot 851"]


def test_busiest_leaves_out_birds_that_stopped_turning_up(tmp_path, monkeypatch):
    make_world(tmp_path)
    add_who(tmp_path)
    from cloaca import main

    monkeypatch.setattr(main, "species_map", SpeciesMap(str(tmp_path)))
    client = TestClient(main.Cloaca_App)
    body = get(client, "busiest", bounds="-96.7,16.95,-96.5,17.05")
    # Spot 851's jays were last seen in 2021
    assert {h["name"]: h["species"] for h in body["hotspots"]} == {
        "Spot 850": 1,
        "Spot 851": 0,
    }


def test_likely_and_hotspot_refuse_bad_input(world):
    for path, params in (
        ("busiest", {}),
        ("busiest", {"bounds": "-97,15,-90,18", "month": 13}),
        ("likely", {}),
        ("likely", {"bounds": ""}),
        ("likely", {"bounds": "1,2,3"}),
        ("likely", {"bounds": "-97,15,-90,18", "month": 13}),
        ("hotspot", {"id": "x'", "latitude": 17, "longitude": -96}),
        ("hotspot", {"id": "L1", "latitude": 95, "longitude": -96}),
    ):
        status = world.get(f"/v1/species_map/{path}", params=params).status_code
        assert status in (400, 422), (path, params)
    missing = {"id": "L999", "latitude": 17.01, "longitude": -96.59}
    assert world.get("/v1/species_map/hotspot", params=missing).status_code == 404
