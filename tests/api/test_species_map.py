"""The species-map endpoints over a tiny synthetic set of tables in the documented shape.

The cells are chosen so each guard has something to do: a heavily birded cell where the bird is
scarce, a well-covered cell where it is common, a 6-for-6 cell, one person's patch, a
well-covered cell where it was never found, and a barely visited one.
"""

import duckdb
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from cloaca.species_map import (
    SpeciesMap,
    endemism,
    place_name,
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
    con.execute(
        """CREATE TABLE regions AS SELECT 'PR' AS region, 'Puerto Rico' AS name,
           'relJul-2026' AS release, 2019 AS first_year, 2026 AS last_year, 0.02 AS cell_deg,
           20 AS min_minutes, 180 AS max_minutes, 5 AS max_km, 4448 AS checklists,
           4000 AS checklists_day, 700 AS observers, 6 AS cells, 2 AS species,
           17.88 AS south, 18.54 AS north, -67.96 AS west, -65.22 AS east"""
    )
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
    con.execute(
        """CREATE TABLE species AS SELECT * FROM (VALUES
           ('PR','purtod1','Puerto Rican Tody','Todus mexicanus',100.0,'Todies',
            1316.0,4448.0,4.0,0.0,40.0,0.0,'day'),
           ('PR','prsowl','Puerto Rican Owl','Gymnasio nudipes',50.0,'Owls',
            12.0,4448.0,1.0,30.0,40.0,1.0,'night'))
           t(region, species_code, common_name, scientific_name, taxon_order, family,
             k_day, n_day, cells_day, k_night, n_night, cells_night, period)"""
    )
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
    con.execute(
        f"""COPY (SELECT * FROM (VALUES
              ('PR','day',0,'L1','Popular Lagoon',18.01,-67.0,3000,400,120.0),
              ('PR','day',0,'L2','Dry Forest',18.03,-67.0,600,300,90.0),
              ('PR','day',0,'L9','Quiet Trail',18.05,-67.0,6,5,4.5),
              ('PR','day',0,'L5','Salt Flats',18.09,-67.0,200,80,30.0))
              t(region, period, month, locality_id, name, lat, lon, n, observers, obs_eff))
            TO '{tmp_path}/species_map_hot.parquet' (FORMAT parquet)"""
    )
    con.execute(
        f"""COPY (SELECT * FROM (VALUES
              ('PR','purtod1','day',0,'L1',300,150),
              ('PR','purtod1','day',0,'L2',510,260),
              ('PR','purtod1','day',0,'L9',6,5))
              t(region, species_code, period, month, locality_id, k, obs_det))
            TO '{tmp_path}/species_map_hot_obs.parquet' (FORMAT parquet)"""
    )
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
