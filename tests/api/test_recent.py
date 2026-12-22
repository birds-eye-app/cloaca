from types import SimpleNamespace as NS

import pytest

from cloaca.api import recent


def obs(
    code, sci, loc, name="Somewhere", lat=17.0, lng=-96.7
):  # L900: far from any hotspot
    return NS(
        species_code=code,
        com_name=code.title(),
        sci_name=sci,
        loc_id=loc,
        loc_name=name,
        lat=lat,
        lng=lng,
        obs_dt="2026-12-20 07:30",
    )


class FakeList:
    def __init__(self, value, calls, name):
        self.value, self.calls, self.name = value, calls, name

    async def list(self, **kwargs):
        self.calls.append((self.name, kwargs))
        return self.value(kwargs) if callable(self.value) else self.value

    retrieve = list


@pytest.fixture
def ebird(monkeypatch):
    calls = []
    hotspots = [
        NS(
            loc_id="L1",
            lat=17.0,
            lng=-96.7,
            country_code="MX",
            subnational1_code="MX-OAX",
            subnational2_code="MX-OAX-067",
        ),
        NS(
            loc_id="L2",
            lat=17.3,
            lng=-96.7,
            country_code="MX",
            subnational1_code="MX-OAX",
            subnational2_code="MX-OAX-067",
        ),
        NS(
            loc_id="L3",
            lat=18.5,
            lng=-97.5,
            country_code="MX",
            subnational1_code="MX-PUE",
            subnational2_code=None,
        ),
    ]
    near = [
        obs("dwajay1", "Cyanolyca nanus", "L1"),
        obs("rocpig", "Columba livia", "L1"),
        obs("bkvori", "Icterus wagleri", "L900", lat=17.02),
        obs("grnjay", "Cyanocorax yncas", "L901", lat=16.5),
    ]
    region = [
        obs("dwajay1", "Cyanolyca nanus", "L1"),
        obs("oaxspa1", "Aimophila notosticta", "L777", lat=15.9),
    ]

    def by_species(kw):
        return [
            obs(kw["species_code"], "Cyanolyca nanus", "L1"),
            obs(kw["species_code"], "Cyanolyca nanus", "L2"),
        ]

    client = NS(
        ref=NS(
            hotspot=NS(
                geo=FakeList(hotspots, calls, "hotspots"),
                list=FakeList(
                    [
                        NS(
                            loc_id="L777",
                            lat=15.9,
                            lng=-96.7,
                            country_code="MX",
                            subnational1_code="MX-OAX",
                            subnational2_code="MX-OAX-900",
                        )
                    ],
                    calls,
                    "state hotspots",
                ).list,
            ),
            region=NS(
                list=FakeList(
                    [NS(code="MX-OAX-067", name="Oaxaca de Juarez")], calls, "counties"
                )
            ),
        ),
        data=NS(
            observations=NS(
                geo=NS(recent=FakeList(near, calls, "near")),
                recent=FakeList(region, calls, "region"),
                nearest=NS(geo_species=FakeList(by_species, calls, "species")),
            )
        ),
    )

    async def taxon(code):
        return NS(taxon_order=100, species_code=code)

    monkeypatch.setattr(recent, "get_phoebe_client", lambda: client)
    monkeypatch.setattr(recent, "get_taxonomy_info_for_species_code", taxon)
    recent.clear_recent_cache()
    return calls


@pytest.mark.asyncio
async def test_nearby_places_each_sighting_and_adds_the_rest_of_the_state(ebird):
    out = await recent.nearby(17.07, -96.72)
    assert (out["latitude"], out["longitude"], out["state"]) == (17.0, -96.5, "MX-OAX")
    rows = {(r["species_code"], r["location_id"]): r for r in out["observations"]}
    # the plain rock pigeon is dropped; the regional copy of a sighting already listed is not repeated
    assert set(rows) == {
        ("dwajay1", "L1"),
        ("bkvori", "L900"),
        ("grnjay", "L901"),
        ("oaxspa1", "L777"),
    }
    jay = rows[("dwajay1", "L1")]
    assert (jay["country"], jay["state"], jay["county_name"]) == (
        "MX",
        "MX-OAX",
        "Oaxaca de Juarez",
    )
    assert jay["place_exact"] is True
    # a personal location 2 km from a hotspot takes that hotspot's place, and says so
    oriole = rows[("bkvori", "L900")]
    assert (oriole["county_name"], oriole["place_exact"]) == ("Oaxaca de Juarez", False)
    # one with no hotspot within 10 km stays unplaced
    lost = rows[("grnjay", "L901")]
    assert (lost["state"], lost["place_exact"]) == (None, None)
    # from the state feed, at a hotspot beyond the radius: placed from the state's hotspot list
    far = rows[("oaxspa1", "L777")]
    assert (far["state"], far["county"], far["nearby"], far["place_exact"]) == (
        "MX-OAX",
        "MX-OAX-900",
        False,
        True,
    )
    assert jay["nearby"] is True

    before = len(ebird)
    assert await recent.nearby(17.2, -96.6) == out  # same half-degree square: cached
    assert len(ebird) == before


@pytest.mark.asyncio
async def test_species_is_capped_and_cached(ebird):
    codes = [f"sp{i:03d}" for i in range(60)] + ["bad code!"]
    out = await recent.species(17.0, -96.5, codes)
    assert len(out["species"]) == recent.MAX_SPECIES_PER_CALL
    assert len(out["observations"]) == 2 * recent.MAX_SPECIES_PER_CALL
    assert (
        sum(1 for name, _ in ebird if name == "species") == recent.MAX_SPECIES_PER_CALL
    )
    await recent.species(17.0, -96.5, codes[:5])
    assert (
        sum(1 for name, _ in ebird if name == "species") == recent.MAX_SPECIES_PER_CALL
    )


@pytest.mark.asyncio
async def test_a_rate_limit_stops_the_lookups_instead_of_failing_the_request(
    ebird, monkeypatch
):
    client = recent.get_phoebe_client()
    asked = []

    async def limited(**kwargs):
        asked.append(kwargs["species_code"])
        if len(asked) > 2:
            raise RuntimeError("Client error '429 Too Many Requests'")
        return [obs(kwargs["species_code"], "Cyanolyca nanus", "L1")]

    monkeypatch.setattr(client.data.observations.nearest.geo_species, "list", limited)
    out = await recent.species(17.0, -96.5, [f"sp{i:03d}" for i in range(10)])
    assert len(out["observations"]) == 2
    assert len(out["missed"]) == 8
    # after the 429 nothing more was sent to eBird
    assert len(asked) <= 2 + recent.SPECIES_CALLS_AT_ONCE


@pytest.mark.asyncio
async def test_current_species_lists_species_only(monkeypatch):
    async def taxonomy():
        return {
            "dwajay1": NS(category="species", sci_name="Cyanolyca nanus"),
            "x00001": NS(category="hybrid", sci_name="Anas platyrhynchos x rubripes"),
            "blujay": NS(category="species", sci_name="Cyanocitta cristata"),
        }

    monkeypatch.setattr(recent, "fetch_ebird_taxonomy_with_cache", taxonomy)
    assert await recent.current_species() == {
        "count": 2,
        "scientific_names": ["Cyanocitta cristata", "Cyanolyca nanus"],
    }
