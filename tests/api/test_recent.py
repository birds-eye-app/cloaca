from types import SimpleNamespace as NS

import pytest

from cloaca.api import recent


def obs(code, sci, loc, name="Somewhere", lat=17.0, lng=-96.7):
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
            country_code="MX",
            subnational1_code="MX-OAX",
            subnational2_code="MX-OAX-067",
        ),
        NS(
            loc_id="L2",
            country_code="MX",
            subnational1_code="MX-OAX",
            subnational2_code="MX-OAX-067",
        ),
        NS(
            loc_id="L3",
            country_code="MX",
            subnational1_code="MX-PUE",
            subnational2_code=None,
        ),
    ]
    near = [
        obs("dwajay1", "Cyanolyca nanus", "L1"),
        obs("rocpig", "Columba livia", "L1"),
        obs("bkvori", "Icterus wagleri", "L900"),
    ]
    region = [
        obs("dwajay1", "Cyanolyca nanus", "L1"),
        obs("oaxspa1", "Aimophila notosticta", "L777"),
    ]

    def by_species(kw):
        return [
            obs(kw["species_code"], "Cyanolyca nanus", "L1"),
            obs(kw["species_code"], "Cyanolyca nanus", "L2"),
        ]

    client = NS(
        ref=NS(
            hotspot=NS(geo=FakeList(hotspots, calls, "hotspots")),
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
    assert set(rows) == {("dwajay1", "L1"), ("bkvori", "L900"), ("oaxspa1", "L777")}
    jay = rows[("dwajay1", "L1")]
    assert (jay["country"], jay["state"], jay["county_name"]) == (
        "MX",
        "MX-OAX",
        "Oaxaca de Juarez",
    )
    # a personal location: eBird does not say where it is
    assert rows[("bkvori", "L900")]["state"] is None
    # from the state feed, at a hotspot beyond the radius: the state is known, the county is not
    far = rows[("oaxspa1", "L777")]
    assert (far["state"], far["county"], far["nearby"]) == ("MX-OAX", None, False)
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
