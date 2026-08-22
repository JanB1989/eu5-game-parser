from dataclasses import replace

import polars as pl

from eu5gameparser.savegame import population_snapshot_frame
from eu5gameparser.savegame.exporter import (
    POP_TYPES,
    SavegameTables,
    _dict_to_block,
    _unemployed_by_pop,
)


def test_population_snapshot_reconciles_peasant_employment() -> None:
    empty = pl.DataFrame()
    tables = SavegameTables(
        **{name: empty for name in SavegameTables.__dataclass_fields__}
    )
    location = {
        "location_id": 2,
        "slug": "norrtalje",
        "total_population": 10.0,
        "population_peasants": 10.0,
        "employed_peasants": 999.0,
        "unemployed_peasants": 5.0,
        **{f"population_{pop_type}": 0.0 for pop_type in POP_TYPES},
    }
    location["population_peasants"] = 10.0
    tables = replace(
        tables,
        save_metadata=pl.DataFrame([{"date": "1337.1.1", "path": "fixture.eu5"}]),
        locations=pl.DataFrame([location]),
    )

    snapshot = population_snapshot_frame(tables)

    assert snapshot.item(0, "employed_peasants") == 5.0
    assert snapshot.item(0, "unemployed_peasants") == 5.0
    assert "reported_unemployed_peasants" not in snapshot.columns
    assert "rgo_employed_peasants" not in snapshot.columns


def test_unemployed_peasants_include_post_cache_assimilation_and_levies() -> None:
    location = _dict_to_block(
        {
            "population": {
                "pop_stats": {
                    "peasants": {
                        "unemployed": 12.0,
                        "changes": {
                            "Starvation": -1.0,
                            "Assimilation": -4.0,
                            "LeviesOut": -3.0,
                        },
                    },
                    "laborers": {
                        "unemployed": 7.0,
                        "changes": {"Assimilation": 4.0},
                    },
                }
            }
        }
    )

    unemployed = _unemployed_by_pop(location)

    assert unemployed["peasants"] == 5.0
    assert unemployed["laborers"] == 7.0

    exhausted = _dict_to_block(
        {
            "population": {
                "pop_stats": {
                    "peasants": {
                        "unemployed": 2.0,
                        "changes": {"Assimilation": -4.0},
                    }
                }
            }
        }
    )
    assert _unemployed_by_pop(exhausted)["peasants"] == 0.0
