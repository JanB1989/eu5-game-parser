from __future__ import annotations

from pathlib import Path

import pytest

from eu5gameparser.domain.defines import load_define_data
from eu5gameparser.domain.food_economics import load_food_economics_data


def test_load_define_data_reads_loading_screen_define_groups(tmp_path: Path) -> None:
    load_order = _fixture_load_order(tmp_path)

    data = load_define_data(profile="merged_default", load_order_path=load_order)

    assert data.numeric_value("NMarket", "FOOD_PRICE") == 0.12
    assert data.numeric_value("NLocation", "SUBSISTENCE_AGRICULTURE") == 1.2
    row = data.defines.filter(data.defines["name"] == "FOOD_PRICE").row(0, named=True)
    assert row["group"] == "NMarket"
    assert row["source_mod"] == "Test Mod"


def test_food_economics_derives_scenarios_and_worker_costs(tmp_path: Path) -> None:
    load_order = _fixture_load_order(tmp_path)

    data = load_food_economics_data(profile="merged_default", load_order_path=load_order)

    scenario_prices = {
        row["scenario"]: row["food_price"]
        for row in data.food_price_scenarios.to_dicts()
    }
    assert scenario_prices == {
        "cheap_50": pytest.approx(0.06),
        "base_100": pytest.approx(0.12),
        "expensive_150": pytest.approx(0.18),
    }
    food_revenue_multipliers = {
        row["scenario"]: row["output_multiplier"]
        for row in data.good_output_modifier_scenarios.filter(
            data.good_output_modifier_scenarios["good"] == "food_revenue"
        ).to_dicts()
    }
    assert food_revenue_multipliers == {
        "cheap_50": pytest.approx(0.5),
        "base_100": pytest.approx(1.0),
        "expensive_150": pytest.approx(1.5),
    }
    food_revenue_price = data.fixed_good_prices.filter(
        (data.fixed_good_prices["good"] == "food_revenue")
        & (data.fixed_good_prices["age"] == "age_1_traditions")
    ).row(0, named=True)
    assert food_revenue_price["fixed_price"] == pytest.approx(0.12)

    laborer_costs = {
        row["scenario"]: row
        for row in data.pop_food_costs.filter(data.pop_food_costs["pop_type"] == "laborers").to_dicts()
    }
    assert laborer_costs["cheap_50"]["effective_pop_food_consumption"] == pytest.approx(2.5)
    assert laborer_costs["base_100"]["effective_pop_food_consumption"] == pytest.approx(2.0)
    assert laborer_costs["expensive_150"]["effective_pop_food_consumption"] == pytest.approx(1.9)

    peasant_base = data.unemployed_peasant_food_balance.filter(
        data.unemployed_peasant_food_balance["scenario"] == "base_100"
    ).row(0, named=True)
    assert peasant_base["subsistence_food_output"] == pytest.approx(1.2)
    assert peasant_base["net_food_output"] == pytest.approx(0.2)
    assert peasant_base["net_gold"] == pytest.approx(0.024)

    building_base_costs = {
        row["building"]: row
        for row in data.building_worker_food_costs.filter(
            data.building_worker_food_costs["scenario"] == "base_100"
        ).to_dicts()
    }
    assert building_base_costs["workshop"]["worker_food_gold"] == pytest.approx(0.48)
    assert building_base_costs["market"]["employment_size"] == pytest.approx(3.0)
    assert building_base_costs["market"]["worker_food_gold"] == pytest.approx(0.72)

    method_base_costs = {
        (row["building"], row["production_method"]): row
        for row in data.production_method_food_costs.filter(
            data.production_method_food_costs["scenario"] == "base_100"
        ).to_dicts()
    }
    assert method_base_costs[("workshop", "pm_tools")]["slot_share"] == pytest.approx(1.0 / 3.0)
    assert method_base_costs[("workshop", "pm_tools")]["allocated_worker_food_gold"] == pytest.approx(0.16)
    assert method_base_costs[("workshop", "pm_cloth")]["slot_share"] == pytest.approx(2.0 / 3.0)
    assert method_base_costs[("workshop", "pm_cloth")]["allocated_worker_food_gold"] == pytest.approx(0.32)
    assert method_base_costs[("market", "global_method")]["slot_share"] == pytest.approx(1.0)
    assert method_base_costs[("market", "global_method")]["allocated_worker_food_gold"] == pytest.approx(0.72)


def _fixture_load_order(tmp_path: Path) -> Path:
    vanilla = tmp_path / "vanilla"
    mod = tmp_path / "mod"
    _write(
        vanilla / "game" / "loading_screen" / "common" / "defines" / "00_defines.txt",
        """
NMarket = {
    FOOD_PRICE = 0.10
}

NLocation = {
    SUBSISTENCE_AGRICULTURE = 1.2
}
""",
    )
    _write(
        mod / "loading_screen" / "common" / "defines" / "mod_defines.txt",
        """
TRY_REPLACE:NMarket = {
    FOOD_PRICE = 0.12
}
""",
    )
    _write(
        vanilla / "game" / "in_game" / "common" / "pop_types" / "00_default.txt",
        """
peasants = {
    pop_food_consumption = 1
}

laborers = {
    pop_food_consumption = 2
}
""",
    )
    _write(
        vanilla / "game" / "main_menu" / "common" / "static_modifiers" / "location.txt",
        """
cheap_food_in_location = {
    local_food_revenue_output_modifier = -2.0
    local_peasants_food_consumption = 0.4
    local_laborers_food_consumption = 1.0
}

expensive_food_in_location = {
    local_food_revenue_output_modifier = 2.0
    local_peasants_food_consumption = -0.2
    local_laborers_food_consumption = -0.2
}
""",
    )
    _write(
        vanilla / "game" / "in_game" / "common" / "age" / "00_age.txt",
        """
age_1_traditions = {
    price_stability = 0.1
    max_price = 3
}
""",
    )
    _write(
        vanilla / "game" / "main_menu" / "common" / "script_values" / "values.txt",
        """
special_workers = 3
""",
    )
    _write(
        vanilla / "game" / "in_game" / "common" / "goods" / "00_goods.txt",
        """
grain = {
    default_market_price = 2
}

tools = {
    default_market_price = 3
}

cloth = {
    default_market_price = 5
}

food_revenue = {
    default_market_price = 1.2
}
""",
    )
    _write(
        vanilla / "game" / "in_game" / "common" / "production_methods" / "00_methods.txt",
        """
global_method = {
    grain = 2
    produced = tools
    output = 4
}
""",
    )
    _write(
        vanilla / "game" / "in_game" / "common" / "building_types" / "00_buildings.txt",
        """
workshop = {
    pop_type = laborers
    employment_size = 2
    unique_production_methods = {
        pm_tools = {
            grain = 1
            produced = tools
            output = 1
        }
    }
    unique_production_methods = {
        pm_cloth = {
            produced = cloth
            output = 2
        }
    }
}

market = {
    pop_type = laborers
    employment_size = special_workers
    possible_production_methods = {
        global_method
    }
}
""",
    )
    load_order = tmp_path / "load_order.toml"
    load_order.write_text(
        f"""
[paths]
vanilla_root = "{vanilla.as_posix()}"

[[mods]]
id = "test_mod"
name = "Test Mod"
root = "{mod.as_posix()}"

[profiles]
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )
    return load_order


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.strip(), encoding="utf-8")
