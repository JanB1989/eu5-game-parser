from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
import json

from eu5gameparser.clausewitz.syntax import CList, Value
from eu5gameparser.config import ParserConfig
from eu5gameparser.domain._modifier_blocks import resolve_profile
from eu5gameparser.domain.ages import AgeData, load_age_data
from eu5gameparser.domain.buildings import BuildingData, load_building_data
from eu5gameparser.domain.defines import DefineData, load_define_data
from eu5gameparser.domain.goods import GoodsData, load_goods_data
from eu5gameparser.domain.pop_types import PopTypeData, load_pop_type_data
from eu5gameparser.domain.static_modifiers import StaticModifierData, load_static_modifier_data
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH, DataProfile, MergedDirectory, load_merged_directory

BASE_FOOD_PRICE_DEFINE = ("NMarket", "FOOD_PRICE")
SUBSISTENCE_AGRICULTURE_DEFINE = ("NLocation", "SUBSISTENCE_AGRICULTURE")
CHEAP_FOOD_MODIFIER = "cheap_food_in_location"
EXPENSIVE_FOOD_MODIFIER = "expensive_food_in_location"
PEASANT_POP_TYPE = "peasants"

SCENARIOS = (
    {
        "scenario": "cheap_50",
        "food_price_multiplier": 0.5,
        "modifier_name": CHEAP_FOOD_MODIFIER,
        "modifier_scale": 0.25,
    },
    {
        "scenario": "base_100",
        "food_price_multiplier": 1.0,
        "modifier_name": None,
        "modifier_scale": 0.0,
    },
    {
        "scenario": "expensive_150",
        "food_price_multiplier": 1.5,
        "modifier_name": EXPENSIVE_FOOD_MODIFIER,
        "modifier_scale": 0.25,
    },
)


@dataclass(frozen=True)
class FoodEconomicsData:
    food_price_scenarios: pl.DataFrame
    good_output_modifier_scenarios: pl.DataFrame
    fixed_good_prices: pl.DataFrame
    pop_food_costs: pl.DataFrame
    unemployed_peasant_food_balance: pl.DataFrame
    building_worker_food_costs: pl.DataFrame
    production_method_food_costs: pl.DataFrame
    warnings: list[str] = field(default_factory=list)


def load_food_economics_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
    define_data: DefineData | None = None,
    age_data: AgeData | None = None,
    goods_data: GoodsData | None = None,
    pop_type_data: PopTypeData | None = None,
    building_data: BuildingData | None = None,
    static_modifier_data: StaticModifierData | None = None,
) -> FoodEconomicsData:
    profile_config = resolve_profile(config, profile, load_order_path)
    define_data = define_data or load_define_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    age_data = age_data or load_age_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    goods_data = goods_data or load_goods_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    pop_type_data = pop_type_data or load_pop_type_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    building_data = building_data or load_building_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    static_modifier_data = static_modifier_data or load_static_modifier_data(
        config,
        profile=profile_config,
        load_order_path=load_order_path,
    )
    script_values_dir = load_merged_directory(
        profile_config,
        "script_values",
        scope="main_menu",
        include_scalars=True,
    )
    script_values = _load_script_values(script_values_dir)

    base_food_price = define_data.numeric_value(*BASE_FOOD_PRICE_DEFINE)
    subsistence_agriculture = define_data.numeric_value(*SUBSISTENCE_AGRICULTURE_DEFINE)
    warnings = [
        *define_data.warnings,
        *age_data.warnings,
        *goods_data.warnings,
        *static_modifier_data.warnings,
        *script_values_dir.warnings,
    ]
    if base_food_price is None:
        warnings.append("missing numeric define NMarket.FOOD_PRICE")
    if subsistence_agriculture is None:
        warnings.append("missing numeric define NLocation.SUBSISTENCE_AGRICULTURE")

    scenarios = _food_price_scenarios(base_food_price)
    output_modifier_scenarios = _good_output_modifier_scenarios(
        scenarios,
        static_modifier_data,
    )
    fixed_good_prices = _fixed_good_prices(
        goods_data.goods,
        age_data.ages,
        output_modifier_scenarios,
    )
    pop_costs = _pop_food_costs(
        pop_type_data.pop_types,
        scenarios,
        static_modifier_data,
    )
    unemployed_peasants = _unemployed_peasant_food_balance(
        pop_costs,
        subsistence_agriculture,
    )
    building_worker_costs = _building_worker_food_costs(
        building_data.buildings,
        pop_costs,
        script_values,
    )
    method_costs, method_warnings = _production_method_food_costs(
        building_data.buildings,
        building_data.production_methods,
        building_worker_costs,
    )
    warnings.extend(method_warnings)

    return FoodEconomicsData(
        food_price_scenarios=scenarios,
        good_output_modifier_scenarios=output_modifier_scenarios,
        fixed_good_prices=fixed_good_prices,
        pop_food_costs=pop_costs,
        unemployed_peasant_food_balance=unemployed_peasants,
        building_worker_food_costs=building_worker_costs,
        production_method_food_costs=method_costs,
        warnings=warnings,
    )


def _food_price_scenarios(base_food_price: float | None) -> pl.DataFrame:
    rows = []
    for scenario in SCENARIOS:
        multiplier = float(scenario["food_price_multiplier"])
        rows.append(
            {
                "scenario": scenario["scenario"],
                "food_price_multiplier": multiplier,
                "food_price": None if base_food_price is None else base_food_price * multiplier,
                "modifier_name": scenario["modifier_name"],
                "modifier_scale": float(scenario["modifier_scale"]),
            }
        )
    return pl.DataFrame(rows, schema=_food_price_scenario_schema())


def _good_output_modifier_scenarios(
    scenarios: pl.DataFrame,
    static_modifier_data: StaticModifierData,
) -> pl.DataFrame:
    goods = _food_price_output_modifier_goods(static_modifier_data)
    rows = []
    for good in goods:
        modifier_key = f"local_{good}_output_modifier"
        for scenario in scenarios.to_dicts():
            modifier_name = _optional_string(scenario.get("modifier_name"))
            modifier = (
                0.0
                if modifier_name is None
                else static_modifier_data.modifier_baseline(modifier_name, None, modifier_key)
            )
            modifier_scale = float(scenario["modifier_scale"] or 0.0)
            output_multiplier = max(1.0 + (modifier * modifier_scale), 0.0)
            rows.append(
                {
                    "good": good,
                    "scenario": scenario["scenario"],
                    "modifier_name": modifier_name,
                    "modifier_key": modifier_key,
                    "food_price": _optional_float(scenario.get("food_price")),
                    "modifier_scale": modifier_scale,
                    "output_modifier": modifier,
                    "output_multiplier": output_multiplier,
                }
            )
    return pl.DataFrame(rows, schema=_good_output_modifier_scenario_schema())


def _food_price_output_modifier_goods(static_modifier_data: StaticModifierData) -> list[str]:
    goods: set[str] = set()
    for row in static_modifier_data.static_modifiers.to_dicts():
        if row.get("name") not in {CHEAP_FOOD_MODIFIER, EXPENSIVE_FOOD_MODIFIER}:
            continue
        try:
            modifiers = json.loads(row.get("modifiers") or "{}")
        except json.JSONDecodeError:
            continue
        if not isinstance(modifiers, dict):
            continue
        for key, value in modifiers.items():
            if not key.startswith("local_") or not key.endswith("_output_modifier"):
                continue
            if _optional_float(value) == 0.0:
                continue
            goods.add(key.removeprefix("local_").removesuffix("_output_modifier"))
    return sorted(goods)


def _fixed_good_prices(
    goods: pl.DataFrame,
    ages: pl.DataFrame,
    output_modifier_scenarios: pl.DataFrame,
) -> pl.DataFrame:
    output_goods = sorted(
        {
            str(row["good"])
            for row in output_modifier_scenarios.select("good").unique().to_dicts()
        }
    )
    goods_by_name = {
        str(row["name"]): row
        for row in goods.select("name", "default_market_price").to_dicts()
    }
    rows = []
    for good in output_goods:
        good_row = goods_by_name.get(good, {})
        default_market_price = _optional_float(good_row.get("default_market_price"))
        for age in ages.select("name", "price_stability").to_dicts():
            price_stability = _optional_float(age.get("price_stability"))
            rows.append(
                {
                    "good": good,
                    "age": age["name"],
                    "default_market_price": default_market_price,
                    "price_stability": price_stability,
                    "fixed_price": _multiply_or_none(default_market_price, price_stability),
                }
            )
    return pl.DataFrame(rows, schema=_fixed_good_price_schema())


def _pop_food_costs(
    pop_types: pl.DataFrame,
    scenarios: pl.DataFrame,
    static_modifier_data: StaticModifierData,
) -> pl.DataFrame:
    rows = []
    for pop in pop_types.select("name", "pop_food_consumption").to_dicts():
        pop_type = str(pop["name"])
        base_consumption = _optional_float(pop.get("pop_food_consumption"))
        for scenario in scenarios.to_dicts():
            modifier = _pop_food_consumption_modifier(
                static_modifier_data,
                str(scenario["modifier_name"]) if scenario["modifier_name"] is not None else None,
                pop_type,
            )
            modifier_scale = float(scenario["modifier_scale"] or 0.0)
            food_price = _optional_float(scenario.get("food_price"))
            effective_consumption = _effective_food_consumption(
                base_consumption,
                modifier,
                modifier_scale,
            )
            rows.append(
                {
                    "pop_type": pop_type,
                    "scenario": scenario["scenario"],
                    "base_pop_food_consumption": base_consumption,
                    "modifier_name": scenario["modifier_name"],
                    "food_consumption_modifier": modifier,
                    "modifier_scale": modifier_scale,
                    "effective_pop_food_consumption": effective_consumption,
                    "food_price": food_price,
                    "food_consumption_cost_gold": _multiply_or_none(effective_consumption, food_price),
                }
            )
    return pl.DataFrame(rows, schema=_pop_food_cost_schema())


def _unemployed_peasant_food_balance(
    pop_costs: pl.DataFrame,
    subsistence_agriculture: float | None,
) -> pl.DataFrame:
    rows = []
    peasants = pop_costs.filter(pl.col("pop_type") == PEASANT_POP_TYPE).to_dicts()
    for row in peasants:
        food_price = _optional_float(row.get("food_price"))
        output_gold = _multiply_or_none(subsistence_agriculture, food_price)
        consumption = _optional_float(row.get("effective_pop_food_consumption"))
        consumption_cost = _optional_float(row.get("food_consumption_cost_gold"))
        rows.append(
            {
                "scenario": row["scenario"],
                "base_pop_food_consumption": row["base_pop_food_consumption"],
                "effective_pop_food_consumption": consumption,
                "food_consumption_cost_gold": consumption_cost,
                "subsistence_food_output": subsistence_agriculture,
                "subsistence_food_output_gold": output_gold,
                "net_food_output": None
                if subsistence_agriculture is None or consumption is None
                else subsistence_agriculture - consumption,
                "net_gold": None
                if output_gold is None or consumption_cost is None
                else output_gold - consumption_cost,
            }
        )
    return pl.DataFrame(rows, schema=_unemployed_peasant_schema())


def _building_worker_food_costs(
    buildings: pl.DataFrame,
    pop_costs: pl.DataFrame,
    script_values: dict[str, float],
) -> pl.DataFrame:
    costs_by_pop_scenario = {
        (row["pop_type"], row["scenario"]): row for row in pop_costs.to_dicts()
    }
    rows = []
    for building in buildings.to_dicts():
        name = str(building["name"])
        pop_type = _optional_string(building.get("pop_type"))
        employment_size, status = _resolve_employment_size(building, script_values)
        for scenario in [str(item["scenario"]) for item in SCENARIOS]:
            pop_cost = costs_by_pop_scenario.get((pop_type, scenario)) if pop_type is not None else None
            effective_consumption = None if pop_cost is None else _optional_float(pop_cost.get("effective_pop_food_consumption"))
            worker_food_consumption = _multiply_or_none(employment_size, effective_consumption)
            food_price = None if pop_cost is None else _optional_float(pop_cost.get("food_price"))
            resolution_status = status
            if pop_type is None:
                resolution_status = "missing_pop_type"
            elif pop_cost is None:
                resolution_status = "missing_pop_food_consumption"
            rows.append(
                {
                    "building": name,
                    "scenario": scenario,
                    "pop_type": pop_type,
                    "employment_size": employment_size,
                    "employment_size_key": _optional_string(building.get("employment_size_key")),
                    "base_pop_food_consumption": None if pop_cost is None else pop_cost.get("base_pop_food_consumption"),
                    "food_consumption_modifier": None if pop_cost is None else pop_cost.get("food_consumption_modifier"),
                    "effective_pop_food_consumption": effective_consumption,
                    "worker_food_consumption": worker_food_consumption,
                    "food_price": food_price,
                    "worker_food_gold": _multiply_or_none(worker_food_consumption, food_price),
                    "resolution_status": resolution_status,
                }
            )
    return pl.DataFrame(rows, schema=_building_worker_food_cost_schema())


def _production_method_food_costs(
    buildings: pl.DataFrame,
    production_methods: pl.DataFrame,
    building_worker_costs: pl.DataFrame,
) -> tuple[pl.DataFrame, list[str]]:
    methods_by_name = {str(row["name"]): row for row in production_methods.to_dicts()}
    worker_costs = {
        (str(row["building"]), str(row["scenario"])): row
        for row in building_worker_costs.to_dicts()
    }
    rows = []
    warnings: list[str] = []
    for building in buildings.to_dicts():
        building_name = str(building["name"])
        methods = _building_methods(building, production_methods, methods_by_name)
        if not methods:
            continue
        slot_weights = _slot_weights(building_name, methods, warnings)
        for method in methods:
            slot_key = str(method["_slot_key"])
            slot_share = slot_weights[slot_key]["share"]
            slot_weight = slot_weights[slot_key]["weight"]
            slot_weight_basis = slot_weights[slot_key]["basis"]
            for scenario in [str(item["scenario"]) for item in SCENARIOS]:
                worker_cost = worker_costs.get((building_name, scenario), {})
                building_worker_food_gold = _optional_float(worker_cost.get("worker_food_gold"))
                rows.append(
                    {
                        "building": building_name,
                        "production_method": method["name"],
                        "production_method_group": method.get("production_method_group"),
                        "production_method_group_index": method.get("production_method_group_index"),
                        "source_kind": method.get("source_kind"),
                        "scenario": scenario,
                        "slot_share": slot_share,
                        "slot_weight": slot_weight,
                        "slot_weight_basis": slot_weight_basis,
                        "building_worker_food_gold": building_worker_food_gold,
                        "allocated_worker_food_gold": _multiply_or_none(
                            building_worker_food_gold,
                            slot_share,
                        ),
                    }
                )
    return pl.DataFrame(rows, schema=_production_method_food_cost_schema()), warnings


def _building_methods(
    building: dict[str, Any],
    production_methods: pl.DataFrame,
    methods_by_name: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    building_name = str(building["name"])
    rows: list[dict[str, Any]] = []
    for method in production_methods.filter(pl.col("building") == building_name).to_dicts():
        row = dict(method)
        group_index = row.get("production_method_group_index")
        row["_slot_key"] = f"inline:{group_index}" if group_index is not None else "inline:slotless"
        rows.append(row)
    for method_name in building.get("possible_production_methods") or []:
        method = methods_by_name.get(str(method_name))
        if method is None:
            continue
        row = dict(method)
        row["building"] = building_name
        row["production_method_group"] = "possible_production_methods"
        row["production_method_group_index"] = None
        row["_slot_key"] = "possible:possible_production_methods"
        rows.append(row)
    return rows


def _slot_weights(
    building: str,
    methods: list[dict[str, Any]],
    warnings: list[str],
) -> dict[str, dict[str, float | str]]:
    best_by_slot: dict[str, float] = {}
    for method in methods:
        slot_key = str(method["_slot_key"])
        throughput = _method_throughput(method)
        best_by_slot[slot_key] = max(best_by_slot.get(slot_key, 0.0), throughput)
    total = sum(weight for weight in best_by_slot.values() if weight > 0.0)
    if total > 0.0:
        return {
            slot_key: {
                "share": (weight / total) if weight > 0.0 else 0.0,
                "weight": weight,
                "basis": "throughput",
            }
            for slot_key, weight in best_by_slot.items()
        }
    slot_count = len(best_by_slot)
    if slot_count == 0:
        return {}
    warnings.append(f"{building}: no positive production-method slot throughput; using equal slot shares")
    return {
        slot_key: {
            "share": 1.0 / slot_count,
            "weight": 1.0,
            "basis": "equal_slot_fallback",
        }
        for slot_key in best_by_slot
    }


def _method_throughput(method: dict[str, Any]) -> float:
    input_cost = _optional_float(method.get("input_cost")) or 0.0
    output_value = _optional_float(method.get("output_value")) or 0.0
    return max(input_cost + output_value, 0.0)


def _pop_food_consumption_modifier(
    static_modifier_data: StaticModifierData,
    modifier_name: str | None,
    pop_type: str,
) -> float:
    if modifier_name is None:
        return 0.0
    return static_modifier_data.modifier_baseline(
        modifier_name,
        None,
        f"local_{pop_type}_food_consumption",
    )


def _effective_food_consumption(
    base_consumption: float | None,
    modifier: float,
    modifier_scale: float,
) -> float | None:
    if base_consumption is None:
        return None
    return max(base_consumption * (1.0 + (modifier * modifier_scale)), 0.0)


def _resolve_employment_size(
    building: dict[str, Any],
    script_values: dict[str, float],
) -> tuple[float | None, str]:
    value = _optional_float(building.get("employment_size"))
    if value is not None:
        return value, "ok"
    key = _optional_string(building.get("employment_size_key"))
    if key is None:
        return None, "missing_employment_size"
    resolved = script_values.get(key)
    if resolved is None:
        return None, "unresolved_employment_size_key"
    return resolved, "ok"


def _load_script_values(directory: MergedDirectory) -> dict[str, float]:
    values: dict[str, float] = {}
    for entry in directory.entries:
        if isinstance(entry.value, CList):
            continue
        value = _optional_float(entry.value)
        if value is not None:
            values[entry.key] = value
    return values


def _multiply_or_none(left: float | None, right: float | None) -> float | None:
    if left is None or right is None:
        return None
    return left * right


def _optional_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def _food_price_scenario_schema() -> dict[str, Any]:
    return {
        "scenario": pl.String,
        "food_price_multiplier": pl.Float64,
        "food_price": pl.Float64,
        "modifier_name": pl.String,
        "modifier_scale": pl.Float64,
    }


def _good_output_modifier_scenario_schema() -> dict[str, Any]:
    return {
        "good": pl.String,
        "scenario": pl.String,
        "modifier_name": pl.String,
        "modifier_key": pl.String,
        "food_price": pl.Float64,
        "modifier_scale": pl.Float64,
        "output_modifier": pl.Float64,
        "output_multiplier": pl.Float64,
    }


def _fixed_good_price_schema() -> dict[str, Any]:
    return {
        "good": pl.String,
        "age": pl.String,
        "default_market_price": pl.Float64,
        "price_stability": pl.Float64,
        "fixed_price": pl.Float64,
    }


def _pop_food_cost_schema() -> dict[str, Any]:
    return {
        "pop_type": pl.String,
        "scenario": pl.String,
        "base_pop_food_consumption": pl.Float64,
        "modifier_name": pl.String,
        "food_consumption_modifier": pl.Float64,
        "modifier_scale": pl.Float64,
        "effective_pop_food_consumption": pl.Float64,
        "food_price": pl.Float64,
        "food_consumption_cost_gold": pl.Float64,
    }


def _unemployed_peasant_schema() -> dict[str, Any]:
    return {
        "scenario": pl.String,
        "base_pop_food_consumption": pl.Float64,
        "effective_pop_food_consumption": pl.Float64,
        "food_consumption_cost_gold": pl.Float64,
        "subsistence_food_output": pl.Float64,
        "subsistence_food_output_gold": pl.Float64,
        "net_food_output": pl.Float64,
        "net_gold": pl.Float64,
    }


def _building_worker_food_cost_schema() -> dict[str, Any]:
    return {
        "building": pl.String,
        "scenario": pl.String,
        "pop_type": pl.String,
        "employment_size": pl.Float64,
        "employment_size_key": pl.String,
        "base_pop_food_consumption": pl.Float64,
        "food_consumption_modifier": pl.Float64,
        "effective_pop_food_consumption": pl.Float64,
        "worker_food_consumption": pl.Float64,
        "food_price": pl.Float64,
        "worker_food_gold": pl.Float64,
        "resolution_status": pl.String,
    }


def _production_method_food_cost_schema() -> dict[str, Any]:
    return {
        "building": pl.String,
        "production_method": pl.String,
        "production_method_group": pl.String,
        "production_method_group_index": pl.Int64,
        "source_kind": pl.String,
        "scenario": pl.String,
        "slot_share": pl.Float64,
        "slot_weight": pl.Float64,
        "slot_weight_basis": pl.String,
        "building_worker_food_gold": pl.Float64,
        "allocated_worker_food_gold": pl.Float64,
    }
