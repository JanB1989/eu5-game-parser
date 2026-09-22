from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import polars as pl

from eu5gameparser.domain.advancements import AdvancementData, load_advancement_data
from eu5gameparser.domain.ages import AgeData, load_age_data
from eu5gameparser.domain.buildings import BuildingData, load_building_data
from eu5gameparser.domain.defines import DefineData, load_define_data
from eu5gameparser.domain.food_economics import FoodEconomicsData, load_food_economics_data
from eu5gameparser.domain.goods import GoodsData, build_goods_summary, load_goods_data
from eu5gameparser.domain.pop_types import PopTypeData, load_pop_type_data
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH


@dataclass(frozen=True)
class Eu5Data:
    advancements: pl.DataFrame
    ages: pl.DataFrame
    defines: pl.DataFrame
    pop_types: pl.DataFrame
    buildings: pl.DataFrame
    goods: pl.DataFrame
    goods_summary: pl.DataFrame
    food_price_scenarios: pl.DataFrame
    good_output_modifier_scenarios: pl.DataFrame
    fixed_good_prices: pl.DataFrame
    pop_food_costs: pl.DataFrame
    unemployed_peasant_food_balance: pl.DataFrame
    building_worker_food_costs: pl.DataFrame
    production_method_food_costs: pl.DataFrame
    production_methods: pl.DataFrame
    goods_flow_nodes: pl.DataFrame
    goods_flow_edges: pl.DataFrame
    advancement_data: AdvancementData
    age_data: AgeData
    define_data: DefineData
    pop_type_data: PopTypeData
    building_data: BuildingData
    goods_data: GoodsData
    food_economics_data: FoodEconomicsData
    warnings: list[str] = field(default_factory=list)


def load_eu5_data(
    profile: str = "merged_default",
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> Eu5Data:
    advancement_data = load_advancement_data(profile=profile, load_order_path=load_order_path)
    age_data = load_age_data(profile=profile, load_order_path=load_order_path)
    define_data = load_define_data(profile=profile, load_order_path=load_order_path)
    pop_type_data = load_pop_type_data(profile=profile, load_order_path=load_order_path)
    goods_data = load_goods_data(profile=profile, load_order_path=load_order_path)
    building_data = load_building_data(
        profile=profile, load_order_path=load_order_path, goods_data=goods_data
    )
    food_economics_data = load_food_economics_data(
        profile=profile,
        load_order_path=load_order_path,
        define_data=define_data,
        age_data=age_data,
        goods_data=goods_data,
        pop_type_data=pop_type_data,
        building_data=building_data,
    )
    return Eu5Data(
        advancements=advancement_data.advancements,
        ages=age_data.ages,
        defines=define_data.defines,
        pop_types=pop_type_data.pop_types,
        buildings=building_data.buildings,
        goods=goods_data.goods,
        goods_summary=build_goods_summary(goods_data.goods, building_data.production_methods),
        food_price_scenarios=food_economics_data.food_price_scenarios,
        good_output_modifier_scenarios=food_economics_data.good_output_modifier_scenarios,
        fixed_good_prices=food_economics_data.fixed_good_prices,
        pop_food_costs=food_economics_data.pop_food_costs,
        unemployed_peasant_food_balance=food_economics_data.unemployed_peasant_food_balance,
        building_worker_food_costs=food_economics_data.building_worker_food_costs,
        production_method_food_costs=food_economics_data.production_method_food_costs,
        production_methods=building_data.production_methods,
        goods_flow_nodes=building_data.goods_flow_nodes,
        goods_flow_edges=building_data.goods_flow_edges,
        advancement_data=advancement_data,
        age_data=age_data,
        define_data=define_data,
        pop_type_data=pop_type_data,
        building_data=building_data,
        goods_data=goods_data,
        food_economics_data=food_economics_data,
        warnings=[
            *advancement_data.warnings,
            *age_data.warnings,
            *pop_type_data.warnings,
            *building_data.warnings,
            *goods_data.warnings,
            *food_economics_data.warnings,
        ],
    )
