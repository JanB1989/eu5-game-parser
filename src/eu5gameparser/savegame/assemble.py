"""Assemble `SavegameTables` from the raw Parquet tables the Rust engine (`eu5save`) writes.

The engine extracts the save's own facts; this module joins game data (goods metadata, default prices,
known production methods, the location hierarchy) and derives the flow, population and accounting
tables. Every table matches what the pure-Python exporter produced (verified per era).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.domain.eu5 import Eu5Data
from eu5gameparser.savegame import exporter as ex
from eu5gameparser.savegame.notebook_labels import NotebookLabelResolver
from eu5gameparser.savegame.references import SaveReferenceMaps, merge_country_subject_relationships

RAW_TABLES = (
    "metadata",
    "location_slugs",
    "countries_raw",
    "subjects_raw",
    "provinces_raw",
    "locations_raw",
    "markets_raw",
    "market_goods_raw",
    "buildings_raw",
)
_HIERARCHY_COLUMNS = ("province_slug", "area", "region", "macro_region", "super_region")


def read_raw_tables(raw_dir: str | Path) -> dict[str, pl.DataFrame]:
    raw = Path(raw_dir)
    return {name: pl.read_parquet(raw / f"{name}.parquet") for name in RAW_TABLES}


def assemble_tables(
    raw: dict[str, pl.DataFrame],
    eu5_data: Eu5Data,
    *,
    location_hierarchy: dict[str, dict[str, str | None]] | None = None,
    labels: NotebookLabelResolver | None = None,
) -> ex.SavegameTables:
    labels = labels or NotebookLabelResolver()
    countries = _countries(raw["countries_raw"], raw["subjects_raw"])
    provinces = {
        row["province_id"]: row["province_definition"] for row in raw["provinces_raw"].iter_rows(named=True)
    }
    locations = _locations(raw["locations_raw"], countries, provinces, location_hierarchy or {})
    markets = raw["markets_raw"].cast(ex._markets_schema())
    market_goods = _market_goods(raw["market_goods_raw"], eu5_data)
    buildings, building_methods = _buildings(raw["buildings_raw"], eu5_data)

    market_food = ex._market_food_table(markets)
    bucket_flows = ex._market_good_bucket_flows(market_goods)
    population_flows = ex._population_flow_table(
        eu5_data.building_data, locations, buildings, building_methods, market_goods
    )
    market_population_pools = ex._market_population_pool_table(markets, locations, population_flows)
    flows, rgo_flows, checks = ex._flow_tables(
        eu5_data.building_data, locations, buildings, building_methods, market_goods, bucket_flows
    )
    extended = ex._reference_extended_tables(SaveReferenceMaps(countries=countries))
    extended["countries"] = ex._with_country_subject_metadata(extended["countries"], countries)
    return ex.SavegameTables(
        save_metadata=raw["metadata"].select(list(ex._metadata_schema())).cast(ex._metadata_schema()),
        markets=markets,
        market_food=market_food,
        market_goods=market_goods,
        market_good_bucket_flows=bucket_flows,
        locations=locations,
        buildings=buildings,
        building_methods=building_methods,
        rgo_flows=rgo_flows,
        production_method_good_flows=flows,
        production_method_population_flows=population_flows,
        market_population_pools=market_population_pools,
        accounting_checks=checks,
        countries=extended["countries"],
        population=extended["population"],
        provinces=extended["provinces"],
        cultures=extended["cultures"],
        religions=extended["religions"],
        estates=extended["estates"],
        loans=extended["loans"],
        characters=extended["characters"],
        dynasties=extended["dynasties"],
        goods_catalog=ex._goods_catalog(eu5_data, labels),
        building_catalog=ex._building_catalog(eu5_data, labels),
        production_method_catalog=ex._production_method_catalog(eu5_data, labels),
    )


def _countries(countries_raw: pl.DataFrame, subjects_raw: pl.DataFrame) -> dict[int, dict[str, Any]]:
    countries: dict[int, dict[str, Any]] = {}
    for row in countries_raw.iter_rows(named=True):
        country_id = row.pop("country_id")
        countries[country_id] = row
    relationships = {
        row["subject_id"]: {
            "overlord_country_id": row["overlord_country_id"],
            "subject_type": row["subject_type"],
        }
        for row in subjects_raw.iter_rows(named=True)
    }
    merge_country_subject_relationships(countries, relationships)
    return countries


def _country_label(ids: pl.Expr, labels: pl.Expr) -> pl.Expr:
    """`country.get(label) or _country_fallback(id)`: an empty or missing label falls back to "Country #id"."""
    return (
        pl.when(labels.is_not_null() & (labels != ""))
        .then(labels)
        .when(ids.is_not_null())
        .then(pl.lit("Country #") + ids.cast(pl.String))
        .otherwise(pl.lit(None, dtype=pl.String))
    )


def _locations(
    raw: pl.DataFrame,
    countries: dict[int, dict[str, Any]],
    provinces: dict[int, str | None],
    hierarchy: dict[str, dict[str, str | None]],
) -> pl.DataFrame:
    country_frame = pl.DataFrame(
        {
            "country_id": list(countries),
            "_tag": [data.get("tag") for data in countries.values()],
            "_name": [data.get("name") for data in countries.values()],
        },
        schema={"country_id": pl.Int64, "_tag": pl.String, "_name": pl.String},
    )
    hierarchy_frame = pl.DataFrame(
        {
            "_slug_key": list(hierarchy),
            **{f"_h_{column}": [row.get(column) for row in hierarchy.values()] for column in _HIERARCHY_COLUMNS},
        },
        schema={"_slug_key": pl.String, **{f"_h_{column}": pl.String for column in _HIERARCHY_COLUMNS}},
    )
    province_frame = pl.DataFrame(
        {"_province_key": list(provinces), "_province_definition": list(provinces.values())},
        schema={"_province_key": pl.Int64, "_province_definition": pl.String},
    )
    # `countries.get(x or -1)` and `provinces.get(x or -1)`: 0 and null never match
    lookup = lambda column: pl.when(pl.col(column) == 0).then(-1).otherwise(pl.col(column))  # noqa: E731
    frame = (
        raw.with_row_index("_row")
        .with_columns(
            lookup("owner").alias("_owner_key"),
            lookup("controller").alias("_controller_key"),
            lookup("province").alias("_province_key"),
            pl.col("slug").fill_null("").alias("_slug_key"),
        )
        .join(country_frame.rename({"country_id": "_owner_key", "_tag": "_owner_tag", "_name": "_owner_name"}),
              on="_owner_key", how="left")
        .join(country_frame.rename({"country_id": "_controller_key", "_tag": "_controller_tag"}).drop("_name"),
              on="_controller_key", how="left")
        .join(hierarchy_frame, on="_slug_key", how="left")
        .join(province_frame, on="_province_key", how="left")
        .sort("_row")
    )
    frame = frame.with_columns(
        pl.col("owner").alias("owner_country_id"),
        _country_label(pl.col("owner"), pl.col("_owner_tag")).alias("country_tag"),
        _country_label(pl.col("owner"), pl.col("_owner_name")).alias("owner_name"),
        pl.col("controller").alias("controller_country_id"),
        _country_label(pl.col("controller"), pl.col("_controller_tag")).alias("controller_tag"),
        pl.when(pl.col("_h_province_slug").is_not_null() & (pl.col("_h_province_slug") != ""))
        .then(pl.col("_h_province_slug"))
        .otherwise(pl.col("_province_definition"))
        .alias("province_slug"),
        *[pl.col(f"_h_{column}").alias(column) for column in _HIERARCHY_COLUMNS[1:]],
    )
    schema = ex._locations_schema()
    return frame.select(list(schema)).cast(schema)


def _market_goods(raw: pl.DataFrame, eu5_data: Eu5Data) -> pl.DataFrame:
    metadata = ex._goods_metadata(eu5_data)
    prices = ex._default_prices(eu5_data)
    goods = pl.DataFrame(
        {
            "good_id": list(metadata),
            "goods_category": [value.get("category") for value in metadata.values()],
            "goods_designation": [value.get("designation") for value in metadata.values()],
            "default_price": [prices.get(good) for good in metadata],
        },
        schema={"good_id": pl.String, "goods_category": pl.String, "goods_designation": pl.String, "default_price": pl.Float64},
    )
    known_prices = pl.DataFrame(
        {"good_id": list(prices), "_price": list(prices.values())},
        schema={"good_id": pl.String, "_price": pl.Float64},
    )
    frame = (
        raw.with_row_index("_row")
        .join(goods.drop("default_price"), on="good_id", how="left")
        .join(known_prices, on="good_id", how="left")
        .sort("_row")
        .rename({"_price": "default_price"})
    )
    categories = sorted(
        column for column in raw.columns if column.startswith(("supplied_", "demanded_", "taken_"))
    )
    schema = ex._market_goods_schema(categories)
    return frame.select(list(schema)).cast(schema)


def _buildings(raw: pl.DataFrame, eu5_data: Eu5Data) -> tuple[pl.DataFrame, pl.DataFrame]:
    known = eu5_data.building_data.production_methods["name"].unique().to_list()
    buildings = raw.with_columns(
        pl.col("method_candidates")
        .list.eval(pl.element().filter(pl.element().is_in(known)).unique().sort())
        .alias("active_method_ids")
    ).drop("method_candidates")
    schema = ex._buildings_schema()
    buildings = buildings.select(list(schema)).cast(schema)
    methods_schema = ex._building_methods_schema()
    methods = (
        buildings.select(
            "building_id", "building_type", "location_id", "location_slug", "market_id",
            pl.col("active_method_ids").alias("production_method"),
        )
        .explode("production_method")
        .filter(pl.col("production_method").is_not_null())
    )
    return buildings, methods.select(list(methods_schema)).cast(methods_schema)
