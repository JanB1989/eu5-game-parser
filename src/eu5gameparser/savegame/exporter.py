"""Savegame tables: the table set, its schemas and the Python-side pieces of the engine output.

The save itself is parsed by the Rust engine (`eu5save/`, run through `savegame.engine`); this module
keeps the `SavegameTables` container, the table schemas, the countries table, the market population
pools and the catalogs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.domain.eu5 import Eu5Data
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH
from eu5gameparser.savegame.extended import empty_extended_tables
from eu5gameparser.savegame.notebook_labels import NotebookLabelResolver
from eu5gameparser.savegame.references import CountryMetadataValue, SaveReferenceMaps

DEFAULT_SAVE_GAMES_DIR = Path(
    r"C:\Users\Anwender\Documents\Paradox Interactive\Europa Universalis V\save games"
)
FLOAT_TOLERANCE = 1e-6
POP_TYPES = (
    "nobles",
    "clergy",
    "burghers",
    "laborers",
    "soldiers",
    "peasants",
    "slaves",
    "tribesmen",
)
POP_EMPLOYED_COLUMNS = tuple(f"employed_{pop_type}" for pop_type in POP_TYPES)
POP_UNEMPLOYED_COLUMNS = tuple(f"unemployed_{pop_type}" for pop_type in POP_TYPES)
POP_TOTAL_COLUMNS = tuple(f"population_{pop_type}" for pop_type in POP_TYPES) + (
    "population_unknown",
)


@dataclass(frozen=True)
class SavegameTables:
    save_metadata: pl.DataFrame
    markets: pl.DataFrame
    market_food: pl.DataFrame
    market_goods: pl.DataFrame
    market_good_bucket_flows: pl.DataFrame
    locations: pl.DataFrame
    buildings: pl.DataFrame
    building_methods: pl.DataFrame
    rgo_flows: pl.DataFrame
    production_method_good_flows: pl.DataFrame
    production_method_population_flows: pl.DataFrame
    market_population_pools: pl.DataFrame
    accounting_checks: pl.DataFrame
    countries: pl.DataFrame
    population: pl.DataFrame
    provinces: pl.DataFrame
    cultures: pl.DataFrame
    religions: pl.DataFrame
    estates: pl.DataFrame
    loans: pl.DataFrame
    characters: pl.DataFrame
    dynasties: pl.DataFrame
    # Parser reference catalogs: every good, building and production method of the loaded profile with its
    # in-game name, so reports list what the game has, not only what the save's markets happen to trade.
    goods_catalog: pl.DataFrame = field(default_factory=pl.DataFrame)
    building_catalog: pl.DataFrame = field(default_factory=pl.DataFrame)
    production_method_catalog: pl.DataFrame = field(default_factory=pl.DataFrame)
    # Engine-only tables the dataset keeps as they are (engine.DATASET_ENGINE_TABLES: trades, merchants, country_ai).
    engine_extras: dict[str, pl.DataFrame] = field(default_factory=dict)

    def as_dict(self) -> dict[str, pl.DataFrame]:
        return {
            "save_metadata": self.save_metadata,
            "markets": self.markets,
            "market_food": self.market_food,
            "market_goods": self.market_goods,
            "market_good_bucket_flows": self.market_good_bucket_flows,
            "locations": self.locations,
            "buildings": self.buildings,
            "building_methods": self.building_methods,
            "rgo_flows": self.rgo_flows,
            "production_method_good_flows": self.production_method_good_flows,
            "production_method_population_flows": self.production_method_population_flows,
            "market_population_pools": self.market_population_pools,
            "accounting_checks": self.accounting_checks,
            "countries": self.countries,
            "population": self.population,
            "provinces": self.provinces,
            "cultures": self.cultures,
            "religions": self.religions,
            "estates": self.estates,
            "loans": self.loans,
            "characters": self.characters,
            "dynasties": self.dynasties,
            "goods_catalog": self.goods_catalog,
            "building_catalog": self.building_catalog,
            "production_method_catalog": self.production_method_catalog,
            **self.engine_extras,
        }


def latest_save_path(save_dir: str | Path = DEFAULT_SAVE_GAMES_DIR) -> Path | None:
    directory = Path(save_dir)
    if not directory.is_dir():
        return None
    saves = [path for path in directory.glob("*.eu5") if path.is_file()]
    if not saves:
        return None
    return max(saves, key=lambda path: path.stat().st_mtime).resolve()


def is_text_save(path: str | Path) -> bool:
    save_path = Path(path)
    try:
        with save_path.open("rb") as handle:
            head = handle.read(256)
    except OSError:
        return False
    if not head.startswith(b"SAV") or b"\n" not in head:
        return False
    body = head.split(b"\n", 1)[1].lstrip()
    return body.startswith(b"metadata=") or body.startswith(b"metadata =")


def write_savegame_parquet(
    output: str | Path,
    *,
    save_path: str | Path | None = None,
    save_dir: str | Path = DEFAULT_SAVE_GAMES_DIR,
    profile: str = "merged_default",
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
    eu5_data: Eu5Data | None = None,
) -> SavegameTables:
    tables = load_savegame_tables(
        save_path=save_path,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order_path,
        eu5_data=eu5_data,
    )
    output_path = Path(output)
    output_path.mkdir(parents=True, exist_ok=True)
    for name, table in tables.as_dict().items():
        table.write_parquet(output_path / f"{name}.parquet")
    return tables


def load_savegame_tables(
    *,
    save_path: str | Path | None = None,
    save_dir: str | Path = DEFAULT_SAVE_GAMES_DIR,
    profile: str = "merged_default",
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
    eu5_data: Eu5Data | None = None,
) -> SavegameTables:
    """Every save table for one text save, parsed by the Rust engine (`eu5gameparser.savegame.engine`)."""
    import tempfile

    from eu5gameparser.savegame.engine import EngineContext

    resolved_save = _resolve_save_path(save_path, save_dir)
    if not is_text_save(resolved_save):
        raise ValueError(f"{resolved_save} is not a text save (EU5 must write plain-text saves)")
    with tempfile.TemporaryDirectory(prefix="eu5save_") as work:
        context = EngineContext.load(
            profile=profile, load_order_path=load_order_path, work_dir=work, eu5_data=eu5_data
        )
        [result] = context.extract([resolved_save], Path(work) / "out", jobs=1)
        return context.assemble(result)


def _resolve_save_path(save_path: str | Path | None, save_dir: str | Path) -> Path:
    if save_path is not None:
        resolved = Path(save_path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Save file does not exist: {resolved}")
        return resolved.resolve()
    latest = latest_save_path(save_dir)
    if latest is None:
        raise FileNotFoundError(f"No .eu5 save files found in {Path(save_dir)}")
    return latest


def _reference_extended_tables(references: SaveReferenceMaps) -> dict[str, pl.DataFrame]:
    tables = empty_extended_tables()
    tables["countries"] = _reference_countries_table(references.countries)
    return tables


def _reference_countries_table(
    countries: dict[int, dict[str, CountryMetadataValue]],
) -> pl.DataFrame:
    rows = [
        {
            "country_id": country_id,
            "country_tag": data.get("tag") or "",
            "country_name": data.get("name") or data.get("tag") or "",
            "country_type": data.get("country_type") or "",
            "rank": data.get("rank") or "",
            "capital": data.get("capital"),
            "primary_culture": data.get("primary_culture"),
            "primary_religion": data.get("primary_religion"),
            "population": data.get("population"),
            "gold": data.get("gold"),
            "stability": data.get("stability"),
            "prestige": data.get("prestige"),
            "government_power": data.get("government_power"),
            "purity": data.get("purity"),
            "righteousness": data.get("righteousness"),
            "expense": data.get("expense"),
            "loan_capacity": data.get("loan_capacity"),
            "coin_minting": data.get("coin_minting"),
            "score_ADM": data.get("score_ADM"),
            "score_MIL": data.get("score_MIL"),
            "owned_locations_count": data.get("owned_locations_count"),
            "controlled_locations_count": data.get("controlled_locations_count"),
            "core_locations_count": data.get("core_locations_count"),
            "overlord_country_id": data.get("overlord_country_id"),
            "overlord_tag": data.get("overlord_tag") or "",
            "overlord_name": data.get("overlord_name") or "",
            "subject_type": data.get("subject_type") or "",
            "is_subject": bool(data.get("is_subject")),
            "is_colony": bool(data.get("is_colony")),
            "map_color": data.get("map_color") or None,
        }
        for country_id, data in sorted(countries.items())
    ]
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows, infer_schema_length=None)


def _with_country_subject_metadata(
    countries_table: pl.DataFrame,
    countries: dict[int, dict[str, CountryMetadataValue]],
) -> pl.DataFrame:
    if countries_table.is_empty() or "country_id" not in countries_table.columns:
        return countries_table
    rows = [
        {
            "country_id": country_id,
            "overlord_country_id": data.get("overlord_country_id"),
            "overlord_tag": data.get("overlord_tag") or "",
            "overlord_name": data.get("overlord_name") or "",
            "subject_type": data.get("subject_type") or "",
            "is_subject": bool(data.get("is_subject")),
            "is_colony": bool(data.get("is_colony")),
        }
        for country_id, data in sorted(countries.items())
    ]
    if not rows:
        return countries_table
    columns = {
        "overlord_country_id",
        "overlord_tag",
        "overlord_name",
        "subject_type",
        "is_subject",
        "is_colony",
    }
    drop_columns = [column for column in columns if column in countries_table.columns]
    stripped = countries_table.drop(*drop_columns) if drop_columns else countries_table
    return stripped.join(pl.DataFrame(rows, infer_schema_length=None), on="country_id", how="left")


def _market_population_pool_table(
    markets: pl.DataFrame,
    locations: pl.DataFrame,
    population_flows: pl.DataFrame,
) -> pl.DataFrame:
    market_labels = _market_center_slug_by_id(markets)
    all_market_ids = set(market_labels)
    employed_by_market = _population_pool_by_market(
        population_flows,
        ["employed_total", *POP_EMPLOYED_COLUMNS],
    )
    unemployed_by_market = _population_pool_by_market(
        locations,
        ["unemployed_total", *POP_UNEMPLOYED_COLUMNS],
    )
    all_market_ids.update(employed_by_market)
    all_market_ids.update(unemployed_by_market)

    rows = [
        _population_pool_row(
            market_id,
            market_labels.get(market_id),
            employed_by_market.get(market_id, {}),
            unemployed_by_market.get(market_id, {}),
        )
        for market_id in sorted(market_id for market_id in all_market_ids if market_id is not None)
    ]
    rows.insert(0, _global_population_pool_row(rows))
    return pl.DataFrame(rows, schema=_market_population_pool_schema())


def _market_center_slug_by_id(markets: pl.DataFrame) -> dict[int, str | None]:
    if markets.is_empty():
        return {}
    return {
        row["market_id"]: row.get("market_center_slug")
        for row in markets.select(["market_id", "market_center_slug"]).to_dicts()
        if row["market_id"] is not None
    }


def _population_pool_by_market(
    table: pl.DataFrame,
    columns: list[str],
) -> dict[int, dict[str, float]]:
    if table.is_empty() or "market_id" not in table.columns:
        return {}
    selected = ["market_id", *[column for column in columns if column in table.columns]]
    if len(selected) == 1:
        return {}
    grouped = (
        table.select(selected)
        .filter(pl.col("market_id").is_not_null())
        .group_by("market_id")
        .agg(
            [
                pl.col(column).fill_null(0).sum().alias(column)
                for column in selected
                if column != "market_id"
            ]
        )
    )
    return {
        row["market_id"]: {
            column: float(row.get(column) or 0.0)
            for column in columns
            if column in grouped.columns
        }
        for row in grouped.to_dicts()
    }


def _population_pool_row(
    market_id: int | None,
    market_center_slug: str | None,
    employed: dict[str, float],
    unemployed: dict[str, float],
) -> dict[str, Any]:
    return {
        "market_id": market_id,
        "market_center_slug": market_center_slug,
        "employed_total": float(employed.get("employed_total", 0.0)),
        **{
            column: float(employed.get(column, 0.0))
            for column in POP_EMPLOYED_COLUMNS
        },
        "unemployed_total": float(unemployed.get("unemployed_total", 0.0)),
        **{
            column: float(unemployed.get(column, 0.0))
            for column in POP_UNEMPLOYED_COLUMNS
        },
    }


def _global_population_pool_row(rows: list[dict[str, Any]]) -> dict[str, Any]:
    columns = [
        "employed_total",
        *POP_EMPLOYED_COLUMNS,
        "unemployed_total",
        *POP_UNEMPLOYED_COLUMNS,
    ]
    return {
        "market_id": None,
        "market_center_slug": "Global",
        **{column: sum(row.get(column, 0.0) or 0.0 for row in rows) for column in columns},
    }



def _goods_catalog(eu5_data: Eu5Data, labels: NotebookLabelResolver) -> pl.DataFrame:
    rows = [
        {
            "good_id": row["name"],
            "good_name": labels.label(row["name"]),
            "goods_category": row.get("category"),
            "goods_designation": row.get("method"),
            "default_price": row.get("default_market_price"),
            "food": row.get("food"),
        }
        for row in eu5_data.goods.to_dicts()
        if row.get("name")
    ]
    schema = {
        "good_id": pl.String,
        "good_name": pl.String,
        "goods_category": pl.String,
        "goods_designation": pl.String,
        "default_price": pl.Float64,
        "food": pl.Float64,
    }
    return pl.DataFrame(rows, schema=schema).unique("good_id", keep="last").sort("good_id")


def _building_catalog(eu5_data: Eu5Data, labels: NotebookLabelResolver) -> pl.DataFrame:
    rows = [
        {
            "building_type": row["name"],
            "building_name": labels.label(row["name"]),
            "building_category": row.get("category"),
            "pop_type": row.get("pop_type"),
        }
        for row in eu5_data.buildings.to_dicts()
        if row.get("name")
    ]
    schema = {
        "building_type": pl.String,
        "building_name": pl.String,
        "building_category": pl.String,
        "pop_type": pl.String,
    }
    return pl.DataFrame(rows, schema=schema).unique("building_type", keep="last").sort("building_type")


def _production_method_catalog(eu5_data: Eu5Data, labels: NotebookLabelResolver) -> pl.DataFrame:
    rows = [
        {
            "production_method": row["name"],
            "production_method_name": labels.label(row["name"]),
            "building_type": row.get("building"),
            "produced": row.get("produced"),
        }
        for row in eu5_data.production_methods.to_dicts()
        if row.get("name")
    ]
    schema = {
        "production_method": pl.String,
        "production_method_name": pl.String,
        "building_type": pl.String,
        "produced": pl.String,
    }
    return (
        pl.DataFrame(rows, schema=schema)
        .unique(["production_method", "building_type"], keep="last")
        .sort(["production_method", "building_type"], nulls_last=True)
    )


def _metadata_schema() -> dict[str, Any]:
    return {
        "path": pl.String,
        "mtime": pl.Float64,
        "size": pl.Int64,
        "date": pl.String,
        "playthrough_name": pl.String,
        "save_label": pl.String,
        "playthrough_id": pl.String,
    }


def _markets_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "center_location_id": pl.Int64,
        "market_center_slug": pl.String,
        "language": pl.String,
        "food": pl.Float64,
        "food_max": pl.Float64,
        "price": pl.Float64,
        "food_consumption": pl.Float64,
        "food_supply": pl.Float64,
        "food_not_traded": pl.Float64,
        "missing": pl.Float64,
        "population": pl.Float64,
        "capacity": pl.Float64,
        "average_migration_attraction": pl.Float64,
    }


def _market_food_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "center_location_id": pl.Int64,
        "food": pl.Float64,
        "food_max": pl.Float64,
        "food_fill_percent": pl.Float64,
        "food_price": pl.Float64,
        "food_supply": pl.Float64,
        "food_consumption": pl.Float64,
        "food_balance": pl.Float64,
        "food_not_traded": pl.Float64,
        "missing": pl.Float64,
        "population": pl.Float64,
        "capacity": pl.Float64,
        "food_per_population": pl.Float64,
        "months_of_food": pl.Float64,
    }


def _market_goods_schema(category_columns: list[str]) -> dict[str, Any]:
    schema = {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "goods_category": pl.String,
        "goods_designation": pl.String,
        "price": pl.Float64,
        "default_price": pl.Float64,
        "supply": pl.Float64,
        "demand": pl.Float64,
        "net": pl.Float64,
        "stockpile": pl.Float64,
        "total_taken": pl.Float64,
        "possible": pl.Float64,
        "impact": pl.Float64,
        "priority": pl.Float64,
        "allowed_export_amount": pl.Float64,
        "last_month": pl.Float64,
        "locations_with_this_as_raw_material": pl.Float64,
    }
    schema.update({column: pl.Float64 for column in category_columns})
    return schema


def _locations_schema() -> dict[str, Any]:
    schema = {
        "location_id": pl.Int64,
        "slug": pl.String,
        "owner": pl.Int64,
        "controller": pl.Int64,
        "owner_country_id": pl.Int64,
        "country_tag": pl.String,
        "owner_name": pl.String,
        "controller_country_id": pl.Int64,
        "controller_tag": pl.String,
        "market_id": pl.Int64,
        "second_best_market_id": pl.Int64,
        "province": pl.Int64,
        "province_slug": pl.String,
        "area": pl.String,
        "region": pl.String,
        "macro_region": pl.String,
        "super_region": pl.String,
        "market_access": pl.Float64,
        "market_attraction": pl.Float64,
        "second_best_market_access": pl.Float64,
        "language": pl.String,
        "market_parent": pl.Int64,
        "development": pl.Float64,
        "control": pl.Float64,
        "tax": pl.Float64,
        "possible_tax": pl.Float64,
        "total_population": pl.Float64,
        "rank": pl.String,
        "raw_material": pl.String,
        "max_raw_material_workers": pl.Float64,
        "rgo_employed": pl.Float64,
        "unemployed_total": pl.Float64,
    }
    schema.update({column: pl.Float64 for column in POP_TOTAL_COLUMNS})
    schema.update({column: pl.Float64 for column in POP_EMPLOYED_COLUMNS})
    schema.update({column: pl.Float64 for column in POP_UNEMPLOYED_COLUMNS})
    return schema


def _buildings_schema() -> dict[str, Any]:
    return {
        "building_id": pl.Int64,
        "building_type": pl.String,
        "location_id": pl.Int64,
        "location_slug": pl.String,
        "market_id": pl.Int64,
        "owner": pl.Int64,
        "level": pl.Float64,
        "max_level": pl.Float64,
        "employed": pl.Float64,
        "employment": pl.Float64,
        "open": pl.Boolean,
        "subsidized": pl.Boolean,
        "upkeep": pl.Float64,
        "last_months_profit": pl.Float64,
        "establishment_progress": pl.Float64,
        "active_method_ids": pl.List(pl.String),
    }


def _building_methods_schema() -> dict[str, Any]:
    return {
        "building_id": pl.Int64,
        "building_type": pl.String,
        "location_id": pl.Int64,
        "location_slug": pl.String,
        "market_id": pl.Int64,
        "production_method": pl.String,
    }


def _bucket_flow_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "direction": pl.String,
        "bucket": pl.String,
        "save_column": pl.String,
        "amount": pl.Float64,
    }


def _rgo_flow_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "location_id": pl.Int64,
        "location_slug": pl.String,
        "raw_material": pl.String,
        "max_raw_material_workers": pl.Float64,
        "rgo_employed": pl.Float64,
        "direction": pl.String,
        "save_side": pl.String,
        "nominal_amount": pl.Float64,
        "allocated_amount": pl.Float64,
        "allocation_factor": pl.Float64,
    }


def _flow_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "production_method": pl.String,
        "building_id": pl.Int64,
        "building_type": pl.String,
        "location_id": pl.Int64,
        "location_slug": pl.String,
        "direction": pl.String,
        "save_side": pl.String,
        "nominal_amount": pl.Float64,
        "allocated_amount": pl.Float64,
        "allocation_factor": pl.Float64,
        "building_count": pl.Int64,
        "level_sum": pl.Float64,
    }


def _population_flow_schema() -> dict[str, Any]:
    schema = {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "production_method": pl.String,
        "building_id": pl.Int64,
        "building_type": pl.String,
        "location_id": pl.Int64,
        "location_slug": pl.String,
        "source_kind": pl.String,
        "allocation_basis": pl.String,
        "allocation_weight": pl.Float64,
        "employment_share": pl.Float64,
        "employed_total": pl.Float64,
    }
    schema.update({column: pl.Float64 for column in POP_EMPLOYED_COLUMNS})
    return schema


def _market_population_pool_schema() -> dict[str, Any]:
    schema = {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "employed_total": pl.Float64,
    }
    schema.update({column: pl.Float64 for column in POP_EMPLOYED_COLUMNS})
    schema["unemployed_total"] = pl.Float64
    schema.update({column: pl.Float64 for column in POP_UNEMPLOYED_COLUMNS})
    return schema


def _accounting_schema() -> dict[str, Any]:
    return {
        "market_id": pl.Int64,
        "market_center_slug": pl.String,
        "good_id": pl.String,
        "side": pl.String,
        "expected_total": pl.Float64,
        "exported_total": pl.Float64,
        "delta": pl.Float64,
        "supply": pl.Float64,
        "supply_bucket_sum": pl.Float64,
        "supply_graph_total": pl.Float64,
        "supply_delta": pl.Float64,
        "demand": pl.Float64,
        "demand_bucket_sum": pl.Float64,
        "demand_graph_total": pl.Float64,
        "demand_delta": pl.Float64,
        "production_detail_delta": pl.Float64,
        "building_detail_delta": pl.Float64,
        "status": pl.String,
    }

