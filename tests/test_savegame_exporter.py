import json
import os
import time
from dataclasses import replace
from pathlib import Path

import polars as pl
import pytest
from typer.testing import CliRunner

from eu5gameparser.cli import app
from eu5gameparser.domain.eu5 import load_eu5_data
from eu5gameparser.savegame import (
    is_text_save,
    latest_save_path,
    load_savegame_tables,
    population_snapshot_frame,
    write_savegame_explorer_html,
    write_savegame_parquet,
)

FIXTURE_ROOT = Path(__file__).parent / "fixtures" / "eu5"
SAVE_FIXTURE = Path(__file__).parent / "fixtures" / "savegames" / "minimal_text_save.eu5"


def test_latest_save_path_returns_newest_file(tmp_path: Path) -> None:
    older = tmp_path / "older.eu5"
    newer = tmp_path / "newer.eu5"
    older.write_bytes(b"SAV\nmetadata={}")
    newer.write_bytes(b"SAV\nmetadata={}")
    now = time.time()
    os.utime(older, (now - 10, now - 10))
    os.utime(newer, (now, now))

    assert latest_save_path(tmp_path) == newer.resolve()


def test_latest_save_path_returns_none_for_missing_or_empty_dir(tmp_path: Path) -> None:
    assert latest_save_path(tmp_path / "missing") is None
    assert latest_save_path(tmp_path) is None


def test_is_text_save_detects_sav_header_and_metadata() -> None:
    assert is_text_save(SAVE_FIXTURE)


def test_load_savegame_tables_from_text_fixture(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)

    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=data)

    assert tables.save_metadata.item(0, "date") == "1337.1.1"
    assert tables.markets.height == 1
    assert tables.market_food.height == 1
    assert tables.market_goods.height == 3
    assert tables.market_good_bucket_flows.height == 11
    assert tables.locations.height == 3
    assert tables.buildings.height == 1
    assert tables.building_methods.height == 2
    assert tables.rgo_flows.height == 2
    assert tables.production_method_population_flows.height == 4
    assert tables.market_population_pools.height == 2
    building = tables.buildings.row(0, named=True)
    assert building["building_type"] == "mason"
    assert building["market_id"] == 1
    assert building["active_method_ids"] == ["masonry_rework", "stone_bricks"]

    food = tables.market_food.row(0, named=True)
    assert food["market_id"] == 1
    assert food["market_center_slug"] == "stockholm"
    assert food["center_location_id"] == 1
    assert food["food"] == 100.0
    assert food["food_max"] == 120.0
    assert food["food_fill_percent"] == pytest.approx(100.0 / 120.0 * 100.0)
    assert food["food_price"] == 0.5
    assert food["food_supply"] == 8.0
    assert food["food_consumption"] == 10.0
    assert food["food_balance"] == -2.0
    assert food["food_not_traded"] == -2.0
    assert food["missing"] == 2.0
    assert food["population"] == 42.0
    assert food["capacity"] == 5.0
    assert food["food_per_population"] == pytest.approx(100.0 / 42.0)
    assert food["months_of_food"] == pytest.approx(10.0)

    # net of assimilation and levies (0 + 3 + 6); the pure-Python exporter gave the same 9.0
    assert tables.locations.select(pl.col("unemployed_total").sum()).item() == pytest.approx(9.0)
    assert tables.locations.select(pl.col("unemployed_laborers").sum()).item() == pytest.approx(
        5.0
    )
    assert tables.locations.select(pl.col("unemployed_burghers").sum()).item() == pytest.approx(
        4.0
    )
    # assimilation and levies take the peasants' unemployment to 0 (as in the pure-Python exporter)
    assert tables.locations.select(pl.col("unemployed_peasants").sum()).item() == pytest.approx(0.0)
    market_pool = tables.market_population_pools.filter(pl.col("market_id") == 1).row(
        0, named=True
    )
    assert market_pool["employed_total"] == pytest.approx(4.0)
    assert market_pool["employed_laborers"] == pytest.approx(4.0)
    assert market_pool["unemployed_total"] == pytest.approx(9.0)
    assert market_pool["unemployed_laborers"] == pytest.approx(5.0)
    global_pool = tables.market_population_pools.filter(pl.col("market_id").is_null()).row(
        0, named=True
    )
    assert global_pool["market_center_slug"] == "Global"
    assert global_pool["employed_total"] == pytest.approx(market_pool["employed_total"])
    assert global_pool["unemployed_total"] == pytest.approx(market_pool["unemployed_total"])

    masonry = tables.market_goods.filter(pl.col("good_id") == "masonry").row(0, named=True)
    assert masonry["goods_category"] == "produced"
    assert masonry["goods_designation"] is None
    assert masonry["default_price"] == 8.0
    assert masonry["net"] == 8.0
    assert masonry["supplied_Production"] == 10.0
    assert masonry["supplied_Trade"] == 1.0
    assert masonry["demanded_Pops"] == 2.0
    assert masonry["demanded_Trade"] == 1.0
    # bucket columns come from the save (the pure-Python exporter produced exactly these)
    buckets = [c for c in tables.market_goods.columns if c.startswith(("supplied_", "demanded_", "taken_"))]
    assert buckets == [
        "demanded_Building", "demanded_BurgherTrades", "demanded_Construction", "demanded_Pops",
        "demanded_Trade", "supplied_BurgherTrades", "supplied_Production", "supplied_Trade",
        "taken_Building", "taken_BurgherTrades", "taken_Construction", "taken_Pops", "taken_Trade",
    ]


def test_population_snapshot_reconciles_pop_types_and_peasant_employment(
    tmp_path: Path,
) -> None:
    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=_fixture_eu5_data(tmp_path))
    locations = pl.DataFrame(
        [
            {
                "location_id": 2,
                "slug": "norrtalje",
                "total_population": 10.0,
                "population_nobles": 0.0,
                "population_clergy": 0.0,
                "population_burghers": 0.0,
                "population_laborers": 0.0,
                "population_soldiers": 0.0,
                "population_peasants": 10.0,
                "population_slaves": 0.0,
                "population_tribesmen": 0.0,
                "employed_peasants": 999.0,
                "unemployed_peasants": 5.0,
            }
        ]
    )
    tables = replace(tables, locations=locations)

    snapshot = population_snapshot_frame(tables)

    assert snapshot.height == tables.locations.height
    assert snapshot["location_tag"].n_unique() == snapshot.height
    assert snapshot.item(0, "employed_peasants") == 5.0
    assert snapshot.item(0, "unemployed_peasants") == 5.0
    assert "reported_unemployed_peasants" not in snapshot.columns
    assert "rgo_employed_peasants" not in snapshot.columns
    assert snapshot.select(
        (
            pl.col("employed_peasants")
            + pl.col("unemployed_peasants")
            - pl.col("population_peasants")
        )
        .abs()
        .max()
    ).item() == pytest.approx(0.0)
    population_columns = [
        column
        for column in snapshot.columns
        if column.startswith("population_")
    ]
    assert snapshot.select(
        (pl.sum_horizontal(population_columns) - pl.col("total_population"))
        .abs()
        .max()
    ).item() == pytest.approx(0.0)
    assert snapshot["snapshot_date"].unique().to_list() == ["1337.1.1"]


def test_production_method_flows_reconcile_to_save_buckets(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)

    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=data)

    checks = tables.accounting_checks
    assert checks.height == 3
    assert checks["status"].to_list() == ["ok"] * checks.height
    assert checks.select(pl.col("delta").abs().max()).item() < 1e-6
    assert tables.production_method_good_flows.height == 6
    assert tables.rgo_flows.height == 2

    masonry_output = tables.production_method_good_flows.filter(
        (pl.col("good_id") == "masonry")
        & (pl.col("direction") == "output")
        & (pl.col("production_method") == "stone_bricks")
    ).row(0, named=True)
    assert masonry_output["production_method"] == "stone_bricks"
    assert masonry_output["nominal_amount"] == 1.0
    assert masonry_output["allocated_amount"] == pytest.approx(6.25)
    assert masonry_output["allocation_factor"] == pytest.approx(6.25)
    assert masonry_output["building_count"] == 1
    assert masonry_output["level_sum"] == 2.0

    masonry_rework_output = tables.production_method_good_flows.filter(
        (pl.col("good_id") == "masonry")
        & (pl.col("direction") == "output")
        & (pl.col("production_method") == "masonry_rework")
    ).row(0, named=True)
    assert masonry_rework_output["nominal_amount"] == 0.6
    assert masonry_rework_output["allocated_amount"] == pytest.approx(3.75)

    stone_input = tables.production_method_good_flows.filter(
        (pl.col("good_id") == "stone") & (pl.col("direction") == "input")
    ).row(0, named=True)
    assert stone_input["nominal_amount"] == 0.8
    assert stone_input["allocated_amount"] == 8.0

    clay_input = tables.production_method_good_flows.filter(
        (pl.col("good_id") == "clay") & (pl.col("direction") == "input")
    ).row(0, named=True)
    assert clay_input["production_method"] == "unattributed building demand"
    assert clay_input["allocated_amount"] == 2.0

    clay_rgos = tables.rgo_flows.filter(pl.col("good_id") == "clay")
    assert set(clay_rgos["location_slug"].to_list()) == {"norrtalje", "uppsala"}
    assert clay_rgos.select(pl.col("allocated_amount").sum()).item() == 6.0


def test_population_flows_split_building_employment_by_method_value(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)

    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=data)

    population = tables.production_method_population_flows
    building_population = population.filter(pl.col("source_kind") == "building")
    assert building_population.select(pl.col("employed_total").sum()).item() == pytest.approx(2.0)

    stone_bricks = building_population.filter(
        pl.col("production_method") == "stone_bricks"
    ).row(0, named=True)
    masonry_rework = building_population.filter(
        pl.col("production_method") == "masonry_rework"
    ).row(0, named=True)

    assert stone_bricks["good_id"] == "masonry"
    assert stone_bricks["allocation_basis"] == "output_value"
    assert stone_bricks["employment_share"] == pytest.approx(0.625)
    assert stone_bricks["employed_total"] == pytest.approx(1.25)
    assert stone_bricks["employed_laborers"] == pytest.approx(1.25)
    assert stone_bricks["employed_nobles"] == 0.0

    assert masonry_rework["employment_share"] == pytest.approx(0.375)
    assert masonry_rework["employed_total"] == pytest.approx(0.75)
    assert masonry_rework["employed_laborers"] == pytest.approx(0.75)

    rgo_population = population.filter(pl.col("source_kind") == "rgo")
    assert rgo_population.select(pl.col("employed_total").sum()).item() == pytest.approx(2.0)
    assert rgo_population.select(pl.col("employed_laborers").sum()).item() == pytest.approx(2.0)


def test_write_savegame_parquet_writes_all_tables(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)
    output = tmp_path / "savegame"

    write_savegame_parquet(output, save_path=SAVE_FIXTURE, eu5_data=data)

    expected = {
        "save_metadata",
        "markets",
        "market_food",
        "market_goods",
        "market_good_bucket_flows",
        "locations",
        "buildings",
        "building_methods",
        "rgo_flows",
        "production_method_good_flows",
        "production_method_population_flows",
        "market_population_pools",
        "accounting_checks",
        "countries",
        "population",
        "provinces",
        "cultures",
        "religions",
        "estates",
        "loans",
        "characters",
        "dynasties",
        "goods_catalog",
        "building_catalog",
        "production_method_catalog",
        # engine-only tables kept as they are (engine.DATASET_ENGINE_TABLES); the fixture has no trade or AI data
        "trades",
        "merchants",
        "country_ai",
        "location_institutions",
        "town_rights",
        "industry_promotions",
        "province_food",
        "country_budget",
        "estate_ledger",
        "location_estate_tax",
        "country_advances",
        "disease_outbreaks",
        "disease_deaths",
        "disease_location_state",
        "expeditions",
        "great_site_markers",
        "country_government",
        "works_of_art",
        "constructions",
        "migrations",
        "market_migration_receivers",
        "wars",
        "game_rules",
        "estate_copay_counters",
        "slider_demand_countries",
        "slider_demand_markets",
        "building_method_inputs",
    }
    assert {path.stem for path in output.glob("*.parquet")} == expected
    core_expected = expected - {
        "trades",
        "merchants",
        "country_ai",
        "location_institutions",
        "town_rights",
        "industry_promotions",
        "province_food",
        "country_budget",
        "estate_ledger",
        "location_estate_tax",
        "country_advances",
        "countries",
        "population",
        "provinces",
        "cultures",
        "religions",
        "estates",
        "loans",
        "characters",
        "dynasties",
        "disease_outbreaks",
        "disease_deaths",
        "disease_location_state",
        "expeditions",
        "great_site_markers",
        "country_government",
        "works_of_art",
        "constructions",
        "migrations",
        "market_migration_receivers",
        "wars",
        "game_rules",
        "estate_copay_counters",
        "slider_demand_countries",
        "slider_demand_markets",
        "building_method_inputs",
    }
    for name in core_expected:
        assert pl.read_parquet(output / f"{name}.parquet").height >= 1


def test_savegame_explorer_lists_every_parser_good(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)
    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=data)

    catalog_goods = set(tables.goods_catalog["good_id"].to_list())
    market_goods = set(tables.market_goods["good_id"].to_list())
    assert catalog_goods == set(data.goods["name"].to_list())
    assert catalog_goods - market_goods, "fixture should have goods no market trades"

    path = write_savegame_explorer_html(tables, tmp_path / "savegame_explorer.html")
    payload = _embedded_payload(path.read_text(encoding="utf-8"))
    assert {row["good_id"] for row in payload["goods"]} == catalog_goods | market_goods
    untraded = next(row for row in payload["goods"] if row["good_id"] not in market_goods)
    assert untraded["supply"] == 0.0
    assert untraded["type"] is not None


def test_write_savegame_explorer_html_embeds_market_graph_data(tmp_path: Path) -> None:
    data = _fixture_eu5_data(tmp_path)
    tables = load_savegame_tables(save_path=SAVE_FIXTURE, eu5_data=data)

    path = write_savegame_explorer_html(tables, tmp_path / "savegame_explorer.html")
    html = path.read_text(encoding="utf-8")

    assert path.exists()
    assert "EU5 Savegame Market Explorer" in html
    assert "cytoscape.min.js" in html
    assert "Overview" in html
    assert "Food Market" not in html
    assert "Good Flow" in html
    assert "const payload =" in html
    assert '"foodMarkets":' not in html
    assert '"populationPools":' in html
    assert '"goodNames":' in html
    assert '"buildingNames":' in html
    assert '"methodNames":' in html
    assert '"good_id": "masonry"' in html
    assert '"production_method": "stone_bricks"' in html
    assert "function graphElements" in html
    assert "function renderOverviewGraph" in html
    assert "function renderFoodMarketTable" not in html
    assert "function renderFoodGraph" not in html
    assert "function goodName" in html
    assert 'id="pricesTab"' in html
    assert 'id="priceHeatmap"' in html
    assert "function worldPriceStats" in html
    assert "function renderHeatmap" in html
    assert "{{" not in html.split("<script>", 1)[1], "prices script must not carry f-string braces"
    assert 'id="goodsHeaderRow"' in html
    assert 'id="goodsFooterRow"' in html
    assert 'id="labourPool"' in html
    assert "let overviewSort = { key: \"net\", direction: \"desc\", absolute: true }" in html
    assert "function formatOverviewNumber" in html
    assert "maximumFractionDigits: 0" in html
    assert "function setNumericCell" in html
    assert "element.title = exactNumberTitle(value)" in html
    assert "font-variant-numeric: tabular-nums" in html
    assert "td:first-child" in html
    assert "function compareOverviewRows" in html
    assert "function sortedOverviewRows" in html
    assert "function setOverviewSort" in html
    assert "function renderTableHeader" in html
    assert "function renderTableFooter" in html
    assert "function renderLabourPool" in html
    assert "function selectedPopulationPool" in html
    assert "function renderDesignationLabourSummary" in html
    assert "function designationLabourRows" in html
    assert "function enhanceSearchInput" in html
    assert "suppressNextSelect" in html
    assert "pickerClick" in html
    assert 'event.key === "Enter"' in html
    assert 'event.key === "Escape"' in html
    assert "input.select()" in html
    assert 'id="designationLabourSummary"' in html
    assert "designation-labour-summary" in html
    assert '{ key: "designation", label: "Designation", numeric: false }' in html
    assert '{ key: "type", label: "Type", numeric: false }' in html
    assert "sort-header" in html
    assert "sort-indicator" in html
    assert "location_count" in html
    payload = _embedded_payload(html)
    assert "foodMarkets" not in payload
    assert "bucketFlows" in payload
    assert "rgoFlows" in payload
    assert "populationPools" in payload
    assert "employed_laborers" in payload["goods"][0]
    assert "unemployed_total" not in payload["goods"][0]
    masonry_good = next(row for row in payload["goods"] if row["good_id"] == "masonry")
    assert masonry_good["type"] == "produced"
    assert masonry_good["designation"] == "produced"
    assert any(row["type"] == "produced" for row in payload["marketGoods"])
    assert all(
        row["designation"] == "produced"
        for row in payload["marketGoods"]
        if row["type"] == "produced"
    )
    assert all("designation" in row for row in payload["marketGoods"])
    food = tables.market_food.row(0, named=True)
    assert food["food_balance"] == -2.0
    assert food["food_fill_percent"] == pytest.approx(100.0 / 120.0 * 100.0)
    assert food["months_of_food"] == 10.0
    # peasants' unemployment is net of assimilation and levies: 0 + 3 + 6 (the pure-Python exporter agrees)
    assert any(row.get("unemployed_total", 0) == 9.0 for row in payload["populationPools"])
    assert any(row.get("employed_laborers", 0) > 0 for row in payload["marketGoods"])
    assert all("unemployed_laborers" not in row for row in payload["marketGoods"])
    assert any(row.get("employed_total", 0) > 0 for row in payload["flows"])
    assert _graph_supply(payload, "masonry") == 11.0
    assert _graph_demand(payload, "masonry") == 3.0
    assert any(row.get("building_count") == 1 for row in payload["flows"])
    assert any(row.get("location_slug") == "norrtalje" for row in payload["rgoFlows"])
    assert any(row.get("location_slug") == "uppsala" for row in payload["rgoFlows"])
    designation_summary = _designation_labour_summary(payload["goods"])
    # every catalog good is listed, traded or not
    produced_goods = tables.goods_catalog.filter(pl.col("goods_category") == "produced").height
    assert designation_summary["produced"]["goods"] == produced_goods
    assert designation_summary["produced"]["employed_total"] == pytest.approx(4.0)
    clay_rgos = _rgo_graph_rows(payload, "clay")
    assert len(clay_rgos) == 1
    assert clay_rgos[0]["allocated_amount"] == 6.0
    assert clay_rgos[0]["location_count"] == 2
    assert clay_rgos[0]["rgo_employed"] == 2.0
    assert clay_rgos[0]["employed_laborers"] == 2.0
    assert clay_rgos[0]["max_raw_material_workers"] == 2.0


def test_savegame_cli_writes_parquet_tables(tmp_path: Path) -> None:
    output = tmp_path / "cli_savegame"
    result = CliRunner().invoke(
        app,
        [
            "savegame",
            "--save",
            str(SAVE_FIXTURE),
            "--output",
            str(output),
            "--load-order",
            str(_load_order_file(tmp_path)),
            "--profile",
            "vanilla",
        ],
    )

    assert result.exit_code == 0, result.stdout
    assert "Savegame" in result.stdout
    assert "save:" in result.stdout
    assert "date: 1337.1.1" in result.stdout
    assert f"parquet: {output}" in result.stdout
    assert "explorer:" in result.stdout
    assert "market_goods: 3" in result.stdout
    assert (output / "production_method_good_flows.parquet").exists()
    assert (output / "savegame_explorer.html").exists()
    assert (output / "market_good_bucket_flows.parquet").exists()
    assert (output / "market_food.parquet").exists()
    assert (output / "rgo_flows.parquet").exists()
    assert (output / "production_method_population_flows.parquet").exists()
    assert (output / "market_population_pools.parquet").exists()
    assert pl.read_parquet(output / "accounting_checks.parquet")["status"].to_list() == ["ok"] * 3


@pytest.mark.integration
def test_latest_real_save_integration_when_available(tmp_path: Path) -> None:
    save = latest_save_path()
    if save is None:
        pytest.skip("No local EU5 saves available.")
    if not is_text_save(save):
        pytest.skip("Latest local save is not text-format.")

    output = tmp_path / "real_save"
    result = CliRunner().invoke(
        app,
        [
            "savegame",
            "--save",
            str(save),
            "--output",
            str(output),
        ],
    )

    assert result.exit_code == 0, result.stdout
    checks = pl.read_parquet(output / "accounting_checks.parquet")
    assert checks.height > 0
    assert set(checks["status"].unique().to_list()) == {"ok"}
    assert pl.read_parquet(output / "market_goods.parquet").height > 0
    assert pl.read_parquet(output / "buildings.parquet").height > 0


def _load_order_file(tmp_path: Path) -> Path:
    path = tmp_path / "load_order.toml"
    path.write_text(
        f"""
[paths]
vanilla_root = "{FIXTURE_ROOT.as_posix()}"

[profiles]
vanilla = ["vanilla"]
""".strip(),
        encoding="utf-8",
    )
    return path


def _fixture_eu5_data(tmp_path: Path):
    return load_eu5_data(profile="vanilla", load_order_path=_load_order_file(tmp_path))


def _embedded_payload(html: str) -> dict:
    marker = "    const payload = "
    start = html.index(marker) + len(marker)
    end = html.index(";\n    const goods", start)
    return json.loads(html[start:end])


def _graph_supply(payload: dict, good: str, market_id: int | None = None) -> float:
    return sum(
        row["amount"]
        for row in payload["bucketFlows"]
        if row["good_id"] == good
        and row["direction"] == "supply"
        and (market_id is None or row["market_id"] == market_id)
    )


def _graph_demand(payload: dict, good: str, market_id: int | None = None) -> float:
    return sum(
        row["amount"]
        for row in payload["bucketFlows"]
        if row["good_id"] == good
        and row["direction"] == "demand"
        and (market_id is None or row["market_id"] == market_id)
    )


def _rgo_graph_rows(payload: dict, good: str, market_id: int | None = None) -> list[dict]:
    grouped: dict[str, dict] = {}
    for row in payload["rgoFlows"]:
        if row["good_id"] != good or (market_id is not None and row["market_id"] != market_id):
            continue
        current = grouped.setdefault(
            row["good_id"],
            {
                "good_id": row["good_id"],
                "allocated_amount": 0.0,
                "nominal_amount": 0.0,
                "rgo_employed": 0.0,
                "employed_laborers": 0.0,
                "max_raw_material_workers": 0.0,
                "location_count": 0,
            },
        )
        current["allocated_amount"] += row.get("allocated_amount") or 0.0
        current["nominal_amount"] += row.get("nominal_amount") or 0.0
        current["rgo_employed"] += row.get("rgo_employed") or 0.0
        current["employed_laborers"] += row.get("employed_laborers") or 0.0
        current["max_raw_material_workers"] += row.get("max_raw_material_workers") or 0.0
        current["location_count"] += 1
    return sorted(grouped.values(), key=lambda item: abs(item["allocated_amount"]), reverse=True)


def _designation_labour_summary(rows: list[dict]) -> dict[str, dict[str, float]]:
    summary: dict[str, dict[str, float]] = {}
    for row in rows:
        designation = row.get("designation") or "n/a"
        current = summary.setdefault(designation, {"goods": 0, "employed_total": 0.0})
        current["goods"] += 1
        current["employed_total"] += row.get("employed_total") or 0.0
    return summary


def test_engine_extra_tables_keep_only_great_site_markers(tmp_path: Path) -> None:
    from eu5gameparser.savegame.engine import engine_extra_tables

    names = ["pp_site_gems", "pp_site_known", "pp_hs_gems_x", "pp_surveyed_minerals", "pp_mk_food", "pp_sites_other"]
    pl.DataFrame({"location_id": list(range(len(names))), "name": names, "value": [3.0, 1.0, 1.0, 1.0, 5.0, 1.0]}).write_parquet(
        tmp_path / "location_variables.parquet"
    )
    pl.DataFrame({"expedition_type": ["pp_prospecting_expedition"], "running": [False]}).write_parquet(
        tmp_path / "expeditions.parquet"
    )
    tables = engine_extra_tables(tmp_path)
    assert tables["great_site_markers"]["name"].to_list() == names[:4]
    assert tables["expeditions"].height == 1
    assert "location_variables" not in tables


def test_engine_extra_tables_keep_only_the_copay_counters(tmp_path: Path) -> None:
    from eu5gameparser.savegame.engine import engine_extra_tables

    names = ["pp_cp_paid_nobles", "pp_cp_orders_nobles", "pp_cplan_budget", "pp_site_open_gems"]
    pl.DataFrame({"country_id": [1, 1, 1, 2], "name": names, "value": [120.0, 4.0, 50.0, 1.0]}).write_parquet(
        tmp_path / "country_variables.parquet"
    )
    tables = engine_extra_tables(tmp_path)
    assert tables["estate_copay_counters"]["name"].to_list() == names[:2]
    assert "country_variables" not in tables


def test_engine_extra_tables_keep_only_the_methods_short_of_inputs(tmp_path: Path) -> None:
    from eu5gameparser.savegame.engine import engine_extra_tables

    pl.DataFrame({"building_id": [1, 1, 2], "method": ["weave", "dye", "weave"], "input": [None, 0.4, 0.0]}).write_parquet(
        tmp_path / "building_method_inputs.parquet"
    )
    assert engine_extra_tables(tmp_path)["building_method_inputs"]["input"].to_list() == [0.4, 0.0]


def test_engine_extra_tables_keep_the_slider_demand_of_countries_and_markets(tmp_path: Path) -> None:
    from eu5gameparser.savegame.engine import engine_extra_tables

    country = ["pp_sd_court_bill", "pp_sd_court_goods", "pp_cp_paid_nobles"]
    pl.DataFrame({"country_id": [1, 1, 1], "name": country, "value": [3.4, 1.7, 120.0]}).write_parquet(
        tmp_path / "country_variables.parquet"
    )
    market = ["pp_sd_court_europe", "pp_sd_any", "pp_site_gems"]
    pl.DataFrame({"location_id": [5, 5, 6], "name": market, "value": [0.22, 1.0, 3.0]}).write_parquet(
        tmp_path / "location_variables.parquet"
    )
    tables = engine_extra_tables(tmp_path)
    assert tables["slider_demand_countries"]["name"].to_list() == country[:2]
    assert tables["slider_demand_markets"]["name"].to_list() == market[:2]
    assert tables["great_site_markers"]["name"].to_list() == market[2:]
