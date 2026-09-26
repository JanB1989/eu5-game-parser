from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.savegame.exporter import (
    POP_EMPLOYED_COLUMNS,
    POP_UNEMPLOYED_COLUMNS,
    SavegameTables,
)


def write_savegame_explorer_html(tables: SavegameTables, path: str | Path) -> Path:
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(_standalone_html(_payload(tables)), encoding="utf-8")
    return output_path


def _payload(tables: SavegameTables) -> dict[str, Any]:
    market_goods = tables.market_goods
    flows = tables.production_method_good_flows
    population_flows = tables.production_method_population_flows
    metadata = tables.save_metadata.to_dicts()[0] if not tables.save_metadata.is_empty() else {}

    return {
        "metadata": metadata,
        "markets": _market_rows(tables.markets),
        "goods": _goods_rows(market_goods, population_flows, tables.goods_catalog),
        "marketGoods": _selected_market_goods_rows(market_goods, population_flows),
        "bucketFlows": _bucket_flow_rows(tables.market_good_bucket_flows),
        "flows": _flow_rows(flows, population_flows),
        "rgoFlows": _rgo_flow_rows(tables.rgo_flows, population_flows),
        "populationPools": _population_pool_rows(tables.market_population_pools),
        "goodNames": _name_map(tables.goods_catalog, "good_id", "good_name"),
        "buildingNames": _name_map(tables.building_catalog, "building_type", "building_name"),
        "methodNames": _name_map(
            tables.production_method_catalog, "production_method", "production_method_name"
        ),
    }


def _name_map(catalog: pl.DataFrame, key: str, name: str) -> dict[str, str]:
    """In-game names from a parser catalog; keys whose name is just the key are left out."""
    if catalog.is_empty() or key not in catalog.columns or name not in catalog.columns:
        return {}
    return {
        row[key]: row[name]
        for row in catalog.select([key, name]).to_dicts()
        if row[key] and row[name] and row[name] != row[key]
    }


def _market_rows(markets: pl.DataFrame) -> list[dict[str, Any]]:
    if markets.is_empty():
        return []
    return markets.select(
        [
            "market_id",
            "market_center_slug",
            "center_location_id",
            "food",
            "food_max",
            "price",
            "population",
            "capacity",
        ]
    ).sort("market_id").to_dicts()


def _goods_rows(
    market_goods: pl.DataFrame,
    population_flows: pl.DataFrame,
    goods_catalog: pl.DataFrame | None = None,
) -> list[dict[str, Any]]:
    """One row per good: every good the parser knows, with the save's market totals where it has any."""
    population_by_good = _population_by_key(population_flows, ["good_id"])
    rows_by_good: dict[str, dict[str, Any]] = {}
    if not market_goods.is_empty():
        for row in (
            market_goods.group_by("good_id")
            .agg(
                [
                    _first_optional_column(market_goods, "goods_designation", "designation"),
                    _first_optional_column(market_goods, "goods_category", "type"),
                    pl.col("supply").fill_null(0).sum().alias("supply"),
                    pl.col("demand").fill_null(0).sum().alias("demand"),
                    pl.col("net").fill_null(0).sum().alias("net"),
                    pl.col("stockpile").fill_null(0).sum().alias("stockpile"),
                    pl.col("price").mean().alias("avg_price"),
                    pl.col("default_price").max().alias("default_price"),
                ]
            )
            .to_dicts()
        ):
            rows_by_good[row["good_id"]] = row
    if goods_catalog is not None and not goods_catalog.is_empty():
        for good in goods_catalog.to_dicts():
            row = rows_by_good.setdefault(
                good["good_id"],
                {
                    "good_id": good["good_id"],
                    "supply": 0.0,
                    "demand": 0.0,
                    "net": 0.0,
                    "stockpile": 0.0,
                    "avg_price": None,
                },
            )
            row["designation"] = row.get("designation") or good.get("goods_designation")
            row["type"] = row.get("type") or good.get("goods_category")
            if row.get("default_price") is None:
                row["default_price"] = good.get("default_price")
    return [
        _merge_population(
            _normalize_goods_designation(rows_by_good[good_id]), (good_id,), population_by_good
        )
        for good_id in sorted(rows_by_good)
    ]


def _selected_market_goods_rows(
    market_goods: pl.DataFrame, population_flows: pl.DataFrame
) -> list[dict[str, Any]]:
    if market_goods.is_empty():
        return []
    population_by_market_good = _population_by_key(population_flows, ["market_id", "good_id"])
    columns = [
        "market_id",
        "market_center_slug",
        "good_id",
        "goods_designation",
        "goods_category",
        "price",
        "default_price",
        "supply",
        "demand",
        "net",
        "stockpile",
        "supplied_Production",
        "demanded_Building",
    ]
    selected = [column for column in columns if column in market_goods.columns]
    rows = market_goods.select(selected).sort(["market_id", "good_id"]).to_dicts()
    for row in rows:
        row["designation"] = row.pop("goods_designation", None)
        row["type"] = row.pop("goods_category", None)
        _normalize_goods_designation(row)
    return [
        _merge_population(row, (row["market_id"], row["good_id"]), population_by_market_good)
        for row in rows
    ]


def _first_optional_column(table: pl.DataFrame, column: str, alias: str) -> pl.Expr:
    if column not in table.columns:
        return pl.lit(None, dtype=pl.String).alias(alias)
    return pl.col(column).drop_nulls().first().alias(alias)


def _normalize_goods_designation(row: dict[str, Any]) -> dict[str, Any]:
    if not row.get("designation") and row.get("type") == "produced":
        row["designation"] = "produced"
    return row


def _flow_rows(flows: pl.DataFrame, population_flows: pl.DataFrame) -> list[dict[str, Any]]:
    if flows.is_empty():
        return []
    population_by_method = _population_by_key(
        population_flows, ["market_id", "production_method", "building_type"]
    )
    rows = (
        flows.group_by(
            [
                "market_id",
                "market_center_slug",
                "good_id",
                "direction",
                "production_method",
                "building_type",
            ]
        )
        .agg(
            [
                pl.col("allocated_amount").fill_null(0).sum().alias("allocated_amount"),
                pl.col("nominal_amount").fill_null(0).sum().alias("nominal_amount"),
                pl.col("building_count").fill_null(0).sum().alias("building_count"),
                pl.col("level_sum").fill_null(0).sum().alias("level_sum"),
            ]
        )
        .sort(["good_id", "direction", "production_method"])
        .to_dicts()
    )
    return [
        _merge_population(
            row,
            (row["market_id"], row["production_method"], row["building_type"]),
            population_by_method,
        )
        for row in rows
    ]


def _bucket_flow_rows(bucket_flows: pl.DataFrame) -> list[dict[str, Any]]:
    if bucket_flows.is_empty():
        return []
    return bucket_flows.sort(["market_id", "good_id", "direction", "bucket"]).to_dicts()


def _rgo_flow_rows(rgo_flows: pl.DataFrame, population_flows: pl.DataFrame) -> list[dict[str, Any]]:
    if rgo_flows.is_empty():
        return []
    rgo_population = population_flows.filter(pl.col("source_kind") == "rgo")
    population_by_rgo = _population_by_key(rgo_population, ["market_id", "good_id", "location_id"])
    rows = (
        rgo_flows.group_by(
            [
                "market_id",
                "market_center_slug",
                "good_id",
                "location_id",
                "location_slug",
                "raw_material",
            ]
        )
        .agg(
            [
                pl.col("allocated_amount").fill_null(0).sum().alias("allocated_amount"),
                pl.col("nominal_amount").fill_null(0).sum().alias("nominal_amount"),
                pl.col("rgo_employed").fill_null(0).sum().alias("rgo_employed"),
                pl.col("max_raw_material_workers")
                .fill_null(0)
                .sum()
                .alias("max_raw_material_workers"),
            ]
        )
        .sort(["good_id", "allocated_amount"], descending=[False, True])
        .to_dicts()
    )
    return [
        _merge_population(
            row,
            (row["market_id"], row["good_id"], row["location_id"]),
            population_by_rgo,
        )
        for row in rows
    ]


def _population_pool_rows(population_pools: pl.DataFrame) -> list[dict[str, Any]]:
    if population_pools.is_empty():
        return []
    columns = [
        "market_id",
        "market_center_slug",
        "employed_total",
        *POP_EMPLOYED_COLUMNS,
        "unemployed_total",
        *POP_UNEMPLOYED_COLUMNS,
    ]
    selected = [column for column in columns if column in population_pools.columns]
    return population_pools.select(selected).sort("market_id", nulls_last=False).to_dicts()


def _population_by_key(
    population_flows: pl.DataFrame, keys: list[str]
) -> dict[tuple[Any, ...], dict[str, float]]:
    if population_flows.is_empty():
        return {}
    columns = [*keys, "employed_total", *POP_EMPLOYED_COLUMNS]
    selected = [column for column in columns if column in population_flows.columns]
    grouped = (
        population_flows.select(selected)
        .group_by(keys)
        .agg(
            [
                pl.col("employed_total").fill_null(0).sum().alias("employed_total"),
                *[
                    pl.col(column).fill_null(0).sum().alias(column)
                    for column in POP_EMPLOYED_COLUMNS
                    if column in population_flows.columns
                ],
            ]
        )
    )
    result: dict[tuple[Any, ...], dict[str, float]] = {}
    for row in grouped.to_dicts():
        key = tuple(row.get(column) for column in keys)
        result[key] = {
            "employed_total": row.get("employed_total") or 0.0,
            **{column: row.get(column) or 0.0 for column in POP_EMPLOYED_COLUMNS},
        }
    return result


def _merge_population(
    row: dict[str, Any],
    key: tuple[Any, ...],
    population: dict[tuple[Any, ...], dict[str, float]],
) -> dict[str, Any]:
    values = population.get(
        key,
        {"employed_total": 0.0, **{column: 0.0 for column in POP_EMPLOYED_COLUMNS}},
    )
    return {**row, **values}


# Prices view: plain strings (not f-strings) so the JavaScript keeps single braces.
_PRICES_CSS = r"""
    thead { position: sticky; top: 0; z-index: 3; }
    thead th { position: static; }
    th.group {
      border-bottom: 2px solid #d7e0ec;
      color: #334155;
      text-align: center;
    }
    td.heat { color: #172033; }
    .price-panel {
      align-content: start;
      background: #f6f8fb;
      display: grid;
      gap: 12px;
      min-height: 0;
      min-width: 0;
      overflow: auto;
      padding: 12px;
    }
    .price-card {
      background: #ffffff;
      border: 1px solid #d7e0ec;
      border-radius: 8px;
      display: grid;
      gap: 12px;
      min-width: 0;
      padding: 12px;
    }
    .section-title { font-size: 14px; font-weight: 700; }
    .price-key { color: #5b677a; font-size: 12px; font-weight: 400; margin-left: 6px; }
    .price-tiles {
      display: grid;
      gap: 8px;
      grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
    }
    .price-tile {
      background: #f8fafc;
      border: 1px solid #dce5ef;
      border-radius: 6px;
      padding: 8px;
    }
    .price-tile .metric-value { font-size: 15px; font-variant-numeric: tabular-nums; }
    .price-tile-sub {
      color: #5b677a;
      font-size: 12px;
      font-variant-numeric: tabular-nums;
      margin-top: 2px;
    }
    .price-split {
      display: grid;
      gap: 12px;
      grid-template-columns: minmax(0, 1.5fr) minmax(0, 1fr);
    }
    .price-lists { display: grid; gap: 10px; align-content: start; }
    .price-list-title {
      color: #5b677a;
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
    }
    .price-list { display: grid; gap: 2px; }
    .price-list button {
      border: 0;
      border-radius: 4px;
      display: grid;
      font-size: 12px;
      font-variant-numeric: tabular-nums;
      gap: 10px;
      grid-template-columns: minmax(0, 1fr) auto auto;
      min-height: 26px;
      padding: 3px 6px;
      text-align: left;
    }
    .price-list button span:first-child { overflow: hidden; text-overflow: ellipsis; }
    .price-list button span:last-child { color: #5b677a; min-width: 52px; text-align: right; }
    .histogram svg { display: block; height: auto; width: 100%; }
    .heatmap-head {
      align-items: flex-end;
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      justify-content: space-between;
    }
    .heatmap-legend {
      align-items: center;
      color: #5b677a;
      display: flex;
      flex-wrap: wrap;
      font-size: 11px;
      gap: 16px;
    }
    .legend-scale { display: grid; gap: 2px; width: 280px; }
    .legend-bar { border-radius: 3px; height: 10px; }
    .legend-ticks { height: 14px; position: relative; }
    .legend-ticks span { position: absolute; transform: translateX(-50%); white-space: nowrap; }
    .legend-swatch {
      background: #ffffff;
      border: 1px solid #c5d0de;
      display: inline-block;
      height: 10px;
      margin-right: 4px;
      vertical-align: middle;
      width: 12px;
    }
    .heatmap-scroll { overflow-x: auto; }
    #priceHeatmap { cursor: crosshair; display: block; }
    .price-tooltip {
      background: #172033;
      border-radius: 6px;
      box-shadow: 0 4px 12px rgba(15, 23, 42, 0.25);
      color: #ffffff;
      font-size: 12px;
      font-variant-numeric: tabular-nums;
      line-height: 1.45;
      padding: 6px 8px;
      pointer-events: none;
      position: fixed;
      white-space: pre;
      z-index: 20;
    }
    @media (max-width: 1100px) {
      .price-split { grid-template-columns: 1fr; }
    }
"""

_PRICES_JS = r"""
    // ---- Prices view: every price as absolute and as a multiple of the good's base (default) price ----
    const PRICE_FLOOR = 0.2;  // engine price floor: 20 % of the base price
    const PRICE_CAP = 3.0;    // highest multiple of base the engine lets a price reach (observed in saves)
    const HISTOGRAM_BINS = 14;
    const HEAT_STOPS = [
      [-1, [24, 79, 149]],
      [-0.5, [85, 152, 231]],
      [0, [235, 233, 228]],
      [0.5, [230, 103, 103]],
      [1, [168, 47, 46]]
    ];
    const worldPriceColumns = [
      { key: "name", label: "Good", format: "text" },
      { key: "base", label: "Base", format: "price", group: "Absolute", title: "Default price" },
      { key: "avg_abs", label: "Avg", format: "price", group: "Absolute", title: "Volume-weighted average price" },
      { key: "min_abs", label: "Min", format: "price", group: "Absolute" },
      { key: "max_abs", label: "Max", format: "price", group: "Absolute" },
      { key: "avg_ratio", label: "Avg", format: "ratio", heat: true, group: "× base", title: "Volume-weighted average ÷ base" },
      { key: "median_ratio", label: "Median", format: "ratio", heat: true, group: "× base" },
      { key: "p10_ratio", label: "P10", format: "ratio", heat: true, group: "× base", title: "10 % of markets are cheaper" },
      { key: "p90_ratio", label: "P90", format: "ratio", heat: true, group: "× base", title: "10 % of markets are dearer" },
      { key: "spread", label: "P90÷P10", format: "ratio", group: "× base", title: "How uneven prices are between markets" },
      { key: "markets", label: "Traded", format: "count", group: "Markets", title: "Markets that trade the good" },
      { key: "floor_share", label: "Floor", format: "percent", group: "Markets", title: "Share of markets at the price floor (0.2× base)" },
      { key: "cap_share", label: "Cap", format: "percent", group: "Markets", title: "Share of markets at the price cap (3× base)" },
      { key: "sd_ratio", label: "S÷D", format: "ratio", group: "Markets", title: "World supply ÷ demand" }
    ];
    const marketPriceColumns = [
      { key: "name", label: "Good", format: "text" },
      { key: "base", label: "Base", format: "price", group: "Absolute", title: "Default price" },
      { key: "price", label: "Price", format: "price", group: "Absolute", title: "Price in this market" },
      { key: "ratio", label: "Here", format: "ratio", heat: true, group: "× base", title: "Price in this market ÷ base" },
      { key: "world_median_ratio", label: "World", format: "ratio", heat: true, group: "× base", title: "Median over all markets ÷ base" },
      { key: "vs_world", label: "Here÷World", format: "ratio", heat: true, group: "× base", title: "This market against the world median" },
      { key: "rank", label: "Rank", format: "percent", group: "This market", title: "0 % = cheapest market for this good, 100 % = dearest" },
      { key: "supply", label: "Supply", format: "amount", group: "This market" },
      { key: "demand", label: "Demand", format: "amount", group: "This market" },
      { key: "sd_ratio", label: "S÷D", format: "ratio", group: "This market", title: "Supply ÷ demand in this market" }
    ];
    const priceSort = { key: "avg_ratio", direction: "desc" };
    let heatmapOrder = "level";
    let heatmapGeometry = null;

    const pricedMarketGoods = marketGoods
      .filter(row => row.price !== null && row.price !== undefined && Number(row.default_price) > 0)
      .map(row => ({
        market_id: row.market_id,
        market_center_slug: row.market_center_slug,
        good_id: row.good_id,
        price: Number(row.price),
        base: Number(row.default_price),
        ratio: Number(row.price) / Number(row.default_price),
        supply: Number(row.supply || 0),
        demand: Number(row.demand || 0)
      }));
    const pricesByGood = new Map();
    const pricesByMarketGood = new Map();
    const logRatiosByMarket = new Map();
    for (const row of pricedMarketGoods) {
      if (!pricesByGood.has(row.good_id)) pricesByGood.set(row.good_id, []);
      pricesByGood.get(row.good_id).push(row);
      pricesByMarketGood.set(`${row.market_id}:${row.good_id}`, row);
      if (!logRatiosByMarket.has(row.market_id)) logRatiosByMarket.set(row.market_id, []);
      logRatiosByMarket.get(row.market_id).push(Math.log(row.ratio));
    }
    for (const rows of pricesByGood.values()) rows.sort((left, right) => left.ratio - right.ratio);
    const marketPriceLevel = new Map(
      [...logRatiosByMarket.entries()].map(([marketId, logs]) => [
        marketId,
        quantile(logs.slice().sort((left, right) => left - right), 0.5)
      ])
    );

    function quantile(sorted, q) {
      if (!sorted.length) return null;
      const position = (sorted.length - 1) * q;
      const lower = Math.floor(position);
      const upper = Math.ceil(position);
      return sorted[lower] + (sorted[upper] - sorted[lower]) * (position - lower);
    }
    function isAtFloor(ratio) { return ratio <= PRICE_FLOOR * 1.001; }
    function isAtCap(ratio) { return ratio >= PRICE_CAP * 0.999; }
    function worldPriceStats(good) {
      const rows = pricesByGood.get(good.good_id) || [];
      const ratios = rows.map(row => row.ratio);
      const base = rows.length ? rows[0].base : (Number(good.default_price) || null);
      const supply = rows.reduce((sum, row) => sum + row.supply, 0);
      const demand = rows.reduce((sum, row) => sum + row.demand, 0);
      const volume = supply + demand;
      let avgRatio = null;
      if (rows.length) {
        avgRatio = volume > 0
          ? rows.reduce((sum, row) => sum + row.ratio * (row.supply + row.demand), 0) / volume
          : ratios.reduce((sum, value) => sum + value, 0) / ratios.length;
      }
      const p10 = quantile(ratios, 0.1);
      const p90 = quantile(ratios, 0.9);
      return {
        good_id: good.good_id,
        name: goodName(good.good_id),
        base,
        avg_abs: avgRatio === null || base === null ? null : avgRatio * base,
        min_abs: rows.length ? rows[0].price : null,
        max_abs: rows.length ? rows[rows.length - 1].price : null,
        avg_ratio: avgRatio,
        median_ratio: quantile(ratios, 0.5),
        p10_ratio: p10,
        p90_ratio: p90,
        min_ratio: rows.length ? ratios[0] : null,
        max_ratio: rows.length ? ratios[ratios.length - 1] : null,
        spread: p10 > 0 && p90 !== null ? p90 / p10 : null,
        markets: rows.length,
        floor_share: rows.length ? ratios.filter(isAtFloor).length / rows.length : null,
        cap_share: rows.length ? ratios.filter(isAtCap).length / rows.length : null,
        supply,
        demand,
        sd_ratio: demand > 0 ? supply / demand : null
      };
    }
    const worldPriceRows = goods.map(worldPriceStats);
    const worldPriceByGood = new Map(worldPriceRows.map(row => [row.good_id, row]));

    function marketPriceRows(marketId) {
      return goods.map(good => {
        const world = worldPriceByGood.get(good.good_id);
        const row = pricesByMarketGood.get(`${marketId}:${good.good_id}`);
        const result = {
          good_id: good.good_id,
          name: world.name,
          base: world.base,
          world_median_ratio: world.median_ratio,
          price: null,
          ratio: null,
          vs_world: null,
          rank: null,
          supply: null,
          demand: null,
          sd_ratio: null
        };
        if (!row) return result;
        const others = pricesByGood.get(good.good_id) || [];
        const cheaper = others.filter(other => other.ratio < row.ratio - 1e-9).length;
        return {
          ...result,
          price: row.price,
          ratio: row.ratio,
          vs_world: world.median_ratio ? row.ratio / world.median_ratio : null,
          rank: others.length > 1 ? cheaper / (others.length - 1) : null,
          supply: row.supply,
          demand: row.demand,
          sd_ratio: row.demand > 0 ? row.supply / row.demand : null
        };
      });
    }
    function priceColumns() {
      return selectedMarketId === null ? worldPriceColumns : marketPriceColumns;
    }
    function sortedPriceRows() {
      const columns = priceColumns();
      if (!columns.some(column => column.key === priceSort.key)) {
        priceSort.key = selectedMarketId === null ? "avg_ratio" : "ratio";
        priceSort.direction = "desc";
      }
      const rows = selectedMarketId === null ? worldPriceRows.slice() : marketPriceRows(selectedMarketId);
      return rows.sort((left, right) => {
        const leftValue = sortableValue(left, priceSort.key);
        const rightValue = sortableValue(right, priceSort.key);
        if (leftValue === null && rightValue === null) return left.name.localeCompare(right.name);
        if (leftValue === null) return 1;
        if (rightValue === null) return -1;
        const result = typeof leftValue === "number" && typeof rightValue === "number"
          ? leftValue - rightValue
          : String(leftValue).localeCompare(String(rightValue));
        if (result === 0) return left.name.localeCompare(right.name);
        return priceSort.direction === "asc" ? result : -result;
      });
    }
    function setPriceSort(key) {
      if (priceSort.key === key) {
        priceSort.direction = priceSort.direction === "asc" ? "desc" : "asc";
      } else {
        const column = priceColumns().find(item => item.key === key);
        priceSort.key = key;
        priceSort.direction = column && column.format === "text" ? "asc" : "desc";
      }
      render();
    }

    function heatPosition(ratio) {
      if (!(ratio > 0)) return 0;
      const value = Math.log(ratio);
      return value < 0
        ? Math.max(-1, value / -Math.log(PRICE_FLOOR))
        : Math.min(1, value / Math.log(PRICE_CAP));
    }
    function heatRgb(ratio) {
      const t = heatPosition(ratio);
      for (let index = 1; index < HEAT_STOPS.length; index += 1) {
        const [rightT, rightColor] = HEAT_STOPS[index];
        if (t <= rightT) {
          const [leftT, leftColor] = HEAT_STOPS[index - 1];
          const share = (t - leftT) / (rightT - leftT);
          return leftColor.map((channel, i) => Math.round(channel + (rightColor[i] - channel) * share));
        }
      }
      return HEAT_STOPS[HEAT_STOPS.length - 1][1];
    }
    function heatColor(ratio) {
      const [red, green, blue] = heatRgb(ratio);
      return `rgb(${red}, ${green}, ${blue})`;
    }
    function heatTint(ratio) {
      const [red, green, blue] = heatRgb(ratio).map(channel => Math.round(255 + (channel - 255) * 0.45));
      return `rgb(${red}, ${green}, ${blue})`;
    }
    function isMissing(value) {
      return value === null || value === undefined || !Number.isFinite(Number(value));
    }
    function formatPrice(value) {
      if (isMissing(value)) return "–";
      return Number(value).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    }
    function formatRatio(value) {
      if (isMissing(value)) return "–";
      return `${Number(value).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}×`;
    }
    function formatPercent(value) {
      if (isMissing(value)) return "–";
      return `${Math.round(Number(value) * 100)} %`;
    }
    function formatPriceCell(value, format) {
      if (format === "price") return formatPrice(value);
      if (format === "ratio") return formatRatio(value);
      if (format === "percent") return formatPercent(value);
      if (format === "count") return isMissing(value) ? "–" : formatOverviewNumber(value);
      if (format === "amount") return isMissing(value) ? "–" : formatNumber(value);
      return compactText(value);
    }

    function renderPriceTable() {
      const columns = priceColumns();
      const groupRow = document.getElementById("goodsGroupRow");
      groupRow.replaceChildren();
      groupRow.style.display = "";
      for (let index = 0; index < columns.length;) {
        const group = columns[index].group || "";
        let span = 1;
        while (index + span < columns.length && (columns[index + span].group || "") === group) span += 1;
        const th = document.createElement("th");
        th.colSpan = span;
        th.textContent = group;
        if (group) th.className = "group";
        groupRow.append(th);
        index += span;
      }
      const header = document.getElementById("goodsHeaderRow");
      header.replaceChildren();
      for (const column of columns) {
        const th = document.createElement("th");
        th.className = column.format === "text" ? "sortable" : "numeric sortable";
        if (column.title) th.title = column.title;
        const button = document.createElement("button");
        button.className = "sort-header";
        button.type = "button";
        button.addEventListener("click", () => setPriceSort(column.key));
        const label = document.createElement("span");
        label.textContent = column.label;
        const indicator = document.createElement("span");
        indicator.className = "sort-indicator";
        indicator.textContent = priceSort.key === column.key ? (priceSort.direction === "asc" ? "^" : "v") : "";
        button.append(label, indicator);
        th.append(button);
        header.append(th);
      }
      document.getElementById("goodsFooterRow").replaceChildren();
      const body = document.getElementById("goodsBody");
      body.replaceChildren();
      for (const row of sortedPriceRows()) {
        const tr = document.createElement("tr");
        if (row.good_id === selectedGood) tr.className = "selected";
        tr.addEventListener("click", () => selectPriceGood(row.good_id));
        for (const column of columns) {
          const td = document.createElement("td");
          const value = row[column.key];
          td.textContent = formatPriceCell(value, column.format);
          if (column.format === "text") {
            td.title = `${row.name} (${row.good_id})`;
          } else {
            td.className = "numeric";
            if (!isMissing(value)) td.title = exactNumberTitle(value);
          }
          if (column.heat && !isMissing(value)) {
            td.classList.add("heat");
            td.style.background = heatTint(value);
          }
          tr.append(td);
        }
        body.append(tr);
      }
    }

    const priceTooltip = document.getElementById("priceTooltip");
    function showPriceTooltip(event, text) {
      priceTooltip.textContent = text;
      priceTooltip.classList.remove("hidden");
      const pad = 14;
      const box = priceTooltip.getBoundingClientRect();
      let x = event.clientX + pad;
      let y = event.clientY + pad;
      if (x + box.width > window.innerWidth - 8) x = event.clientX - box.width - pad;
      if (y + box.height > window.innerHeight - 8) y = event.clientY - box.height - pad;
      priceTooltip.style.left = `${x}px`;
      priceTooltip.style.top = `${y}px`;
    }
    function hidePriceTooltip() {
      priceTooltip.classList.add("hidden");
    }
    function selectPriceGood(goodId) {
      selectedGood = goodId;
      document.getElementById("goodSearch").value = selectedGood;
      render();
    }
    function selectPriceMarket(marketId) {
      selectedMarketId = marketId;
      document.getElementById("marketSearch").value = marketLabel(selectedMarket());
      render();
    }
    function marketShortLabel(marketId) {
      const market = markets.find(item => item.market_id === marketId);
      return market ? (market.market_center_slug || `Market #${marketId}`) : `Market #${marketId}`;
    }
    function priceTile(label, value, sub) {
      const tile = document.createElement("div");
      tile.className = "price-tile";
      const labelNode = document.createElement("div");
      labelNode.className = "metric-label";
      labelNode.textContent = label;
      const valueNode = document.createElement("div");
      valueNode.className = "metric-value";
      valueNode.textContent = value;
      const subNode = document.createElement("div");
      subNode.className = "price-tile-sub";
      subNode.textContent = sub;
      tile.append(labelNode, valueNode, subNode);
      return tile;
    }
    function svgNode(tag, attributes) {
      const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
      for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
      return node;
    }
    function renderHistogram(container, rows, marker) {
      const width = 560;
      const height = 170;
      const left = 34;
      const right = 10;
      const top = 16;
      const bottom = 26;
      const plotWidth = width - left - right;
      const plotHeight = height - top - bottom;
      const low = Math.log(PRICE_FLOOR);
      const high = Math.log(PRICE_CAP);
      const binOf = ratio => Math.min(
        HISTOGRAM_BINS - 1,
        Math.max(0, Math.floor(((Math.log(ratio) - low) / (high - low)) * HISTOGRAM_BINS))
      );
      const counts = new Array(HISTOGRAM_BINS).fill(0);
      for (const row of rows) counts[binOf(row.ratio)] += 1;
      const maxCount = Math.max(1, ...counts);
      const xOf = ratio => left + ((Math.log(ratio) - low) / (high - low)) * plotWidth;
      const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, role: "img" });
      svg.append(svgNode("line", {
        x1: left, x2: left + plotWidth, y1: top + plotHeight, y2: top + plotHeight, stroke: "#cbd5e1"
      }));
      const binWidth = plotWidth / HISTOGRAM_BINS;
      for (let index = 0; index < HISTOGRAM_BINS; index += 1) {
        const from = Math.exp(low + (index / HISTOGRAM_BINS) * (high - low));
        const to = Math.exp(low + ((index + 1) / HISTOGRAM_BINS) * (high - low));
        const barHeight = (counts[index] / maxCount) * plotHeight;
        const x = left + index * binWidth;
        if (counts[index] > 0) {
          svg.append(svgNode("rect", {
            x: x + 1,
            y: top + plotHeight - barHeight,
            width: Math.max(1, binWidth - 2),
            height: barHeight,
            rx: 2,
            fill: heatColor(Math.sqrt(from * to))
          }));
        }
        const target = svgNode("rect", {
          x, y: top, width: binWidth, height: plotHeight, fill: "transparent"
        });
        const text = `${formatRatio(from)} – ${formatRatio(to)} base\n${counts[index]} markets`;
        target.addEventListener("mousemove", event => showPriceTooltip(event, text));
        target.addEventListener("mouseleave", hidePriceTooltip);
        svg.append(target);
      }
      const baseX = xOf(1);
      svg.append(svgNode("line", {
        x1: baseX, x2: baseX, y1: top - 4, y2: top + plotHeight,
        stroke: "#172033", "stroke-dasharray": "3 3", "stroke-opacity": 0.55, "pointer-events": "none"
      }));
      const baseLabel = svgNode("text", {
        x: baseX + 4, y: top + 4, "font-size": 11, fill: "#475569", "pointer-events": "none"
      });
      baseLabel.textContent = "base";
      svg.append(baseLabel);
      if (marker !== null && marker !== undefined) {
        const markerX = xOf(Math.min(PRICE_CAP, Math.max(PRICE_FLOOR, marker)));
        svg.append(svgNode("line", {
          x1: markerX, x2: markerX, y1: top - 8, y2: top + plotHeight,
          stroke: "#172033", "stroke-width": 2, "pointer-events": "none"
        }));
      }
      for (const tick of [0.2, 0.5, 1, 2, 3]) {
        const label = svgNode("text", {
          x: xOf(tick), y: height - 8, "font-size": 11, fill: "#5b677a", "text-anchor": "middle"
        });
        label.textContent = `${tick}×`;
        svg.append(label);
      }
      const yLabel = svgNode("text", { x: left - 6, y: top + 4, "font-size": 11, fill: "#5b677a", "text-anchor": "end" });
      yLabel.textContent = String(maxCount);
      svg.append(yLabel);
      const zeroLabel = svgNode("text", {
        x: left - 6, y: top + plotHeight, "font-size": 11, fill: "#5b677a", "text-anchor": "end"
      });
      zeroLabel.textContent = "0";
      svg.append(zeroLabel);
      container.append(svg);
    }
    function priceList(title, rows) {
      const wrapper = document.createElement("div");
      const heading = document.createElement("div");
      heading.className = "price-list-title";
      heading.textContent = title;
      const list = document.createElement("div");
      list.className = "price-list";
      for (const row of rows) {
        const button = document.createElement("button");
        button.type = "button";
        if (row.market_id === selectedMarketId) button.classList.add("active");
        const name = document.createElement("span");
        name.textContent = marketShortLabel(row.market_id);
        const price = document.createElement("span");
        price.textContent = formatPrice(row.price);
        const ratio = document.createElement("span");
        ratio.textContent = formatRatio(row.ratio);
        button.append(name, price, ratio);
        button.title = `Supply ${formatNumber(row.supply)} · Demand ${formatNumber(row.demand)}`;
        button.addEventListener("click", () => selectPriceMarket(row.market_id));
        list.append(button);
      }
      wrapper.append(heading, list);
      return wrapper;
    }
    function renderPriceDetail() {
      const container = document.getElementById("priceDetail");
      container.replaceChildren();
      const world = worldPriceByGood.get(selectedGood);
      if (!world) {
        container.textContent = "Select a good in the table.";
        return;
      }
      const title = document.createElement("div");
      title.className = "section-title";
      title.textContent = world.name;
      const key = document.createElement("span");
      key.className = "price-key";
      key.textContent = world.good_id;
      title.append(key);
      const tiles = document.createElement("div");
      tiles.className = "price-tiles";
      tiles.append(
        priceTile("Base", formatPrice(world.base), "default price"),
        priceTile("Average", formatPrice(world.avg_abs), `${formatRatio(world.avg_ratio)} base, volume-weighted`),
        priceTile(
          "Median",
          formatPrice(world.median_ratio === null ? null : world.median_ratio * world.base),
          `${formatRatio(world.median_ratio)} base`
        ),
        priceTile(
          "P10 – P90",
          `${formatRatio(world.p10_ratio)} – ${formatRatio(world.p90_ratio)}`,
          `spread ${formatRatio(world.spread)}`
        ),
        priceTile(
          "Min / Max",
          `${formatPrice(world.min_abs)} / ${formatPrice(world.max_abs)}`,
          `${formatRatio(world.min_ratio)} / ${formatRatio(world.max_ratio)} base`
        ),
        priceTile(
          "Floor / Cap",
          `${formatPercent(world.floor_share)} / ${formatPercent(world.cap_share)}`,
          `of ${formatOverviewNumber(world.markets)} markets`
        )
      );
      let marker = null;
      if (selectedMarketId !== null) {
        const here = pricesByMarketGood.get(`${selectedMarketId}:${selectedGood}`);
        if (here) {
          marker = here.ratio;
          const others = pricesByGood.get(selectedGood) || [];
          const cheaper = others.filter(other => other.ratio < here.ratio - 1e-9).length;
          const rank = others.length > 1 ? cheaper / (others.length - 1) : null;
          tiles.append(priceTile(
            marketShortLabel(selectedMarketId),
            formatPrice(here.price),
            `${formatRatio(here.ratio)} base · rank ${formatPercent(rank)}`
          ));
        } else {
          tiles.append(priceTile(marketShortLabel(selectedMarketId), "–", "not traded here"));
        }
      }
      const split = document.createElement("div");
      split.className = "price-split";
      const histogram = document.createElement("div");
      histogram.className = "histogram";
      const histogramTitle = document.createElement("div");
      histogramTitle.className = "price-list-title";
      histogramTitle.textContent = selectedMarketId === null
        ? "Markets by price ÷ base"
        : `Markets by price ÷ base · line = ${marketShortLabel(selectedMarketId)}`;
      histogram.append(histogramTitle);
      const rows = pricesByGood.get(selectedGood) || [];
      renderHistogram(histogram, rows, marker);
      const lists = document.createElement("div");
      lists.className = "price-lists";
      lists.append(
        priceList("Cheapest markets", rows.slice(0, 5)),
        priceList("Dearest markets", rows.slice(-5).reverse())
      );
      split.append(histogram, lists);
      container.append(title, tiles, split);
    }

    function heatmapMarkets() {
      const list = markets.slice();
      if (heatmapOrder === "name") {
        list.sort((left, right) => String(left.market_center_slug || "").localeCompare(String(right.market_center_slug || "")));
      } else if (heatmapOrder === "population") {
        list.sort((left, right) => Number(right.population || 0) - Number(left.population || 0));
      } else {
        list.sort((left, right) =>
          (marketPriceLevel.get(left.market_id) ?? 0) - (marketPriceLevel.get(right.market_id) ?? 0)
        );
      }
      return list;
    }
    function renderHeatmapLegend() {
      const legend = document.getElementById("heatmapLegend");
      if (legend.childElementCount) return;
      const scale = document.createElement("div");
      scale.className = "legend-scale";
      const bar = document.createElement("div");
      bar.className = "legend-bar";
      const samples = [];
      for (let index = 0; index <= 20; index += 1) {
        const t = -1 + index / 10;
        const ratio = t < 0 ? Math.exp(-t * Math.log(PRICE_FLOOR)) : Math.exp(t * Math.log(PRICE_CAP));
        samples.push(`${heatColor(ratio)} ${index * 5}%`);
      }
      bar.style.background = `linear-gradient(to right, ${samples.join(", ")})`;
      const ticks = document.createElement("div");
      ticks.className = "legend-ticks";
      for (const tick of [0.2, 0.5, 1, 2, 3]) {
        const span = document.createElement("span");
        span.style.left = `${((heatPosition(tick) + 1) / 2) * 100}%`;
        span.textContent = tick === 0.2 ? "0.2× floor" : tick === 3 ? "3× cap" : `${tick}×`;
        ticks.append(span);
      }
      scale.append(bar, ticks);
      const missing = document.createElement("div");
      const swatch = document.createElement("span");
      swatch.className = "legend-swatch";
      missing.append(swatch, document.createTextNode("not traded"));
      legend.append(scale, missing);
    }
    function renderHeatmap() {
      renderHeatmapLegend();
      const canvas = document.getElementById("priceHeatmap");
      const scroll = canvas.parentElement;
      const rows = sortedPriceRows();
      const cols = heatmapMarkets();
      const labelWidth = 150;
      const rowHeight = 12;
      const available = Math.max(200, scroll.clientWidth - labelWidth - 4);
      const cellWidth = Math.max(3, Math.floor(available / Math.max(1, cols.length)));
      const width = labelWidth + cellWidth * cols.length;
      const height = rowHeight * rows.length;
      const ratio = window.devicePixelRatio || 1;
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
      canvas.style.width = `${width}px`;
      canvas.style.height = `${height}px`;
      const context = canvas.getContext("2d");
      context.setTransform(ratio, 0, 0, ratio, 0, 0);
      context.clearRect(0, 0, width, height);
      context.font = "11px Inter, Segoe UI, system-ui, sans-serif";
      context.textBaseline = "middle";
      const gap = cellWidth >= 4 ? 1 : 0;
      rows.forEach((row, rowIndex) => {
        const y = rowIndex * rowHeight;
        context.fillStyle = row.good_id === selectedGood ? "#172033" : "#475569";
        let label = row.name;
        while (label.length > 1 && context.measureText(label).width > labelWidth - 10) label = label.slice(0, -1);
        if (label !== row.name) label = `${label.slice(0, -1)}…`;
        context.fillText(label, 0, y + rowHeight / 2);
        cols.forEach((market, colIndex) => {
          const cell = pricesByMarketGood.get(`${market.market_id}:${row.good_id}`);
          context.fillStyle = cell ? heatColor(cell.ratio) : "#ffffff";
          context.fillRect(labelWidth + colIndex * cellWidth, y, cellWidth - gap, rowHeight - 1);
        });
      });
      context.strokeStyle = "#172033";
      context.lineWidth = 1.5;
      const selectedRow = rows.findIndex(row => row.good_id === selectedGood);
      if (selectedRow >= 0) {
        context.strokeRect(labelWidth - 1, selectedRow * rowHeight - 0.5, cellWidth * cols.length + 1, rowHeight);
      }
      const selectedCol = cols.findIndex(market => market.market_id === selectedMarketId);
      if (selectedCol >= 0) {
        context.strokeRect(labelWidth + selectedCol * cellWidth - 0.5, 0, cellWidth, height);
      }
      heatmapGeometry = { labelWidth, cellWidth, rowHeight, rows, cols };
    }
    function heatmapHit(event) {
      if (!heatmapGeometry) return null;
      const box = event.currentTarget.getBoundingClientRect();
      const x = event.clientX - box.left;
      const y = event.clientY - box.top;
      const rowIndex = Math.floor(y / heatmapGeometry.rowHeight);
      const row = heatmapGeometry.rows[rowIndex];
      if (!row) return null;
      if (x < heatmapGeometry.labelWidth) return { row, market: null };
      const market = heatmapGeometry.cols[Math.floor((x - heatmapGeometry.labelWidth) / heatmapGeometry.cellWidth)];
      return market ? { row, market } : null;
    }
    const heatmapCanvas = document.getElementById("priceHeatmap");
    heatmapCanvas.addEventListener("mousemove", event => {
      const hit = heatmapHit(event);
      if (!hit) {
        hidePriceTooltip();
        return;
      }
      if (!hit.market) {
        showPriceTooltip(event, `${hit.row.name}\nclick to select`);
        return;
      }
      const cell = pricesByMarketGood.get(`${hit.market.market_id}:${hit.row.good_id}`);
      const place = marketShortLabel(hit.market.market_id);
      showPriceTooltip(
        event,
        cell
          ? `${hit.row.name} · ${place}\nPrice ${formatPrice(cell.price)} (${formatRatio(cell.ratio)} of base ${formatPrice(cell.base)})\nSupply ${formatNumber(cell.supply)} · Demand ${formatNumber(cell.demand)}`
          : `${hit.row.name} · ${place}\nnot traded`
      );
    });
    heatmapCanvas.addEventListener("mouseleave", hidePriceTooltip);
    heatmapCanvas.addEventListener("click", event => {
      const hit = heatmapHit(event);
      if (!hit) return;
      selectedGood = hit.row.good_id;
      document.getElementById("goodSearch").value = selectedGood;
      if (hit.market) selectedMarketId = hit.market.market_id;
      document.getElementById("marketSearch").value = marketLabel(selectedMarket());
      render();
    });
    document.getElementById("heatmapOrder").addEventListener("change", event => {
      heatmapOrder = event.target.value;
      renderHeatmap();
    });
    window.addEventListener("resize", () => {
      if (currentView === "prices") renderHeatmap();
    });
    function renderPricePanel() {
      hidePriceTooltip();
      renderPriceDetail();
      renderHeatmap();
    }
"""


def _standalone_html(payload: dict[str, Any]) -> str:
    metadata = payload.get("metadata") or {}
    title = "EU5 Savegame Market Explorer"
    save_name = metadata.get("playthrough_name") or metadata.get("save_label") or "Savegame"
    save_date = metadata.get("date") or "unknown date"
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(title)}</title>
  <script src="https://unpkg.com/cytoscape@3.30.4/dist/cytoscape.min.js"></script>
  <script src="https://unpkg.com/dagre@0.8.5/dist/dagre.min.js"></script>
  <script src="https://unpkg.com/cytoscape-dagre@2.5.0/cytoscape-dagre.js"></script>
  <style>
    * {{ box-sizing: border-box; }}
    html, body {{ height: 100%; margin: 0; }}
    body {{
      background: #f6f8fb;
      color: #172033;
      font-family: Inter, Segoe UI, system-ui, sans-serif;
      overflow: hidden;
    }}
    .shell {{
      display: grid;
      grid-template-rows: auto 1fr;
      height: 100vh;
      width: 100vw;
    }}
    header {{
      align-items: center;
      background: #ffffff;
      border-bottom: 1px solid #d7e0ec;
      display: flex;
      gap: 16px;
      min-height: 62px;
      padding: 10px 16px;
    }}
    h1 {{
      font-size: 16px;
      line-height: 1.2;
      margin: 0;
    }}
    .meta {{
      color: #5b677a;
      font-size: 12px;
    }}
    .spacer {{ flex: 1; }}
    .tabs, .controls {{
      align-items: center;
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }}
    button, select, input {{
      background: #ffffff;
      border: 1px solid #c5d0de;
      border-radius: 6px;
      color: #172033;
      font: inherit;
      font-size: 13px;
      min-height: 32px;
      padding: 6px 9px;
    }}
    button {{
      cursor: pointer;
      white-space: nowrap;
    }}
    button:hover {{ background: #eef3f8; }}
    button.active {{
      background: #1f6feb;
      border-color: #1f6feb;
      color: #ffffff;
    }}
    input {{ min-width: 220px; }}
    main {{
      display: grid;
      grid-template-columns: clamp(760px, 52vw, 1040px) minmax(0, 1fr);
      min-height: 0;
    }}
    aside {{
      background: #ffffff;
      border-right: 1px solid #d7e0ec;
      display: grid;
      grid-template-rows: auto 1fr;
      min-width: 0;
      overflow: hidden;
    }}
    .panel-head {{
      border-bottom: 1px solid #e4ebf3;
      display: grid;
      gap: 8px;
      padding: 12px;
    }}
    .metrics {{
      display: grid;
      gap: 8px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .metric {{
      background: #f8fafc;
      border: 1px solid #dce5ef;
      border-radius: 6px;
      padding: 8px;
    }}
    .metric-label {{
      color: #5b677a;
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
    }}
    .metric-value {{
      font-size: 16px;
      font-weight: 700;
      margin-top: 3px;
    }}
    .labour-pool {{
      background: #f8fafc;
      border: 1px solid #dce5ef;
      border-radius: 6px;
      display: grid;
      gap: 8px;
      padding: 8px;
    }}
    .designation-labour-summary {{
      align-items: stretch;
      display: flex;
      gap: 8px;
      overflow-x: auto;
      padding-bottom: 2px;
    }}
    .designation-labour-item {{
      background: #f8fafc;
      border: 1px solid #dce5ef;
      border-radius: 6px;
      flex: 0 0 auto;
      min-width: 150px;
      padding: 8px;
    }}
    .designation-labour-name {{
      color: #172033;
      font-size: 12px;
      font-weight: 700;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }}
    .designation-labour-detail {{
      color: #5b677a;
      font-size: 11px;
      margin-top: 3px;
      white-space: nowrap;
    }}
    .pool-totals {{
      display: grid;
      gap: 8px;
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }}
    .pool-breakdown {{
      color: #5b677a;
      font-size: 12px;
      line-height: 1.35;
    }}
    .table-wrap {{
      min-height: 0;
      overflow: auto;
    }}
    table {{
      border-collapse: collapse;
      font-size: 12px;
      min-width: 920px;
      width: 100%;
    }}
    th, td {{
      border-bottom: 1px solid #edf2f7;
      padding: 7px 9px;
      text-align: right;
      white-space: nowrap;
    }}
    th:first-child, td:first-child {{ text-align: left; }}
    th.numeric, td.numeric {{
      font-feature-settings: "tnum";
      font-variant-numeric: tabular-nums;
    }}
    th {{
      background: #f8fafc;
      color: #536173;
      font-size: 11px;
      position: sticky;
      text-transform: uppercase;
      top: 0;
      z-index: 1;
    }}
    th:first-child {{
      left: 0;
      z-index: 3;
    }}
    td:first-child {{
      background: #ffffff;
      left: 0;
      position: sticky;
      z-index: 2;
    }}
    tr:hover td:first-child, tr.selected td:first-child {{
      background: #edf5ff;
    }}
    th.sortable {{
      cursor: pointer;
      user-select: none;
    }}
    .sort-header {{
      align-items: center;
      background: transparent;
      border: 0;
      color: inherit;
      cursor: pointer;
      display: inline-flex;
      font: inherit;
      font-size: inherit;
      font-weight: inherit;
      gap: 4px;
      justify-content: flex-end;
      min-height: 0;
      padding: 0;
      text-transform: inherit;
      width: 100%;
    }}
    th:first-child .sort-header {{
      justify-content: flex-start;
    }}
    tfoot th, tfoot td {{
      background: #f8fafc;
      border-top: 1px solid #cbd5e1;
      bottom: 0;
      font-weight: 700;
      position: sticky;
      z-index: 1;
    }}
    tfoot th:first-child {{
      left: 0;
      z-index: 3;
    }}
    .sort-indicator {{
      color: #1f6feb;
      display: inline-block;
      min-width: 0.8em;
    }}
    tr {{
      cursor: pointer;
    }}
    tr:hover, tr.selected {{
      background: #edf5ff;
    }}
    #cy {{
      height: 100%;
      min-width: 0;
      width: 100%;
    }}
{_PRICES_CSS}
    .hidden {{ display: none; }}
    @media (max-width: 1100px) {{
      body {{ overflow: auto; }}
      .shell {{ min-height: 100vh; height: auto; }}
      main {{ grid-template-columns: 1fr; }}
      aside {{ min-height: 360px; border-right: 0; border-bottom: 1px solid #d7e0ec; }}
      #cy {{ height: 70vh; }}
      header {{ align-items: flex-start; flex-direction: column; }}
      input {{ min-width: 0; width: 100%; }}
    }}
  </style>
</head>
<body>
  <div class="shell">
    <header>
      <div>
        <h1>{html.escape(str(save_name))}</h1>
        <div class="meta">{html.escape(str(save_date))} &middot; Savegame market explorer</div>
      </div>
      <div class="spacer"></div>
      <div class="tabs">
        <button id="overviewTab" type="button" class="active">Overview</button>
        <button id="pricesTab" type="button">Prices</button>
        <button id="flowTab" type="button">Good Flow</button>
      </div>
      <div class="controls">
        <input id="goodSearch" list="goodOptions" placeholder="Search goods">
        <datalist id="goodOptions"></datalist>
        <input id="marketSearch" list="marketOptions" placeholder="All markets">
        <datalist id="marketOptions"></datalist>
        <button type="button" onclick="cy.fit(undefined, 70)">Fit</button>
      </div>
    </header>
    <main>
      <aside>
        <div class="panel-head">
          <div class="metrics" id="goodsMetrics">
            <div class="metric">
              <div class="metric-label">Supply</div>
              <div class="metric-value" id="supplyMetric">0</div>
            </div>
            <div class="metric">
              <div class="metric-label">Demand</div>
              <div class="metric-value" id="demandMetric">0</div>
            </div>
            <div class="metric">
              <div class="metric-label">Net</div>
              <div class="metric-value" id="netMetric">0</div>
            </div>
          </div>
          <div class="meta" id="scopeLabel"></div>
          <div class="labour-pool" id="labourPool"></div>
          <div class="designation-labour-summary" id="designationLabourSummary"></div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr id="goodsGroupRow"></tr>
              <tr id="goodsHeaderRow"></tr>
            </thead>
            <tbody id="goodsBody"></tbody>
            <tfoot>
              <tr id="goodsFooterRow"></tr>
            </tfoot>
          </table>
        </div>
      </aside>
      <div id="cy"></div>
      <section id="pricePanel" class="price-panel" style="display: none">
        <div id="priceDetail" class="price-card"></div>
        <div class="price-card">
          <div class="heatmap-head">
            <div>
              <div class="section-title">Price ÷ base in every market</div>
              <div class="meta">Rows follow the table order. Click a cell to open that good and market.</div>
            </div>
            <label class="meta">Markets
              <select id="heatmapOrder">
                <option value="level">cheapest to dearest</option>
                <option value="population">by population</option>
                <option value="name">by name</option>
              </select>
            </label>
          </div>
          <div id="heatmapLegend" class="heatmap-legend"></div>
          <div class="heatmap-scroll"><canvas id="priceHeatmap"></canvas></div>
        </div>
      </section>
    </main>
    <div id="priceTooltip" class="price-tooltip hidden"></div>
  </div>
  <script>
    const payload = {json.dumps(payload, ensure_ascii=False)};
    const goods = payload.goods || [];
    const markets = payload.markets || [];
    const goodNames = payload.goodNames || {{}};
    const buildingNames = payload.buildingNames || {{}};
    const methodNames = payload.methodNames || {{}};
    for (const good of goods) good.name = goodNames[good.good_id] || good.good_id;
    const marketGoods = payload.marketGoods || [];
    const bucketFlows = payload.bucketFlows || [];
    const flows = payload.flows || [];
    const rgoFlows = payload.rgoFlows || [];
    const populationPools = payload.populationPools || [];
    const popColumns = [
      {{ key: "employed_nobles", label: "nobles" }},
      {{ key: "employed_clergy", label: "clergy" }},
      {{ key: "employed_burghers", label: "burghers" }},
      {{ key: "employed_laborers", label: "laborers" }},
      {{ key: "employed_soldiers", label: "soldiers" }},
      {{ key: "employed_peasants", label: "peasants" }},
      {{ key: "employed_slaves", label: "slaves" }},
      {{ key: "employed_tribesmen", label: "tribesmen" }}
    ];
    const overviewColumns = [
      {{ key: "name", label: "Good", numeric: false }},
      {{ key: "good_id", label: "Key", numeric: false }},
      {{ key: "designation", label: "Designation", numeric: false }},
      {{ key: "type", label: "Type", numeric: false }},
      {{ key: "supply", label: "Supply", numeric: true }},
      {{ key: "demand", label: "Demand", numeric: true }},
      {{ key: "net", label: "Net", numeric: true }},
      {{ key: "employed_total", label: "Emp", numeric: true }},
      ...popColumns.map(column => ({{
        key: column.key,
        label: column.label[0].toUpperCase() + column.label.slice(1),
        numeric: true
      }}))
    ];
    let overviewSort = {{ key: "net", direction: "desc", absolute: true }};
    let currentView = "overview";
    let selectedGood = goods[0]?.good_id || "";
    let selectedMarketId = null;

    const cy = cytoscape({{
      container: document.getElementById("cy"),
      elements: [],
      minZoom: 0.25,
      maxZoom: 2.5,
      wheelSensitivity: 0.08,
      style: [
        {{
          selector: "node",
          style: {{
            "background-color": "data(color)",
            "border-color": "#172033",
            "border-opacity": 0.18,
            "border-width": 1,
            "color": "#172033",
            "font-size": 11,
            "height": "label",
            "label": "data(label)",
            "padding": "10px",
            "shape": "round-rectangle",
            "text-halign": "center",
            "text-valign": "center",
            "text-wrap": "wrap",
            "width": "label"
          }}
        }},
        {{
          selector: ".good",
          style: {{
            "background-color": "#ffffff",
            "border-color": "#1f6feb",
            "border-width": 3,
            "font-size": 13,
            "font-weight": 700,
            "padding": "14px"
          }}
        }},
        {{
          selector: ".producer",
          style: {{ "background-color": "#dcfce7", "border-color": "#15803d" }}
        }},
        {{
          selector: ".consumer",
          style: {{ "background-color": "#fee2e2", "border-color": "#b91c1c" }}
        }},
        {{
          selector: ".unallocated",
          style: {{
            "background-color": "#f1f5f9",
            "border-style": "dashed",
            "color": "#475569"
          }}
        }},
        {{
          selector: "edge",
          style: {{
            "curve-style": "bezier",
            "font-size": 10,
            "label": "data(label)",
            "line-color": "data(color)",
            "target-arrow-color": "data(color)",
            "target-arrow-shape": "triangle",
            "text-background-color": "#ffffff",
            "text-background-opacity": 0.85,
            "text-background-padding": "2px",
            "width": "data(width)"
          }}
        }}
      ]
    }});
    window.cy = cy;

    function formatNumber(value) {{
      const number = Number(value || 0);
      return number.toLocaleString(undefined, {{ maximumFractionDigits: 2 }});
    }}
    function formatOverviewNumber(value) {{
      const number = Number(value || 0);
      return number.toLocaleString(undefined, {{ maximumFractionDigits: 0 }});
    }}
    function exactNumberTitle(value) {{
      return `Exact: ${{formatNumber(value)}}`;
    }}
    function setOverviewNumber(element, value) {{
      element.textContent = formatOverviewNumber(value);
      element.title = exactNumberTitle(value);
    }}
    function setNumericCell(element, value) {{
      element.textContent = formatOverviewNumber(value);
      element.title = exactNumberTitle(value);
    }}
    function compactText(value) {{
      if (value === null || value === undefined || value === "") return "n/a";
      return String(value);
    }}
    function goodName(goodId) {{
      return goodNames[goodId] || goodId || "";
    }}
    function buildingName(buildingType) {{
      return buildingNames[buildingType] || buildingType || "";
    }}
    function methodName(method) {{
      return methodNames[method] || method || "";
    }}
    function emptyPopulationFields() {{
      const fields = {{ employed_total: 0 }};
      for (const column of popColumns) fields[column.key] = 0;
      return fields;
    }}
    function emptyPopulationPool() {{
      const pool = {{ employed_total: 0, unemployed_total: 0 }};
      for (const column of popColumns) {{
        pool[column.key] = 0;
        pool[column.key.replace("employed_", "unemployed_")] = 0;
      }}
      return pool;
    }}
    function selectedPopulationPool() {{
      const pool = selectedMarketId === null
        ? populationPools.find(row => row.market_id === null)
        : populationPools.find(row => row.market_id === selectedMarketId);
      return pool || emptyPopulationPool();
    }}
    function populationFields(row) {{
      const fields = {{ employed_total: Number(row.employed_total || 0) }};
      for (const column of popColumns) fields[column.key] = Number(row[column.key] || 0);
      return fields;
    }}
    function addPopulationFields(target, row) {{
      target.employed_total += Number(row.employed_total || 0);
      for (const column of popColumns) {{
        target[column.key] += Number(row[column.key] || 0);
      }}
    }}
    function populationDetailLines(row) {{
      return popColumns
        .filter(column => Math.abs(Number(row[column.key] || 0)) > 0.000001)
        .map(column => `${{column.label}}: ${{formatNumber(row[column.key])}}`);
    }}
    function unemployedDetailLines(pool) {{
      return popColumns
        .map(column => ({{
          label: column.label,
          value: Number(pool[column.key.replace("employed_", "unemployed_")] || 0)
        }}))
        .filter(row => Math.abs(row.value) > 0.000001)
        .map(row => `${{row.label}}: ${{formatOverviewNumber(row.value)}}`);
    }}
    function sortableValue(row, key, absolute = false) {{
      const value = row[key];
      if (value === null || value === undefined || value === "") return null;
      if (typeof value === "number") return absolute ? Math.abs(value) : value;
      const numeric = Number(value);
      if (Number.isFinite(numeric)) return absolute ? Math.abs(numeric) : numeric;
      return String(value).toLocaleLowerCase();
    }}
    function compareOverviewRows(left, right) {{
      const leftValue = sortableValue(left, overviewSort.key, overviewSort.absolute);
      const rightValue = sortableValue(right, overviewSort.key, overviewSort.absolute);
      if (leftValue === null && rightValue === null) {{
        return left.good_id.localeCompare(right.good_id);
      }}
      if (leftValue === null) return 1;
      if (rightValue === null) return -1;
      let result = 0;
      if (typeof leftValue === "number" && typeof rightValue === "number") {{
        result = leftValue - rightValue;
      }} else {{
        result = String(leftValue).localeCompare(String(rightValue));
      }}
      if (result === 0) return left.good_id.localeCompare(right.good_id);
      return overviewSort.direction === "asc" ? result : -result;
    }}
    function sortedOverviewRows() {{
      return rowsForScope().slice().sort(compareOverviewRows);
    }}
    function setOverviewSort(key) {{
      if (overviewSort.key === key) {{
        overviewSort = {{
          key,
          direction: overviewSort.direction === "asc" ? "desc" : "asc",
          absolute: false
        }};
      }} else {{
        const column = overviewColumns.find(item => item.key === key);
        overviewSort = {{
          key,
          direction: column && column.numeric ? "desc" : "asc",
          absolute: false
        }};
      }}
      render();
    }}
    function renderTableHeader() {{
      const header = document.getElementById("goodsHeaderRow");
      header.replaceChildren();
      for (const column of overviewColumns) {{
        const th = document.createElement("th");
        th.className = column.numeric ? "numeric sortable" : "sortable";
        const button = document.createElement("button");
        button.className = "sort-header";
        button.type = "button";
        button.addEventListener("click", () => setOverviewSort(column.key));
        const label = document.createElement("span");
        label.textContent = column.label;
        const indicator = document.createElement("span");
        indicator.className = "sort-indicator";
        indicator.textContent = overviewSort.key === column.key
          ? (overviewSort.direction === "asc" ? "^" : "v")
          : "";
        button.append(label, indicator);
        th.append(button);
        header.append(th);
      }}
    }}
    function overviewTotals(rows) {{
      const totals = {{}};
      for (const column of overviewColumns) {{
        if (column.numeric) totals[column.key] = 0;
      }}
      for (const row of rows) {{
        for (const column of overviewColumns) {{
          if (column.numeric) totals[column.key] += Number(row[column.key] || 0);
        }}
      }}
      return totals;
    }}
    function renderTableFooter(rows) {{
      const footer = document.getElementById("goodsFooterRow");
      footer.replaceChildren();
      const totals = overviewTotals(rows);
      let textColumnIndex = 0;
      for (const column of overviewColumns) {{
        if (!column.numeric) {{
          const th = document.createElement("th");
          th.textContent = textColumnIndex === 0 ? "Total" : "";
          th.title = textColumnIndex === 0 ? "Visible overview total" : "";
          footer.append(th);
          textColumnIndex += 1;
          continue;
        }}
        const td = document.createElement("td");
        td.className = "numeric";
        setNumericCell(td, totals[column.key]);
        footer.append(td);
      }}
    }}
    function marketLabel(market) {{
      if (!market) return "Global";
      return `${{market.market_center_slug || "Market"}} (#${{market.market_id}})`;
    }}
    function selectedMarket() {{
      return markets.find(market => market.market_id === selectedMarketId) || null;
    }}
    function rowsForScope() {{
      if (selectedMarketId === null) return goods;
      const rows = marketGoods.filter(row => row.market_id === selectedMarketId);
      return rows.map(row => ({{
        good_id: row.good_id,
        name: goodName(row.good_id),
        designation: row.designation,
        type: row.type,
        supply: row.supply || 0,
        demand: row.demand || 0,
        net: row.net || 0,
        stockpile: row.stockpile || 0,
        avg_price: row.price,
        default_price: row.default_price,
        ...populationFields(row)
      }}));
    }}
    function selectedGoodRow() {{
      return rowsForScope().find(row => row.good_id === selectedGood) || null;
    }}
    function fillOptions() {{
      const goodOptions = document.getElementById("goodOptions");
      goodOptions.replaceChildren();
      for (const good of goods) {{
        const option = document.createElement("option");
        option.value = good.good_id;
        if (good.name !== good.good_id) option.label = good.name;
        goodOptions.append(option);
      }}
      const marketOptions = document.getElementById("marketOptions");
      marketOptions.replaceChildren();
      const all = document.createElement("option");
      all.value = "Global";
      marketOptions.append(all);
      for (const market of markets) {{
        const option = document.createElement("option");
        option.value = marketLabel(market);
        marketOptions.append(option);
      }}
    }}
    function matchingGoodId(value) {{
      const trimmed = value.trim();
      if (!trimmed) return selectedGood;
      if (goods.some(good => good.good_id === trimmed)) return trimmed;
      const lowered = trimmed.toLowerCase();
      const match = goods.find(good => good.good_id.toLowerCase() === lowered)
        || goods.find(good => good.name.toLowerCase() === lowered);
      return match ? match.good_id : selectedGood;
    }}
    function matchingMarketLabel(value) {{
      const trimmed = value.trim();
      if (!trimmed || trimmed.toLowerCase() === "global") return "Global";
      const match = markets.find(market =>
        marketLabel(market) === trimmed
        || String(market.market_id) === trimmed
        || (market.market_center_slug || "").toLowerCase() === trimmed.toLowerCase()
      );
      return match ? marketLabel(match) : marketLabel(selectedMarket());
    }}
    function marketIdFromLabel(value) {{
      const trimmed = value.trim();
      if (!trimmed || trimmed.toLowerCase() === "global") return null;
      const match = markets.find(market => marketLabel(market) === matchingMarketLabel(trimmed));
      return match ? match.market_id : selectedMarketId;
    }}
    function enhanceSearchInput(input, normalize, commit) {{
      let committedValue = input.value;
      let suppressNextSelect = false;
      const pickerClick = event => input.list && event.offsetX >= input.clientWidth - 36;
      const selectText = () => window.requestAnimationFrame(() => input.select());
      const commitCurrent = blurAfter => {{
        const nextValue = normalize(input.value);
        input.value = nextValue;
        committedValue = nextValue;
        commit(nextValue);
        if (blurAfter) input.blur();
      }};
      input.addEventListener("pointerdown", event => {{
        suppressNextSelect = pickerClick(event);
      }});
      input.addEventListener("focus", () => {{
        committedValue = input.value;
        if (!suppressNextSelect) selectText();
      }});
      input.addEventListener("click", () => {{
        if (!suppressNextSelect) selectText();
        suppressNextSelect = false;
      }});
      input.addEventListener("keydown", event => {{
        if (event.key === "Enter") {{
          event.preventDefault();
          commitCurrent(true);
        }} else if (event.key === "Escape") {{
          event.preventDefault();
          input.value = committedValue;
          input.blur();
        }}
      }});
      input.addEventListener("change", () => commitCurrent(false));
      input.addEventListener("blur", () => {{
        const nextValue = normalize(input.value);
        input.value = nextValue;
        committedValue = nextValue;
      }});
    }}
    function renderTable() {{
      if (currentView === "prices") {{
        renderPriceTable();
        return;
      }}
      const groupRow = document.getElementById("goodsGroupRow");
      groupRow.replaceChildren();
      groupRow.style.display = "none";
      renderTableHeader();
      const body = document.getElementById("goodsBody");
      body.replaceChildren();
      const rows = sortedOverviewRows();
      renderTableFooter(rows);
      renderDesignationLabourSummary(rowsForScope());
      for (const row of rows) {{
        const tr = document.createElement("tr");
        if (row.good_id === selectedGood) tr.className = "selected";
        tr.addEventListener("click", () => {{
          selectedGood = row.good_id;
          document.getElementById("goodSearch").value = selectedGood;
          render();
        }});
        for (const column of overviewColumns) {{
          const td = document.createElement("td");
          if (column.numeric) td.className = "numeric";
          if (column.numeric) {{
            setNumericCell(td, row[column.key]);
          }} else {{
            td.textContent = compactText(row[column.key]);
            td.title = td.textContent;
          }}
          tr.append(td);
        }}
        body.append(tr);
      }}
    }}
    function updateMetrics() {{
      document.getElementById("designationLabourSummary").classList.toggle(
        "hidden",
        currentView !== "overview"
      );
      document.getElementById("goodsMetrics").classList.toggle("hidden", currentView === "prices");
      document.getElementById("labourPool").classList.toggle("hidden", currentView === "prices");
      if (currentView === "prices") {{
        document.getElementById("scopeLabel").textContent =
          `Prices · ${{marketLabel(selectedMarket())}} · absolute and as a multiple of base`;
        return;
      }}
      const row = selectedGoodRow() || {{ supply: 0, demand: 0, net: 0 }};
      setOverviewNumber(document.getElementById("supplyMetric"), row.supply);
      setOverviewNumber(document.getElementById("demandMetric"), row.demand);
      setOverviewNumber(document.getElementById("netMetric"), row.net);
      renderLabourPool();
      document.getElementById("scopeLabel").textContent =
        `${{selectedGood ? goodName(selectedGood) : "No good"}} · ${{marketLabel(selectedMarket())}}`;
    }}
    function renderLabourPool() {{
      const pool = selectedPopulationPool();
      const container = document.getElementById("labourPool");
      container.replaceChildren();
      const totals = document.createElement("div");
      totals.className = "pool-totals";
      const employed = Number(pool.employed_total || 0);
      const unemployed = Number(pool.unemployed_total || 0);
      for (const item of [
        ["Employed", employed],
        ["Unemployed", unemployed],
        ["Labour pool", employed + unemployed]
      ]) {{
        const metric = document.createElement("div");
        const label = document.createElement("div");
        label.className = "metric-label";
        label.textContent = item[0];
        const value = document.createElement("div");
        value.className = "metric-value";
        setOverviewNumber(value, item[1]);
        metric.append(label, value);
        totals.append(metric);
      }}
      const breakdown = document.createElement("div");
      breakdown.className = "pool-breakdown";
      const lines = unemployedDetailLines(pool);
      breakdown.textContent = lines.length
        ? `Unemployed by pop: ${{lines.join(" | ")}}`
        : "Unemployed by pop: none";
      container.append(totals, breakdown);
    }}
    function designationLabourRows(rows) {{
      const groups = new Map();
      for (const row of rows) {{
        const designation = compactText(row.designation);
        const current = groups.get(designation) || {{
          designation,
          goods: 0,
          employed_total: 0,
          ...emptyPopulationFields()
        }};
        current.goods += 1;
        addPopulationFields(current, row);
        groups.set(designation, current);
      }}
      return [...groups.values()].sort((left, right) => {{
        const labourDelta = Number(right.employed_total || 0) - Number(left.employed_total || 0);
        if (Math.abs(labourDelta) > 0.000001) return labourDelta;
        return left.designation.localeCompare(right.designation);
      }});
    }}
    function renderDesignationLabourSummary(rows) {{
      const container = document.getElementById("designationLabourSummary");
      container.replaceChildren();
      for (const row of designationLabourRows(rows)) {{
        const item = document.createElement("div");
        item.className = "designation-labour-item";
        const name = document.createElement("div");
        name.className = "designation-labour-name";
        name.textContent = row.designation;
        const detail = document.createElement("div");
        detail.className = "designation-labour-detail";
        const goodsCount = formatOverviewNumber(row.goods);
        const labourCount = formatOverviewNumber(row.employed_total);
        detail.textContent = `${{goodsCount}} goods | ${{labourCount}} labour`;
        const lines = populationDetailLines(row);
        item.title = lines.length ? lines.join(" | ") : "No employed population";
        item.append(name, detail);
        container.append(item);
      }}
    }}
    function inScope(row) {{
      return row.good_id === selectedGood
        && (selectedMarketId === null || row.market_id === selectedMarketId);
    }}
    function aggregateRows(rows, keyFn, seedFn) {{
      const grouped = new Map();
      for (const row of rows) {{
        const key = keyFn(row);
        const current = grouped.get(key) || seedFn(row);
        current.allocated_amount += Number(row.allocated_amount || row.amount || 0);
        current.nominal_amount += Number(row.nominal_amount || 0);
        current.building_count += Number(row.building_count || 0);
        current.level_sum += Number(row.level_sum || 0);
        current.rgo_employed += Number(row.rgo_employed || 0);
        current.max_raw_material_workers += Number(row.max_raw_material_workers || 0);
        addPopulationFields(current, row);
        if ("location_count" in current) {{
          const hasLocation = row.location_id !== null && row.location_id !== undefined;
          current.location_count += Number(
            row.location_count || (hasLocation ? 1 : 0)
          );
        }}
        grouped.set(key, current);
      }}
      return [...grouped.values()].sort(
        (left, right) => Math.abs(right.allocated_amount) - Math.abs(left.allocated_amount)
      );
    }}
    function bucketRows(direction) {{
      return aggregateRows(
        bucketFlows.filter(row => inScope(row) && row.direction === direction),
        row => `${{row.direction}}:${{row.bucket}}`,
        row => ({{
          bucket: row.bucket,
          direction: row.direction,
          save_column: row.save_column,
          allocated_amount: 0,
          nominal_amount: 0,
          building_count: 0,
          level_sum: 0,
          rgo_employed: 0,
          max_raw_material_workers: 0,
          ...emptyPopulationFields()
        }})
      );
    }}
    function methodDetailRows(direction) {{
      return aggregateRows(
        flows.filter(row => inScope(row) && row.direction === direction),
        row => `${{row.production_method}}:${{row.building_type || ""}}`,
        row => ({{
          production_method: row.production_method,
          building_type: row.building_type,
          direction: row.direction,
          allocated_amount: 0,
          nominal_amount: 0,
          building_count: 0,
          level_sum: 0,
          rgo_employed: 0,
          max_raw_material_workers: 0,
          ...emptyPopulationFields()
        }})
      ).filter(row => Math.abs(row.allocated_amount || 0) > 0.000001);
    }}
    function rgoDetailRows() {{
      return aggregateRows(
        rgoFlows.filter(row => inScope(row)),
        row => row.good_id,
        row => ({{
          good_id: row.good_id,
          raw_material: row.raw_material,
          allocated_amount: 0,
          nominal_amount: 0,
          building_count: 0,
          level_sum: 0,
          rgo_employed: 0,
          max_raw_material_workers: 0,
          location_count: 0,
          ...emptyPopulationFields()
        }})
      ).filter(row => Math.abs(row.allocated_amount || 0) > 0.000001);
    }}
    function graphElements() {{
      const row = selectedGoodRow() || {{}};
      const goodLabel = [
        goodName(selectedGood),
        `Supply ${{formatNumber(row.supply)}} · Demand ${{formatNumber(row.demand)}}`,
        `Net ${{formatNumber(row.net)}}`,
        `Price ${{formatNumber(row.avg_price)}} · Base ${{formatNumber(row.default_price)}}`,
        `Stockpile ${{formatNumber(row.stockpile)}}`,
        `Employed ${{formatNumber(row.employed_total)}}`
      ].join("\\n");
      const supplyBuckets = bucketRows("supply");
      const demandBuckets = bucketRows("demand");
      const producers = methodDetailRows("output");
      const rgos = rgoDetailRows();
      const consumers = methodDetailRows("input");
      const nodes = [{{
        data: {{
          id: `good:${{selectedGood}}`,
          label: goodLabel,
          color: "#ffffff"
        }},
        classes: "good"
      }}];
      const edges = [];
      const addEdge = (id, source, target, amount, color) => {{
        edges.push({{
          data: {{
            id,
            source,
            target,
            label: formatNumber(amount),
            color,
            width: Math.max(2, Math.min(10, 1.5 + Math.sqrt(Math.abs(amount || 0))))
          }}
        }});
      }};
      const addBucketNode = (bucket, role) => {{
        const id = `bucket:${{role}}:${{bucket.bucket}}`;
        if (!nodes.some(node => node.data.id === id)) {{
          nodes.push({{
            data: {{
              id,
              label: [
                bucket.bucket,
                formatNumber(bucket.allocated_amount)
              ].join("\\n"),
              color: role === "supply" ? "#dcfce7" : "#fee2e2"
            }},
            classes: role === "supply" ? "producer" : "consumer"
          }});
        }}
        const amount = Math.abs(bucket.allocated_amount || 0);
        if (role === "supply") {{
          addEdge(`edge:${{id}}:good`, id, `good:${{selectedGood}}`, amount, "#15803d");
        }} else {{
          addEdge(`edge:good:${{id}}`, `good:${{selectedGood}}`, id, amount, "#b91c1c");
        }}
        return id;
      }};
      const addMethodNode = (flow, role, bucketId) => {{
        const id = `${{role}}:${{flow.production_method}}:${{flow.building_type || ""}}`;
        if (!nodes.some(node => node.data.id === id)) {{
          const building = flow.building_type ? `\\n${{buildingName(flow.building_type)}}` : "";
          const countLine = `count: ${{formatNumber(flow.building_count)}}`;
          const levelLine = `level sum: ${{formatNumber(flow.level_sum)}}`;
          const employmentLine = `employed: ${{formatNumber(flow.employed_total)}}`;
          const isUnattributed = flow.production_method.startsWith("unattributed");
          nodes.push({{
            data: {{
              id,
              label: [
                `${{methodName(flow.production_method)}}${{building}}`,
                formatNumber(flow.allocated_amount),
                employmentLine,
                ...populationDetailLines(flow),
                countLine,
                levelLine
              ].join("\\n"),
              color: role === "producer" ? "#dcfce7" : "#fee2e2"
            }},
            classes: `${{role}} ${{isUnattributed ? "unallocated" : ""}}`
          }});
        }}
        const amount = Math.abs(flow.allocated_amount || 0);
        if (role === "producer") {{
          addEdge(`edge:${{id}}:${{bucketId}}`, id, bucketId, amount, "#15803d");
        }} else {{
          addEdge(`edge:${{bucketId}}:${{id}}`, bucketId, id, amount, "#b91c1c");
        }}
      }};
      const addRgoNode = (flow, bucketId) => {{
        const scope = selectedMarketId === null ? "global" : selectedMarketId;
        const id = `rgo:${{scope}}:${{flow.good_id}}`;
        if (!nodes.some(node => node.data.id === id)) {{
          nodes.push({{
            data: {{
              id,
              label: [
                `RGO ${{goodName(flow.good_id || flow.raw_material)}}`,
                formatNumber(flow.allocated_amount),
                `locations: ${{formatNumber(flow.location_count)}}`,
                `employed: ${{formatNumber(flow.rgo_employed)}}`,
                ...populationDetailLines(flow),
                `max workers: ${{formatNumber(flow.max_raw_material_workers)}}`
              ].join("\\n"),
              color: "#d9f99d"
            }},
            classes: "producer"
          }});
        }}
        addEdge(
          `edge:${{id}}:${{bucketId}}`,
          id,
          bucketId,
          Math.abs(flow.allocated_amount || 0),
          "#4d7c0f"
        );
      }};
      const supplyBucketIds = new Map();
      for (const bucket of supplyBuckets) {{
        supplyBucketIds.set(bucket.bucket, addBucketNode(bucket, "supply"));
      }}
      const demandBucketIds = new Map();
      for (const bucket of demandBuckets) {{
        demandBucketIds.set(bucket.bucket, addBucketNode(bucket, "demand"));
      }}
      const productionBucket = supplyBucketIds.get("Production");
      if (productionBucket) {{
        producers.slice(0, 80).forEach(flow => addMethodNode(flow, "producer", productionBucket));
        rgos.slice(0, 80).forEach(flow => addRgoNode(flow, productionBucket));
      }}
      const buildingBucket = demandBucketIds.get("Building");
      if (buildingBucket) {{
        consumers.slice(0, 80).forEach(flow => addMethodNode(flow, "consumer", buildingBucket));
      }}
      return [...nodes, ...edges];
    }}
    function renderGraph() {{
      cy.elements().remove();
      cy.add(graphElements());
      cy.layout({{
        name: "dagre",
        rankDir: "LR",
        ranker: "network-simplex",
        nodeSep: 70,
        rankSep: 210,
        fit: true,
        padding: 70,
        animate: false
      }}).run();
    }}
    function renderOverviewGraph() {{
      const rows = sortedOverviewRows().slice(0, 35);
      const elements = rows.map(row => ({{
        data: {{
          id: `overview:${{row.good_id}}`,
          label: [
            row.name,
            `S ${{formatOverviewNumber(row.supply)}} · D ${{formatOverviewNumber(row.demand)}}`,
            `Net ${{formatOverviewNumber(row.net)}}`,
            `Emp ${{formatOverviewNumber(row.employed_total)}}`
          ].join("\\n"),
          color: (row.net || 0) >= 0 ? "#dcfce7" : "#fee2e2"
        }},
        classes: row.good_id === selectedGood ? "good" : ""
      }}));
      cy.elements().remove();
      cy.add(elements);
      cy.layout({{
        name: "grid",
        fit: true,
        padding: 60,
        animate: false
      }}).run();
      cy.nodes().on("tap", event => {{
        selectedGood = event.target.id().replace("overview:", "");
        document.getElementById("goodSearch").value = selectedGood;
        currentView = "flow";
        syncTabs();
        render();
      }});
    }}
    function syncTabs() {{
      document.getElementById("overviewTab").classList.toggle("active", currentView === "overview");
      document.getElementById("pricesTab").classList.toggle("active", currentView === "prices");
      document.getElementById("flowTab").classList.toggle("active", currentView === "flow");
    }}
    function render() {{
      renderTable();
      updateMetrics();
      syncTabs();
      const showPrices = currentView === "prices";
      document.getElementById("cy").style.display = showPrices ? "none" : "";
      document.getElementById("pricePanel").style.display = showPrices ? "" : "none";
      if (showPrices) {{
        renderPricePanel();
        return;
      }}
      cy.resize();
      if (currentView === "overview") renderOverviewGraph();
      else renderGraph();
    }}
{_PRICES_JS}
    enhanceSearchInput(
      document.getElementById("goodSearch"),
      value => matchingGoodId(value),
      value => {{
        selectedGood = matchingGoodId(value);
        document.getElementById("goodSearch").value = selectedGood;
        render();
      }}
    );
    enhanceSearchInput(
      document.getElementById("marketSearch"),
      value => matchingMarketLabel(value),
      value => {{
        selectedMarketId = marketIdFromLabel(value);
        document.getElementById("marketSearch").value = marketLabel(selectedMarket());
        render();
      }}
    );
    document.getElementById("overviewTab").addEventListener("click", () => {{
      currentView = "overview";
      render();
    }});
    document.getElementById("pricesTab").addEventListener("click", () => {{
      currentView = "prices";
      render();
    }});
    document.getElementById("flowTab").addEventListener("click", () => {{
      currentView = "flow";
      render();
    }});
    fillOptions();
    document.getElementById("goodSearch").value = selectedGood;
    document.getElementById("marketSearch").value = marketLabel(selectedMarket());
    render();
  </script>
</body>
</html>
"""
