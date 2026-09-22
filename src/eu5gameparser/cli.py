from __future__ import annotations

import json
from enum import StrEnum
from pathlib import Path
from typing import Annotated

import polars as pl
import typer

from eu5gameparser.config import ParserConfig
from eu5gameparser.domain.advancements import load_advancement_data
from eu5gameparser.domain.availability import (
    filter_building_data_by_age,
    filter_eu5_data_by_age,
    hidden_counts,
)
from eu5gameparser.domain.buildings import load_building_data
from eu5gameparser.domain.eu5 import load_eu5_data
from eu5gameparser.domain.goods import load_goods_data
from eu5gameparser.domain.pop_types import load_pop_type_data
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH, LoadOrderConfig
from eu5gameparser.savegame import (
    DEFAULT_POPULATION_SNAPSHOT_PATH,
    DEFAULT_SAVE_GAMES_DIR,
    SavegameDataset,
    benchmark_savegame_progression,
    build_savegame_notebook_dataset,
    ingest_savegame_dataset,
    watch_savegame_dataset,
    write_population_snapshot,
    write_savegame_explorer_html,
    write_savegame_parquet,
    write_savegame_progression_html,
)

app = typer.Typer(help="Parse Europa Universalis V game files.")
savegame_app = typer.Typer(help="Parse and analyze EU5 savegames.")
savegame_notebooks_app = typer.Typer(help="Build parquet datasets for savegame notebooks.")
app.add_typer(savegame_app, name="savegame")
app.add_typer(savegame_notebooks_app, name="savegame-notebooks")


class OutputFormat(StrEnum):
    parquet = "parquet"
    csv = "csv"


@app.command("inspect-paths")
def inspect_paths(
    game_root: Annotated[Path | None, typer.Option(help="EU5 installation root.")] = None,
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str | None, typer.Option(help="Data profile to inspect.")] = None,
) -> None:
    if profile is not None:
        load_config = LoadOrderConfig.load(load_order)
        data_profile = load_config.profile(profile)
        for layer in data_profile.layers:
            typer.echo(f"{layer.id}: {layer.root}")
            for name, path in {
                "common": layer.common_dir,
                "loading_screen_common": layer.common_dir_for("loading_screen"),
                "advances": layer.common_dir / "advances",
                "building_categories": layer.common_dir / "building_categories",
                "building_types": layer.common_dir / "building_types",
                "defines": layer.common_dir_for("loading_screen") / "defines",
                "goods": layer.common_dir / "goods",
                "production_methods": layer.common_dir / "production_methods",
            }.items():
                status = "ok" if path.exists() else "missing"
                typer.echo(f"  {name}: {path} [{status}]")
        return

    config = ParserConfig.from_env(game_root)
    for name, path in config.paths().items():
        status = "ok" if path.exists() else "missing"
        typer.echo(f"{name}: {path} [{status}]")


@app.command()
def advancements(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
) -> None:
    data = load_advancement_data(profile=profile, load_order_path=load_order)
    output.mkdir(parents=True, exist_ok=True)
    _write_table(data.advancements, output / f"advancements.{format.value}", format)
    _print_header(profile, output)
    _print_table_summary("advancements", data.advancements)
    _print_warnings(data.warnings)


@app.command()
def buildings(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
    age: Annotated[str | None, typer.Option(help="Maximum age to include.")] = None,
    include_specific_unlocks: Annotated[
        bool,
        typer.Option(help="Include country, region, and religion-specific unlocks."),
    ] = False,
) -> None:
    data = load_building_data(profile=profile, load_order_path=load_order)
    hidden = {}
    if age is not None:
        advancement_data = load_advancement_data(profile=profile, load_order_path=load_order)
        filtered = filter_building_data_by_age(
            data,
            advancement_data.advancements,
            age,
            include_specific_unlocks=include_specific_unlocks,
        )
        hidden = hidden_counts(data, filtered)
        data = filtered
    output.mkdir(parents=True, exist_ok=True)
    _write_tables(
        output,
        format,
        building_categories=data.categories,
        buildings=data.buildings,
        production_methods=data.production_methods,
        unresolved_production_methods=data.unresolved_production_methods,
        duplicate_production_methods=data.duplicate_production_methods,
    )
    _print_header(profile, output)
    _print_age_filter(age, include_specific_unlocks, hidden)
    _print_table_summary("building_categories", data.categories)
    _print_table_summary("buildings", data.buildings)
    _print_table_summary("production_methods", data.production_methods)
    _print_table_summary("unresolved_production_methods", data.unresolved_production_methods)
    _print_table_summary("duplicate_production_methods", data.duplicate_production_methods)
    _print_warnings(data.warnings)


@app.command()
def goods(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
) -> None:
    data = load_goods_data(profile=profile, load_order_path=load_order)
    output.mkdir(parents=True, exist_ok=True)
    _write_table(data.goods, output / f"goods.{format.value}", format)
    _print_header(profile, output)
    _print_table_summary("goods", data.goods)
    _print_warnings(data.warnings)


@app.command("pop-types")
def pop_types(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
) -> None:
    data = load_pop_type_data(profile=profile, load_order_path=load_order)
    output.mkdir(parents=True, exist_ok=True)
    _write_table(data.pop_types, output / f"pop_types.{format.value}", format)
    _print_header(profile, output)
    _print_table_summary("pop_types", data.pop_types)
    _print_warnings(data.warnings)


@savegame_app.callback(invoke_without_command=True)
def savegame(
    ctx: typer.Context,
    save: Annotated[Path | None, typer.Option(help="Explicit .eu5 save file.")] = None,
    save_dir: Annotated[
        Path,
        typer.Option(help="Directory used when --save is omitted."),
    ] = DEFAULT_SAVE_GAMES_DIR,
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out/savegame"),
    force_rakaly: Annotated[
        bool,
        typer.Option(
            help="Force the optional Rakaly/pyeu5 fallback instead of native text parsing."
        ),
    ] = False,
) -> None:
    if ctx.invoked_subcommand is not None:
        return
    tables = write_savegame_parquet(
        output,
        save_path=save,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order,
        force_rakaly=force_rakaly,
    )
    explorer_path = write_savegame_explorer_html(tables, output / "savegame_explorer.html")
    _print_header(profile, output)
    _print_savegame_summary(tables, output, explorer_path)
    typer.echo("")
    typer.echo("Savegame tables")
    for name, table in tables.as_dict().items():
        _print_table_summary(name, table)


def _print_savegame_summary(tables, output: Path, explorer_path: Path) -> None:
    metadata = (
        tables.save_metadata.to_dicts()[0]
        if hasattr(tables, "save_metadata") and not tables.save_metadata.is_empty()
        else {}
    )
    save_path = metadata.get("path")
    if save_path:
        typer.echo(f"save: {save_path}")
    if metadata.get("date"):
        typer.echo(f"date: {metadata.get('date')}")
    if metadata.get("playthrough_id"):
        typer.echo(f"playthrough: {metadata.get('playthrough_id')}")
    typer.echo(f"parquet: {output}")
    typer.echo(f"explorer: {explorer_path}")


@savegame_app.command("population-snapshot")
def savegame_population_snapshot(
    save: Annotated[Path | None, typer.Option(help="Explicit .eu5 save file.")] = None,
    save_dir: Annotated[
        Path,
        typer.Option(help="Directory used when --save is omitted."),
    ] = DEFAULT_SAVE_GAMES_DIR,
    output: Annotated[
        Path,
        typer.Option(help="Single population snapshot parquet file."),
    ] = DEFAULT_POPULATION_SNAPSHOT_PATH,
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    column: Annotated[
        list[str] | None,
        typer.Option("--column", "-c", help="Output column to include; repeat to customize."),
    ] = None,
    force_rakaly: Annotated[
        bool,
        typer.Option(help="Force Rakaly/pyeu5 decoding instead of native text parsing."),
    ] = False,
) -> None:
    frame = write_population_snapshot(
        output,
        save_path=save,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order,
        force_rakaly=force_rakaly,
        columns=column,
    )
    metadata = frame.row(0, named=True) if not frame.is_empty() else {}
    typer.echo(f"population snapshot: {output}")
    typer.echo(f"locations: {frame.height}")
    typer.echo(f"columns: {len(frame.columns)}")
    if metadata.get("snapshot_date"):
        typer.echo(f"date: {metadata['snapshot_date']}")
    if metadata.get("source_save"):
        typer.echo(f"save: {metadata['source_save']}")


@savegame_app.command("ingest")
def savegame_ingest(
    save_dir: Annotated[
        Path,
        typer.Option(help="Directory containing .eu5 saves."),
    ] = DEFAULT_SAVE_GAMES_DIR,
    output: Annotated[
        Path,
        typer.Option(help="Progression dataset output directory."),
    ] = Path("out/savegame_progression/dataset"),
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    workers: Annotated[int, typer.Option(help="Parallel save parser workers.")] = 1,
    min_file_age: Annotated[
        float,
        typer.Option(help="Skip saves modified less than this many seconds ago."),
    ] = 10.0,
    force_rakaly: Annotated[
        bool,
        typer.Option(help="Force Rakaly/pyeu5 decoding instead of native text parsing."),
    ] = False,
    extended: Annotated[
        bool,
        typer.Option(help="Include slower legacy parity tables such as countries and population."),
    ] = False,
) -> None:
    result = ingest_savegame_dataset(
        output,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order,
        workers=workers,
        min_file_age_seconds=min_file_age,
        force_rakaly=force_rakaly,
        include_extended=extended,
    )
    _print_header(profile, output)
    typer.echo("Savegame progression ingest")
    typer.echo(f"processed: {len(result.processed)}")
    typer.echo(f"skipped: {len(result.skipped)}")
    typer.echo(f"busy: {len(result.transient)}")
    typer.echo(f"failures: {len(result.failures)}")
    typer.echo(f"seconds: {result.elapsed_seconds:.2f}")
    if result.transient:
        for transient in result.transient[:10]:
            typer.echo(f"~ {transient['path']}: busy: {transient['error']}")
    if result.failures:
        for failure in result.failures[:10]:
            typer.echo(f"- {failure['path']}: {failure['type']}: {failure['error']}")


@savegame_app.command("watch")
def savegame_watch(
    save_dir: Annotated[
        Path,
        typer.Option(help="Directory containing .eu5 saves."),
    ] = DEFAULT_SAVE_GAMES_DIR,
    output: Annotated[
        Path,
        typer.Option(help="Progression dataset output directory."),
    ] = Path("out/savegame_progression/dataset"),
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    workers: Annotated[int, typer.Option(help="Parallel save parser workers.")] = 1,
    interval: Annotated[float, typer.Option(help="Seconds between ingest cycles.")] = 30.0,
    min_file_age: Annotated[
        float,
        typer.Option(help="Skip saves modified less than this many seconds ago."),
    ] = 0.0,
    force_rakaly: Annotated[
        bool,
        typer.Option(help="Force Rakaly/pyeu5 decoding instead of native text parsing."),
    ] = False,
    extended: Annotated[
        bool,
        typer.Option(help="Include slower legacy parity tables such as countries and population."),
    ] = False,
    max_cycles: Annotated[
        int | None,
        typer.Option(help="Stop after this many cycles. Intended for tests and smoke checks."),
    ] = None,
    verbose_busy: Annotated[
        bool,
        typer.Option(help="Print individual busy autosaves for each watch cycle."),
    ] = False,
) -> None:
    def print_cycle(cycle: int, result) -> None:
        typer.echo(
            f"cycle {cycle}: processed={len(result.processed)} "
            f"skipped={len(result.skipped)} busy={len(result.transient)} "
            f"failures={len(result.failures)} seconds={result.elapsed_seconds:.2f}"
        )
        if verbose_busy:
            for transient in result.transient[:10]:
                typer.echo(f"~ {transient['path']}: busy: {transient['error']}")
        for failure in result.failures[:10]:
            typer.echo(f"- {failure['path']}: {failure['type']}: {failure['error']}")

    _print_header(profile, output)
    typer.echo("Savegame progression watch")
    watch_savegame_dataset(
        output,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order,
        workers=workers,
        interval_seconds=interval,
        min_file_age_seconds=min_file_age,
        force_rakaly=force_rakaly,
        include_extended=extended,
        max_cycles=max_cycles,
        on_cycle=print_cycle,
    )


@savegame_app.command("progress")
def savegame_progress(
    dataset: Annotated[
        Path,
        typer.Option(help="Progression dataset directory."),
    ] = Path("out/savegame_progression/dataset"),
    output: Annotated[
        Path,
        typer.Option(help="Output HTML path."),
    ] = Path("out/savegame_progression/savegame_progression.html"),
    playthrough: Annotated[
        str | None,
        typer.Option(help="Specific playthrough id to render."),
    ] = None,
    top_n: Annotated[int, typer.Option(help="Top entities to include in heavy drilldowns.")] = 40,
) -> None:
    savegame_dataset = SavegameDataset(dataset)
    payload = savegame_dataset.build_progression_cubes(playthrough_id=playthrough, top_n=top_n)
    html_path = write_savegame_progression_html(payload, output)
    typer.echo(f"dataset: {dataset}")
    typer.echo(f"wrote: {html_path}")
    typer.echo(f"snapshots: {len(payload.get('snapshots') or [])}")
    typer.echo(f"payload_bytes: {payload.get('payloadSummary', {}).get('jsonBytes', 0)}")


@savegame_app.command("benchmark")
def savegame_benchmark(
    save_dir: Annotated[
        Path,
        typer.Option(help="Directory containing .eu5 saves."),
    ] = DEFAULT_SAVE_GAMES_DIR,
    output: Annotated[
        Path,
        typer.Option(help="Benchmark output directory."),
    ] = Path("out/savegame_progression/benchmark"),
    sample: Annotated[
        str,
        typer.Option(help="latest, full-playthrough, or a positive integer snapshot count."),
    ] = "latest",
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    workers: Annotated[int, typer.Option(help="Parallel save parser workers.")] = 1,
    top_n: Annotated[int, typer.Option(help="Top entities to include in progression HTML.")] = 40,
    force_rakaly: Annotated[
        bool,
        typer.Option(help="Force Rakaly/pyeu5 decoding instead of native text parsing."),
    ] = False,
    extended: Annotated[
        bool,
        typer.Option(help="Include slower legacy parity tables during benchmark ingestion."),
    ] = False,
    profile_output: Annotated[
        Path | None,
        typer.Option(help="Optional cProfile text output path."),
    ] = None,
) -> None:
    result = benchmark_savegame_progression(
        output,
        save_dir=save_dir,
        sample=sample,
        profile=profile,
        load_order_path=load_order,
        workers=workers,
        top_n=top_n,
        force_rakaly=force_rakaly,
        include_extended=extended,
        profile_output=profile_output,
    )
    typer.echo(f"report: {result.report_path}")
    if result.html_path is not None:
        typer.echo(f"html: {result.html_path}")
    if result.profile_path is not None:
        typer.echo(f"profile: {result.profile_path}")
    typer.echo(f"processed: {result.report.get('processed')}")
    typer.echo(f"seconds: {result.report.get('elapsed_seconds'):.2f}")
    typer.echo(f"peak_rss_bytes: {result.report.get('peak_rss_bytes')}")
    typer.echo(f"dataset_bytes: {result.report.get('dataset_bytes')}")


@savegame_notebooks_app.command("build")
def savegame_notebooks_build(
    dataset: Annotated[
        Path,
        typer.Option(help="Raw progression parquet dataset directory."),
    ] = Path("out/savegame_progression/dataset"),
    output: Annotated[
        Path,
        typer.Option(help="Notebook-ready parquet output directory."),
    ] = Path("out/savegame_notebooks/data"),
    no_overwrite: Annotated[
        bool,
        typer.Option(
            help="Keep existing notebook output files instead of replacing the directory."
        ),
    ] = False,
    skip_if_current: Annotated[
        bool,
        typer.Option(
            help="Skip the notebook build when output metadata matches the raw dataset manifest."
        ),
    ] = False,
    active_save_dir: Annotated[
        Path | None,
        typer.Option(
            help="Only include raw snapshots whose source save still exists under this directory."
        ),
    ] = None,
    profile: Annotated[
        str | None,
        typer.Option(help="Load-order profile used to resolve readable labels."),
    ] = None,
    load_order: Annotated[
        Path,
        typer.Option(help="Load-order TOML file used to resolve readable labels."),
    ] = DEFAULT_LOAD_ORDER_PATH,
) -> None:
    result = build_savegame_notebook_dataset(
        dataset,
        output,
        overwrite=not no_overwrite,
        skip_if_current=skip_if_current,
        active_save_dir=active_save_dir,
        profile=profile,
        load_order_path=load_order,
    )
    typer.echo(f"source: {result.source}")
    typer.echo(f"wrote: {result.output}")
    typer.echo(f"status: {result.status}")
    typer.echo(f"snapshots: {result.snapshots}")
    typer.echo(f"stale_snapshots_ignored: {result.stale_snapshots_ignored}")
    typer.echo(f"facts: {sum(result.facts.values())}")
    typer.echo(f"dimensions: {sum(result.dimensions.values())}")
    typer.echo(f"seconds: {result.elapsed_seconds:.2f}")
    for warning in result.warnings:
        typer.echo(f"warning: {warning}")


@app.command("goods-flow", hidden=True)
def goods_flow(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
    age: Annotated[str | None, typer.Option(help="Maximum age to include.")] = None,
    include_specific_unlocks: Annotated[
        bool,
        typer.Option(help="Include country, region, and religion-specific unlocks."),
    ] = False,
) -> None:
    data = load_building_data(profile=profile, load_order_path=load_order)
    hidden = {}
    if age is not None:
        advancement_data = load_advancement_data(profile=profile, load_order_path=load_order)
        filtered = filter_building_data_by_age(
            data,
            advancement_data.advancements,
            age,
            include_specific_unlocks=include_specific_unlocks,
        )
        hidden = hidden_counts(data, filtered)
        data = filtered
    output.mkdir(parents=True, exist_ok=True)
    _write_table(data.goods_flow_nodes, output / f"goods_flow_nodes.{format.value}", format)
    _write_table(data.goods_flow_edges, output / f"goods_flow_edges.{format.value}", format)
    _print_header(profile, output)
    _print_age_filter(age, include_specific_unlocks, hidden)
    _print_table_summary("goods_flow_nodes", data.goods_flow_nodes)
    _print_table_summary("goods_flow_edges", data.goods_flow_edges)
    _print_warnings(data.warnings)


@app.command("all")
def all_data(
    load_order: Annotated[
        Path, typer.Option(help="Load-order TOML file.")
    ] = DEFAULT_LOAD_ORDER_PATH,
    profile: Annotated[str, typer.Option(help="Data profile to parse.")] = "merged_default",
    output: Annotated[Path, typer.Option(help="Output directory.")] = Path("out"),
    format: Annotated[OutputFormat, typer.Option("--format", "-f")] = OutputFormat.parquet,
    age: Annotated[str | None, typer.Option(help="Maximum age to include.")] = None,
    include_specific_unlocks: Annotated[
        bool,
        typer.Option(help="Include country, region, and religion-specific unlocks."),
    ] = False,
) -> None:
    data = load_eu5_data(profile=profile, load_order_path=load_order)
    hidden = {}
    if age is not None:
        filtered = filter_eu5_data_by_age(
            data,
            age,
            include_specific_unlocks=include_specific_unlocks,
        )
        hidden = hidden_counts(data.building_data, filtered.building_data)
        data = filtered
    output.mkdir(parents=True, exist_ok=True)
    _write_tables(
        output,
        format,
        advancements=data.advancements,
        ages=data.ages,
        defines=data.defines,
        pop_types=data.pop_types,
        goods=data.goods,
        goods_summary=data.goods_summary,
        food_price_scenarios=data.food_price_scenarios,
        good_output_modifier_scenarios=data.good_output_modifier_scenarios,
        fixed_good_prices=data.fixed_good_prices,
        pop_food_costs=data.pop_food_costs,
        unemployed_peasant_food_balance=data.unemployed_peasant_food_balance,
        building_worker_food_costs=data.building_worker_food_costs,
        production_method_food_costs=data.production_method_food_costs,
        building_categories=data.building_data.categories,
        buildings=data.buildings,
        production_methods=data.production_methods,
        unresolved_production_methods=data.building_data.unresolved_production_methods,
        duplicate_production_methods=data.building_data.duplicate_production_methods,
        goods_flow_nodes=data.goods_flow_nodes,
        goods_flow_edges=data.goods_flow_edges,
    )
    _print_header(profile, output)
    _print_age_filter(age, include_specific_unlocks, hidden)
    typer.echo("Goods")
    _print_table_summary("goods", data.goods)
    _print_table_summary("goods_summary", data.goods_summary)
    typer.echo("")
    typer.echo("Pop Types")
    _print_table_summary("pop_types", data.pop_types)
    typer.echo("")
    typer.echo("Food Economics")
    _print_table_summary("defines", data.defines)
    _print_table_summary("food_price_scenarios", data.food_price_scenarios)
    _print_table_summary("good_output_modifier_scenarios", data.good_output_modifier_scenarios)
    _print_table_summary("fixed_good_prices", data.fixed_good_prices)
    _print_table_summary("pop_food_costs", data.pop_food_costs)
    _print_table_summary("unemployed_peasant_food_balance", data.unemployed_peasant_food_balance)
    _print_table_summary("building_worker_food_costs", data.building_worker_food_costs)
    _print_table_summary("production_method_food_costs", data.production_method_food_costs)
    typer.echo("")
    typer.echo("Buildings")
    _print_table_summary("building_categories", data.building_data.categories)
    _print_table_summary("buildings", data.buildings)
    _print_table_summary("production_methods", data.production_methods)
    typer.echo("")
    typer.echo("Advancements")
    _print_table_summary("advancements", data.advancements)
    _print_table_summary("ages", data.ages)
    typer.echo("")
    typer.echo("Graphs")
    _print_table_summary("goods_flow_nodes", data.goods_flow_nodes)
    _print_table_summary("goods_flow_edges", data.goods_flow_edges)
    _print_warnings(data.warnings)


def _write_table(table, path: Path, format: OutputFormat) -> None:
    if format is OutputFormat.csv:
        _csv_safe_table(table).write_csv(path)
    else:
        table.write_parquet(path)


def _write_tables(output: Path, format: OutputFormat, **tables) -> None:
    for name, table in tables.items():
        _write_table(table, output / f"{name}.{format.value}", format)


def _print_header(profile: str, output: Path) -> None:
    typer.echo(f"profile: {profile}")
    typer.echo(f"wrote: {output}")
    typer.echo("")


def _print_age_filter(
    age: str | None,
    include_specific_unlocks: bool,
    hidden: dict[str, int],
) -> None:
    if age is None:
        return
    typer.echo(f"age: {age}")
    typer.echo(f"specific_unlocks: {'included' if include_specific_unlocks else 'excluded'}")
    if hidden:
        typer.echo(
            "hidden: "
            f"buildings {hidden.get('buildings', 0)}, "
            f"production_methods {hidden.get('production_methods', 0)}"
        )
    typer.echo("")


def _print_table_summary(name: str, table: pl.DataFrame) -> None:
    typer.echo(f"{name}: {table.height}")
    source_counts = _source_counts(table)
    if source_counts:
        for source, count in source_counts.items():
            typer.echo(f"  {source}: {count}")
    mode_counts = _mode_counts(table)
    if mode_counts:
        typer.echo(f"  modes: {_format_counts(mode_counts)}")


def _source_counts(table: pl.DataFrame) -> dict[str, int]:
    if not {"source_layer", "source_mod"}.issubset(table.columns):
        return {}
    counts: dict[str, int] = {}
    for row in table.select(
        [
            "source_layer",
            "source_mod",
            *([] if "source_kind" not in table.columns else ["source_kind"]),
        ]
    ).to_dicts():
        if row.get("source_kind") == "generated_rgo":
            source = "generated_rgo"
        else:
            source = row.get("source_mod") or row.get("source_layer") or "unknown"
        counts[source] = counts.get(source, 0) + 1
    return _ordered_counts(counts)


def _mode_counts(table: pl.DataFrame) -> dict[str, int]:
    modes: dict[str, int] = {}
    if "source_mode" in table.columns:
        for mode in table["source_mode"].to_list():
            if mode is not None:
                modes[str(mode)] = modes.get(str(mode), 0) + 1
    if "source_kind" in table.columns:
        generated = sum(1 for kind in table["source_kind"].to_list() if kind == "generated_rgo")
        if generated:
            modes["generated_rgo"] = generated
    return _ordered_counts(modes)


def _ordered_counts(counts: dict[str, int]) -> dict[str, int]:
    return dict(sorted(counts.items(), key=lambda item: (item[0] != "vanilla", item[0])))


def _format_counts(counts: dict[str, int]) -> str:
    return ", ".join(f"{name} {count}" for name, count in counts.items())


def _print_warnings(warnings: list[str]) -> None:
    if not warnings:
        return
    typer.echo("")
    typer.echo(f"warnings: {len(warnings)}")
    for warning in warnings[:20]:
        typer.echo(f"- {warning}")
    if len(warnings) > 20:
        typer.echo(f"- ... {len(warnings) - 20} more")


def _csv_safe_table(table):
    nested_columns = [
        name for name, dtype in zip(table.columns, table.dtypes, strict=True) if dtype.is_nested()
    ]
    if not nested_columns:
        return table
    return table.with_columns(
        [
            pl.col(name)
            .map_elements(_json_cell, return_dtype=pl.String)
            .alias(name)
            for name in nested_columns
        ]
    )


def _json_cell(value) -> str | None:
    if value is None:
        return None
    if hasattr(value, "to_list"):
        value = value.to_list()
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


if __name__ == "__main__":
    app()
