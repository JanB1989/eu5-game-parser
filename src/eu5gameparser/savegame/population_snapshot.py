from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import polars as pl

from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH
from eu5gameparser.savegame.exporter import (
    DEFAULT_SAVE_GAMES_DIR,
    POP_TYPES,
    SavegameTables,
    load_savegame_tables,
)

DEFAULT_POPULATION_SNAPSHOT_PATH = Path("out/savegame/location_population.parquet")
DEFAULT_POPULATION_SNAPSHOT_COLUMNS = (
    "location_tag",
    "location_id",
    "total_population",
    *(f"population_{pop_type}" for pop_type in POP_TYPES),
    "population_unknown",
    "employed_peasants",
    "unemployed_peasants",
    "snapshot_date",
    "source_save",
)


def population_snapshot_frame(
    tables: SavegameTables,
    *,
    columns: Sequence[str] | None = None,
) -> pl.DataFrame:
    """Normalize one save's location populations into an ingestible snapshot."""

    locations = tables.locations
    required = {
        "location_id",
        "slug",
        "total_population",
        "population_peasants",
        "unemployed_peasants",
        "employed_peasants",
        *(f"population_{pop_type}" for pop_type in POP_TYPES),
    }
    missing = sorted(required - set(locations.columns))
    if missing:
        raise ValueError(f"savegame locations are missing population columns: {missing}")

    metadata = (
        tables.save_metadata.row(0, named=True)
        if not tables.save_metadata.is_empty()
        else {}
    )
    known_population_columns = [f"population_{pop_type}" for pop_type in POP_TYPES]
    known_population = pl.sum_horizontal(
        pl.col(column).fill_null(0.0).cast(pl.Float64)
        for column in known_population_columns
    )
    total_population = pl.col("total_population").fill_null(known_population).cast(pl.Float64)
    peasants = pl.col("population_peasants").fill_null(0.0).cast(pl.Float64)
    unemployed_peasants = pl.min_horizontal(
        pl.col("unemployed_peasants").fill_null(0.0).cast(pl.Float64),
        peasants,
    )

    frame = (
        locations.with_columns(
            pl.col("slug").cast(pl.String).alias("location_tag"),
            total_population.alias("total_population"),
            known_population.alias("_known_population"),
            unemployed_peasants.alias("unemployed_peasants"),
        )
        .with_columns(
            (pl.col("total_population") - pl.col("_known_population"))
            .clip(lower_bound=0.0)
            .alias("population_unknown"),
            (peasants - pl.col("unemployed_peasants")).alias("employed_peasants"),
            pl.lit(str(metadata.get("date") or "")).alias("snapshot_date"),
            pl.lit(str(metadata.get("path") or "")).alias("source_save"),
        )
        .drop("_known_population")
    )

    _validate_population_snapshot(frame, known_population_columns)
    selected = tuple(columns) if columns else DEFAULT_POPULATION_SNAPSHOT_COLUMNS
    unknown = sorted(set(selected) - set(frame.columns))
    if unknown:
        raise ValueError(
            "unknown population snapshot columns: "
            f"{unknown}; available: {sorted(frame.columns)}"
        )
    return frame.select(selected).sort("location_tag")


def write_population_snapshot(
    output: str | Path = DEFAULT_POPULATION_SNAPSHOT_PATH,
    *,
    save_path: str | Path | None = None,
    save_dir: str | Path = DEFAULT_SAVE_GAMES_DIR,
    profile: str = "merged_default",
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
    force_rakaly: bool = False,
    columns: Sequence[str] | None = None,
) -> pl.DataFrame:
    """Parse one save and atomically replace one population parquet."""

    tables = load_savegame_tables(
        save_path=save_path,
        save_dir=save_dir,
        profile=profile,
        load_order_path=load_order_path,
        force_rakaly=force_rakaly,
    )
    frame = population_snapshot_frame(tables, columns=columns)
    output_path = Path(output)
    if output_path.suffix.lower() != ".parquet":
        raise ValueError(f"population snapshot output must be a .parquet file: {output_path}")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_suffix(f"{output_path.suffix}.tmp")
    frame.write_parquet(temporary)
    temporary.replace(output_path)
    return frame


def _validate_population_snapshot(
    frame: pl.DataFrame,
    known_population_columns: Sequence[str],
) -> None:
    if frame.is_empty():
        raise ValueError("population snapshot contains no locations")
    invalid_tags = frame.filter(
        pl.col("location_tag").is_null() | (pl.col("location_tag").str.strip_chars() == "")
    )
    if not invalid_tags.is_empty():
        raise ValueError(f"population snapshot contains {invalid_tags.height} blank location tags")
    if frame["location_tag"].n_unique() != frame.height:
        raise ValueError("population snapshot location tags are not unique")

    population_columns = [*known_population_columns, "population_unknown", "total_population"]
    invalid_values = frame.select(
        pl.any_horizontal(
            ~pl.col(column).is_finite() | (pl.col(column) < 0.0)
            for column in population_columns
        ).sum()
    ).item()
    if invalid_values:
        raise ValueError(
            "population snapshot contains "
            f"{invalid_values} locations with invalid population values"
        )

    population_sum = pl.sum_horizontal(pl.col(column) for column in population_columns[:-1])
    max_error = frame.select((population_sum - pl.col("total_population")).abs().max()).item()
    if max_error is not None and float(max_error) > 1e-6:
        raise ValueError(
            "population snapshot pop types do not reconcile to total_population; "
            f"maximum error={float(max_error):.9f}"
        )

    invalid_employment = frame.filter(
        ~pl.col("employed_peasants").is_finite()
        | ~pl.col("unemployed_peasants").is_finite()
        | (pl.col("employed_peasants") < -1e-6)
        | (pl.col("unemployed_peasants") < -1e-6)
    )
    if not invalid_employment.is_empty():
        raise ValueError(
            "population snapshot has invalid peasant employment; "
            f"locations={invalid_employment.height}"
        )
    max_employment_error = frame.select(
        (
            pl.col("employed_peasants")
            + pl.col("unemployed_peasants")
            - pl.col("population_peasants")
        )
        .abs()
        .max()
    ).item()
    if max_employment_error is not None and float(max_employment_error) > 1e-6:
        raise ValueError(
            "population snapshot peasant employment does not reconcile; "
            f"maximum error={float(max_employment_error):.9f}"
        )
