from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.clausewitz.syntax import CList, Scalar, Value
from eu5gameparser.config import ParserConfig
from eu5gameparser.load_order import (
    DEFAULT_LOAD_ORDER_PATH,
    DataProfile,
    GameLayer,
    MergedDirectory,
    MergedEntry,
    load_merged_directory,
    load_profile,
)


@dataclass(frozen=True)
class PopType:
    name: str
    color: str | None
    pop_food_consumption: float | None
    editor: float | None
    grow: bool | None
    upper: bool | None
    has_cap: bool | None
    promotion_factor: float | None
    migration_factor: float | None
    data: dict[str, Any]
    source_file: str
    source_line: int
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: str


@dataclass(frozen=True)
class PopTypeData:
    pop_types: pl.DataFrame
    warnings: list[str] = field(default_factory=list)


def load_pop_type_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> PopTypeData:
    profile_config = _resolve_profile(config, profile, load_order_path)
    pop_types_dir = load_merged_directory(profile_config, "pop_types")
    pop_types = [_pop_type_from_entry(entry) for entry in pop_types_dir.entries]
    return PopTypeData(
        pop_types=pl.DataFrame(
            [_pop_type_row(pop_type) for pop_type in pop_types],
            schema=_pop_type_schema(),
        ),
        warnings=pop_types_dir.warnings,
    )


def _resolve_profile(
    config: ParserConfig | None,
    profile: str | DataProfile | None,
    load_order_path: str | Path,
) -> DataProfile:
    if isinstance(profile, DataProfile):
        return profile
    if isinstance(profile, str):
        return load_profile(profile, load_order_path)
    config = config or ParserConfig.from_env()
    return DataProfile(
        name="vanilla",
        layers=(GameLayer(id="vanilla", name="Vanilla", root=config.game_root, kind="vanilla"),),
    )


def _pop_type_from_entry(entry: MergedEntry) -> PopType:
    block = entry.value
    return PopType(
        name=entry.key,
        color=_scalar_string(_last(block, "color")),
        pop_food_consumption=_scalar_float(_last(block, "pop_food_consumption")),
        editor=_scalar_float(_last(block, "editor")),
        grow=_scalar_bool(_last(block, "grow")),
        upper=_scalar_bool(_last(block, "upper")),
        has_cap=_scalar_bool(_last(block, "has_cap")),
        promotion_factor=_scalar_float(_last(block, "promotion_factor")),
        migration_factor=_scalar_float(_last(block, "migration_factor")),
        data=_to_python(block),
        source_file=entry.source_file,
        source_line=entry.source_line,
        source_layer=entry.source_layer,
        source_mod=entry.source_mod,
        source_mode=entry.source_mode,
        source_history=entry.source_history_json(),
    )


def _pop_type_row(pop_type: PopType) -> dict[str, Any]:
    return {
        "name": pop_type.name,
        "color": pop_type.color,
        "pop_food_consumption": pop_type.pop_food_consumption,
        "editor": pop_type.editor,
        "grow": pop_type.grow,
        "upper": pop_type.upper,
        "has_cap": pop_type.has_cap,
        "promotion_factor": pop_type.promotion_factor,
        "migration_factor": pop_type.migration_factor,
        "data": _json(pop_type.data),
        "source_file": pop_type.source_file,
        "source_line": pop_type.source_line,
        "source_layer": pop_type.source_layer,
        "source_mod": pop_type.source_mod,
        "source_mode": pop_type.source_mode,
        "source_history": pop_type.source_history,
    }


def _pop_type_schema() -> dict[str, Any]:
    return {
        "name": pl.String,
        "color": pl.String,
        "pop_food_consumption": pl.Float64,
        "editor": pl.Float64,
        "grow": pl.Boolean,
        "upper": pl.Boolean,
        "has_cap": pl.Boolean,
        "promotion_factor": pl.Float64,
        "migration_factor": pl.Float64,
        "data": pl.String,
        "source_file": pl.String,
        "source_line": pl.Int64,
        "source_layer": pl.String,
        "source_mod": pl.String,
        "source_mode": pl.String,
        "source_history": pl.String,
    }


def _last(block: CList, key: str, default: Value | None = None) -> Value | None:
    values = block.values(key)
    return values[-1] if values else default


def _scalar(value: Value | None) -> Scalar | None:
    if isinstance(value, CList):
        return None
    return value


def _scalar_bool(value: Value | None) -> bool | None:
    scalar = _scalar(value)
    return scalar if isinstance(scalar, bool) else None


def _scalar_float(value: Value | None, default: float | None = None) -> float | None:
    scalar = _scalar(value)
    if isinstance(scalar, int | float):
        return float(scalar)
    return default


def _scalar_string(value: Value | None) -> str | None:
    scalar = _scalar(value)
    return None if scalar is None else str(scalar)


def _to_python(value: Value | None) -> Any:
    if isinstance(value, CList):
        return {
            "entries": [
                {"key": entry.key, "op": entry.op, "value": _to_python(entry.value)}
                for entry in value.entries
            ],
            "items": [_to_python(item) for item in value.items],
        }
    return value


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))
