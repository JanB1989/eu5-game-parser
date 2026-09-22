from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.clausewitz.syntax import CList, Scalar, Value
from eu5gameparser.config import ParserConfig
from eu5gameparser.domain._modifier_blocks import resolve_profile
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH, DataProfile, MergedDirectory, MergedEntry, load_merged_directory


@dataclass(frozen=True)
class Age:
    name: str
    year: float | None
    price_stability: float | None
    max_price: float | None
    data: dict[str, Any]
    source_file: str
    source_line: int
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: str


@dataclass(frozen=True)
class AgeData:
    ages: pl.DataFrame
    warnings: list[str] = field(default_factory=list)


def load_age_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> AgeData:
    profile_config = resolve_profile(config, profile, load_order_path)
    ages_dir = load_merged_directory(profile_config, "age")
    ages = _load_ages(ages_dir)
    return AgeData(
        ages=pl.DataFrame([_age_row(age) for age in ages], schema=_age_schema()),
        warnings=ages_dir.warnings,
    )


def _load_ages(directory: MergedDirectory) -> list[Age]:
    return [_age_from_entry(entry) for entry in directory.entries]


def _age_from_entry(entry: MergedEntry) -> Age:
    block = entry.value
    return Age(
        name=entry.key,
        year=_scalar_float(_last(block, "year")),
        price_stability=_scalar_float(_last(block, "price_stability")),
        max_price=_scalar_float(_last(block, "max_price")),
        data=_to_python(block),
        source_file=entry.source_file,
        source_line=entry.source_line,
        source_layer=entry.source_layer,
        source_mod=entry.source_mod,
        source_mode=entry.source_mode,
        source_history=entry.source_history_json(),
    )


def _age_row(age: Age) -> dict[str, Any]:
    return {
        "name": age.name,
        "year": age.year,
        "price_stability": age.price_stability,
        "max_price": age.max_price,
        "data": _json(age.data),
        "source_file": age.source_file,
        "source_line": age.source_line,
        "source_layer": age.source_layer,
        "source_mod": age.source_mod,
        "source_mode": age.source_mode,
        "source_history": age.source_history,
    }


def _age_schema() -> dict[str, Any]:
    return {
        "name": pl.String,
        "year": pl.Float64,
        "price_stability": pl.Float64,
        "max_price": pl.Float64,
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


def _scalar_float(value: Value | None) -> float | None:
    scalar = _scalar(value)
    if isinstance(scalar, int | float) and not isinstance(scalar, bool):
        return float(scalar)
    return None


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
