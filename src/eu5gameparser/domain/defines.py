from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.clausewitz.syntax import CList, Scalar, Value
from eu5gameparser.config import ParserConfig
from eu5gameparser.domain._modifier_blocks import resolve_profile
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH, DataProfile, MergedEntry, load_merged_directory


@dataclass(frozen=True)
class Define:
    group: str
    name: str
    value: float | None
    raw_value: str
    source_file: str
    source_line: int
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: str


@dataclass(frozen=True)
class DefineData:
    defines: pl.DataFrame
    warnings: list[str] = field(default_factory=list)
    _by_key: dict[tuple[str, str], Define] = field(default_factory=dict, repr=False)

    def numeric_value(self, group: str, name: str) -> float | None:
        define = self._by_key.get((group, name))
        return None if define is None else define.value


def load_define_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> DefineData:
    profile_config = resolve_profile(config, profile, load_order_path)
    directory = load_merged_directory(profile_config, "defines", scope="loading_screen")
    defines = [
        define
        for entry in directory.entries
        for define in _defines_from_entry(entry)
    ]
    return DefineData(
        defines=pl.DataFrame(
            [_define_row(define) for define in defines],
            schema=_define_schema(),
        ),
        warnings=directory.warnings,
        _by_key={(define.group, define.name): define for define in defines},
    )


def _defines_from_entry(entry: MergedEntry) -> list[Define]:
    if not isinstance(entry.value, CList):
        return []
    defines: list[Define] = []
    for child in entry.value.entries:
        scalar = _scalar(child.value)
        if scalar is None:
            continue
        defines.append(
            Define(
                group=entry.key,
                name=child.key,
                value=_numeric_value(scalar),
                raw_value=_raw_value(scalar),
                source_file=str(child.location.path or entry.source_file),
                source_line=child.location.line or entry.source_line,
                source_layer=entry.source_layer,
                source_mod=entry.source_mod,
                source_mode=entry.source_mode,
                source_history=entry.source_history_json(),
            )
        )
    return defines


def _define_row(define: Define) -> dict[str, Any]:
    return {
        "group": define.group,
        "name": define.name,
        "value": define.value,
        "raw_value": define.raw_value,
        "source_file": define.source_file,
        "source_line": define.source_line,
        "source_layer": define.source_layer,
        "source_mod": define.source_mod,
        "source_mode": define.source_mode,
        "source_history": define.source_history,
    }


def _define_schema() -> dict[str, Any]:
    return {
        "group": pl.String,
        "name": pl.String,
        "value": pl.Float64,
        "raw_value": pl.String,
        "source_file": pl.String,
        "source_line": pl.Int64,
        "source_layer": pl.String,
        "source_mod": pl.String,
        "source_mode": pl.String,
        "source_history": pl.String,
    }


def _scalar(value: Value | None) -> Scalar | None:
    if isinstance(value, CList):
        return None
    return value


def _numeric_value(value: Scalar) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    return None


def _raw_value(value: Scalar) -> str:
    if value is True:
        return "yes"
    if value is False:
        return "no"
    return str(value)
