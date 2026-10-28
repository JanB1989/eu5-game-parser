from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.clausewitz.parser import parse_file
from eu5gameparser.clausewitz.syntax import CList, Scalar, Value
from eu5gameparser.config import ParserConfig
from eu5gameparser.domain._modifier_blocks import resolve_profile
from eu5gameparser.load_order import (
    DEFAULT_LOAD_ORDER_PATH,
    DataProfile,
    GameLayer,
    SourceRecord,
    _entry_mode,
    _source_record,
)
from eu5gameparser.scanner import iter_text_files

DEFINES_RELATIVE = Path("defines")
DEFINES_SCOPE = "loading_screen"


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
    """Every define of the profile, overlaid define by define as the game does.

    Define files open group blocks (``NAI = { ... }``) that set single defines. A later file or a mod that opens the
    same group only changes the defines it sets; every other define keeps its earlier value. A mod file with the same
    relative path as an earlier file replaces that whole file. Files load layer by layer in load order, and in path
    order within a layer.
    """
    profile_config = resolve_profile(config, profile, load_order_path)
    effective: dict[tuple[str, str], Define] = {}
    history: dict[tuple[str, str], tuple[SourceRecord, ...]] = {}
    for layer, file in _effective_define_files(profile_config):
        for entry in parse_file(file).entries:
            if not isinstance(entry.value, CList):
                continue
            mode, group = _entry_mode(entry.key)
            for child in entry.value.entries:
                scalar = _scalar(child.value)
                if scalar is None:
                    continue
                key = (group, child.key)
                history[key] = (*history.get(key, ()), _source_record(layer, mode, child))
                effective[key] = Define(
                    group=group,
                    name=child.key,
                    value=_numeric_value(scalar),
                    raw_value=_raw_value(scalar),
                    source_file=str(child.location.path or file),
                    source_line=child.location.line,
                    source_layer=layer.id,
                    source_mod=None if layer.kind == "vanilla" else layer.name,
                    source_mode=mode,
                    source_history=json.dumps(
                        [record.to_dict() for record in history[key]],
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                )
    defines = list(effective.values())
    return DefineData(
        defines=pl.DataFrame(
            [_define_row(define) for define in defines],
            schema=_define_schema(),
        ),
        warnings=[],
        _by_key=dict(effective),
    )


def _effective_define_files(profile: DataProfile) -> list[tuple[GameLayer, Path]]:
    """Define files in load order; a later layer's file with the same relative path replaces the earlier file."""
    by_relative: dict[str, tuple[int, GameLayer, Path]] = {}
    for index, layer in enumerate(profile.layers):
        for common in layer.common_dirs_for(DEFINES_SCOPE):   # vanilla: game/, then each DLC folder
            root = common / DEFINES_RELATIVE
            for path in iter_text_files(root):
                by_relative[path.relative_to(root).as_posix()] = (index, layer, path)
    ordered = sorted(by_relative.items(), key=lambda item: (item[1][0], item[0]))
    return [(layer, path) for _, (_, layer, path) in ordered]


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
