from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.config import ParserConfig
from eu5gameparser.domain._modifier_blocks import (
    ModifierBlockEntry,
    load_modifier_block_data,
    resolve_profile,
)
from eu5gameparser.load_order import DEFAULT_LOAD_ORDER_PATH, DataProfile


@dataclass(frozen=True)
class BuildingType:
    name: str
    location_modifiers: dict[str, float]
    modifiers: dict[str, float]
    nested_modifiers: dict[str, dict[str, float]]
    data: dict[str, Any]
    source_file: str
    source_line: int
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: str

    def modifier_baseline(self, inner_header: str | None, modifier_key: str) -> float:
        if inner_header == "modifier":
            return self.location_modifiers.get(modifier_key, 0.0)
        if inner_header is None:
            return self.modifiers.get(modifier_key, 0.0)
        return self.nested_modifiers.get(inner_header, {}).get(modifier_key, 0.0)


@dataclass(frozen=True)
class BuildingTypeData:
    building_types: pl.DataFrame
    warnings: list[str] = field(default_factory=list)
    _by_name: dict[str, BuildingType] = field(default_factory=dict, repr=False)

    def modifier_baseline(
        self,
        name: str,
        inner_header: str | None,
        modifier_key: str,
    ) -> float:
        entry = self._by_name.get(name)
        if entry is None:
            return 0.0
        return entry.modifier_baseline(inner_header, modifier_key)


def load_building_type_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> BuildingTypeData:
    profile_config = resolve_profile(config, profile, load_order_path)
    block_data = load_modifier_block_data(profile_config, relative_dir="building_types")
    rows = [_building_type_from_entry(entry) for entry in block_data._by_name.values()]
    return BuildingTypeData(
        building_types=pl.DataFrame(
            [_building_type_row(row) for row in rows],
            schema=_building_type_schema(),
        ),
        warnings=block_data.warnings,
        _by_name={row.name: row for row in rows},
    )


def _building_type_from_entry(entry: ModifierBlockEntry) -> BuildingType:
    return BuildingType(
        name=entry.name,
        location_modifiers=entry.nested_modifiers.get("modifier", {}),
        modifiers=entry.modifiers,
        nested_modifiers=entry.nested_modifiers,
        data=entry.data,
        source_file=entry.source_file,
        source_line=entry.source_line,
        source_layer=entry.source_layer,
        source_mod=entry.source_mod,
        source_mode=entry.source_mode,
        source_history=entry.source_history,
    )


def _building_type_row(building_type: BuildingType) -> dict[str, Any]:
    return {
        "name": building_type.name,
        "location_modifiers": _json(building_type.location_modifiers),
        "modifiers": _json(building_type.modifiers),
        "nested_modifiers": _json(building_type.nested_modifiers),
        "data": _json(building_type.data),
        "source_file": building_type.source_file,
        "source_line": building_type.source_line,
        "source_layer": building_type.source_layer,
        "source_mod": building_type.source_mod,
        "source_mode": building_type.source_mode,
        "source_history": building_type.source_history,
    }


def _building_type_schema() -> dict[str, Any]:
    return {
        "name": pl.String,
        "location_modifiers": pl.String,
        "modifiers": pl.String,
        "nested_modifiers": pl.String,
        "data": pl.String,
        "source_file": pl.String,
        "source_line": pl.Int64,
        "source_layer": pl.String,
        "source_mod": pl.String,
        "source_mode": pl.String,
        "source_history": pl.String,
    }


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))
