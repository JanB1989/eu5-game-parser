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
class Topography:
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
        if inner_header == "location_modifier":
            return self.location_modifiers.get(modifier_key, 0.0)
        if inner_header is None:
            return self.modifiers.get(modifier_key, 0.0)
        return self.nested_modifiers.get(inner_header, {}).get(modifier_key, 0.0)


@dataclass(frozen=True)
class TopographyData:
    topography: pl.DataFrame
    warnings: list[str] = field(default_factory=list)
    _by_name: dict[str, Topography] = field(default_factory=dict, repr=False)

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


def load_topography_data(
    config: ParserConfig | None = None,
    *,
    profile: str | DataProfile | None = None,
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> TopographyData:
    profile_config = resolve_profile(config, profile, load_order_path)
    block_data = load_modifier_block_data(profile_config, relative_dir="topography")
    rows = [_topography_from_entry(entry) for entry in block_data._by_name.values()]
    return TopographyData(
        topography=pl.DataFrame(
            [_topography_row(row) for row in rows],
            schema=_topography_schema(),
        ),
        warnings=block_data.warnings,
        _by_name={row.name: row for row in rows},
    )


def _topography_from_entry(entry: ModifierBlockEntry) -> Topography:
    return Topography(
        name=entry.name,
        location_modifiers=entry.nested_modifiers.get("location_modifier", {}),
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


def _topography_row(topography: Topography) -> dict[str, Any]:
    return {
        "name": topography.name,
        "location_modifiers": _json(topography.location_modifiers),
        "modifiers": _json(topography.modifiers),
        "nested_modifiers": _json(topography.nested_modifiers),
        "data": _json(topography.data),
        "source_file": topography.source_file,
        "source_line": topography.source_line,
        "source_layer": topography.source_layer,
        "source_mod": topography.source_mod,
        "source_mode": topography.source_mode,
        "source_history": topography.source_history,
    }


def _topography_schema() -> dict[str, Any]:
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
