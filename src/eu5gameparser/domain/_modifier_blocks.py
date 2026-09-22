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
class ModifierBlockEntry:
    name: str
    modifiers: dict[str, float]
    nested_modifiers: dict[str, dict[str, float]]
    data: dict[str, Any]
    source_file: str
    source_line: int
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: str

    def modifier_baseline(
        self,
        inner_header: str | None,
        modifier_key: str,
    ) -> float:
        if inner_header is None:
            return self.modifiers.get(modifier_key, 0.0)
        return self.nested_modifiers.get(inner_header, {}).get(modifier_key, 0.0)


@dataclass(frozen=True)
class ModifierBlockData:
    entries: pl.DataFrame
    warnings: list[str] = field(default_factory=list)
    _by_name: dict[str, ModifierBlockEntry] = field(default_factory=dict, repr=False)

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


def resolve_profile(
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


def load_modifier_block_data(
    profile: DataProfile,
    *,
    relative_dir: str,
    scope: str = "in_game",
) -> ModifierBlockData:
    directory = load_merged_directory(profile, relative_dir, scope=scope)
    entries = [_entry_from_merged(entry) for entry in directory.entries]
    return ModifierBlockData(
        entries=pl.DataFrame(
            [_entry_row(entry) for entry in entries],
            schema=_entry_schema(),
        ),
        warnings=directory.warnings,
        _by_name={entry.name: entry for entry in entries},
    )


def _entry_from_merged(entry: MergedEntry) -> ModifierBlockEntry:
    block = entry.value
    modifiers, nested_modifiers = _extract_modifiers(block)
    return ModifierBlockEntry(
        name=entry.key,
        modifiers=modifiers,
        nested_modifiers=nested_modifiers,
        data=_to_python(block),
        source_file=entry.source_file,
        source_line=entry.source_line,
        source_layer=entry.source_layer,
        source_mod=entry.source_mod,
        source_mode=entry.source_mode,
        source_history=entry.source_history_json(),
    )


def _extract_modifiers(
    block: CList,
) -> tuple[dict[str, float], dict[str, dict[str, float]]]:
    modifiers: dict[str, float] = {}
    nested_modifiers: dict[str, dict[str, float]] = {}
    for entry in block.entries:
        scalar = _scalar(entry.value)
        if _is_number(scalar):
            modifiers[entry.key] = modifiers.get(entry.key, 0.0) + float(scalar)
            continue
        if isinstance(entry.value, CList):
            nested: dict[str, float] = {}
            for inner in entry.value.entries:
                inner_scalar = _scalar(inner.value)
                if _is_number(inner_scalar):
                    nested[inner.key] = nested.get(inner.key, 0.0) + float(inner_scalar)
            if nested:
                existing = nested_modifiers.get(entry.key, {})
                nested_modifiers[entry.key] = {
                    key: existing.get(key, 0.0) + value for key, value in nested.items()
                }
    return modifiers, nested_modifiers


def _entry_row(entry: ModifierBlockEntry) -> dict[str, Any]:
    return {
        "name": entry.name,
        "modifiers": _json(entry.modifiers),
        "nested_modifiers": _json(entry.nested_modifiers),
        "data": _json(entry.data),
        "source_file": entry.source_file,
        "source_line": entry.source_line,
        "source_layer": entry.source_layer,
        "source_mod": entry.source_mod,
        "source_mode": entry.source_mode,
        "source_history": entry.source_history,
    }


def _entry_schema() -> dict[str, Any]:
    return {
        "name": pl.String,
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


def _scalar(value: Value | None) -> Scalar | None:
    if isinstance(value, CList):
        return None
    return value


def _is_number(value: Scalar | None) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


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
