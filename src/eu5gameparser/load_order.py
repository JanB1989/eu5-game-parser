from __future__ import annotations

import json
import os
import re
import tomllib
import warnings
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

from eu5gameparser.clausewitz.parser import parse_file
from eu5gameparser.clausewitz.syntax import CEntry, CList, SourceLocation, Value
from eu5gameparser.config import DEFAULT_GAME_ROOT
from eu5gameparser.scanner import iter_text_files

DEFAULT_LOAD_ORDER_PATH = Path("eu5_load_order.toml")
VANILLA_COMMON_RELATIVE = Path("game") / "in_game" / "common"
MOD_COMMON_RELATIVE = Path("in_game") / "common"
COMMON_RELATIVES = {
    "in_game": (VANILLA_COMMON_RELATIVE, MOD_COMMON_RELATIVE),
    "main_menu": (
        Path("game") / "main_menu" / "common",
        Path("main_menu") / "common",
    ),
    "loading_screen": (
        Path("game") / "loading_screen" / "common",
        Path("loading_screen") / "common",
    ),
}
REPEATABLE_INJECT_KEYS = {"unique_production_methods", "obsolete"}
DLC_RELATIVE = Path("game") / "dlc"


def dlc_roots(vanilla_root: Path) -> tuple[Path, ...]:
    """The install's DLC folders (``game/dlc/<folder>``) in load order (sorted by name).

    The game mounts each DLC folder like an extra game folder after ``game/`` and before any mod: its
    ``in_game``/``main_menu``/``loading_screen`` files join vanilla's, and a DLC file with the same relative path
    replaces vanilla's file. DLC content gates itself (``has_dlc``), so every folder on disk is read.
    """
    folder = Path(vanilla_root) / DLC_RELATIVE
    if not folder.is_dir():
        return ()
    return tuple(sorted((path for path in folder.iterdir() if path.is_dir()), key=lambda path: path.name))


@dataclass(frozen=True)
class SourceRecord:
    layer_id: str
    layer_name: str
    mod_name: str | None
    mode: str
    file: str
    line: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "layer_name": self.layer_name,
            "mod_name": self.mod_name,
            "mode": self.mode,
            "file": self.file,
            "line": self.line,
        }


@dataclass(frozen=True)
class GameLayer:
    id: str
    name: str
    root: Path
    kind: str

    @property
    def common_dir(self) -> Path:
        return self.common_dir_for("in_game")

    def common_dir_for(self, scope: str = "in_game") -> Path:
        if scope not in COMMON_RELATIVES:
            raise ValueError(f"Unsupported common data scope {scope!r}")
        vanilla_relative, mod_relative = COMMON_RELATIVES[scope]
        relative = vanilla_relative if self.kind == "vanilla" else mod_relative
        return self.root / relative

    def common_dirs_for(self, scope: str = "in_game") -> tuple[Path, ...]:
        """Every folder this layer loads for ``scope``: vanilla's ``game/`` folder, then each DLC folder's."""
        base = self.common_dir_for(scope)
        if self.kind != "vanilla":
            return (base,)
        mod_relative = COMMON_RELATIVES[scope][1]
        return (base, *(dlc / mod_relative for dlc in dlc_roots(self.root)))


@dataclass(frozen=True)
class DataProfile:
    name: str
    layers: tuple[GameLayer, ...]


@dataclass(frozen=True)
class LoadOrderConfig:
    vanilla_root: Path
    mods: dict[str, GameLayer]
    profiles: dict[str, tuple[str, ...]]

    @classmethod
    def load(cls, path: str | Path = DEFAULT_LOAD_ORDER_PATH) -> LoadOrderConfig:
        config_path = _resolve_load_order_path(Path(path))
        data = read_load_order(config_path)
        base_dir = config_path.resolve().parent
        vanilla_root = _config_path(
            base_dir,
            data.get("paths", {}).get("vanilla_root", DEFAULT_GAME_ROOT),
        )
        mods: dict[str, GameLayer] = {}
        for mod in data.get("mods", []):
            mod_id = str(mod["id"])
            mods[mod_id] = GameLayer(
                id=mod_id,
                name=str(mod.get("name") or mod_id),
                root=_config_path(base_dir, mod["root"]),
                kind="mod",
            )
        profiles = {
            str(name): tuple(str(layer_id) for layer_id in layer_ids)
            for name, layer_ids in data.get("profiles", {}).items()
        }
        return cls(vanilla_root=vanilla_root, mods=mods, profiles=profiles)

    def profile(self, name: str = "merged_default") -> DataProfile:
        layer_ids = self.profiles.get(name)
        if layer_ids is None:
            raise KeyError(f"Unknown data profile {name!r}")
        layers = tuple(self.layer(layer_id) for layer_id in layer_ids)
        return DataProfile(name=name, layers=layers)

    def layer(self, layer_id: str) -> GameLayer:
        if layer_id == "vanilla":
            return GameLayer(
                id="vanilla",
                name="Vanilla",
                root=self.vanilla_root,
                kind="vanilla",
            )
        try:
            return self.mods[layer_id]
        except KeyError as exc:
            raise KeyError(f"Unknown data layer {layer_id!r}") from exc


@dataclass(frozen=True)
class MergedEntry:
    key: str
    value: Value
    location: SourceLocation
    source_layer: str
    source_mod: str | None
    source_mode: str
    source_history: tuple[SourceRecord, ...] = field(default_factory=tuple)

    @property
    def source_file(self) -> str:
        return str(self.location.path or "")

    @property
    def source_line(self) -> int:
        return self.location.line

    def source_history_json(self) -> str:
        return json.dumps(
            [record.to_dict() for record in self.source_history],
            sort_keys=True,
            separators=(",", ":"),
        )


@dataclass(frozen=True)
class MergedDirectory:
    entries: list[MergedEntry]
    warnings: list[str] = field(default_factory=list)


def load_profile(
    profile: str = "merged_default",
    load_order_path: str | Path = DEFAULT_LOAD_ORDER_PATH,
) -> DataProfile:
    return LoadOrderConfig.load(load_order_path).profile(profile)


def read_load_order(path: str | Path = DEFAULT_LOAD_ORDER_PATH) -> dict[str, Any]:
    """The load-order TOML with its machine-local override applied.

    A git-ignored sibling ``<stem>.local.toml`` may replace ``[paths]`` entries, typically ``vanilla_root``
    pointing at a copy of the game on a fast local disk. When that file also has a ``[vanilla_mirror]``
    section (``steam_manifest`` and the ``buildid`` the copy was made from) and the installed game's build
    has changed since, the copy is ignored with a warning, so stale game data is never read silently.
    """
    config_path = _resolve_load_order_path(Path(path))
    data = tomllib.loads(config_path.read_text(encoding="utf-8"))
    local_path = local_load_order_path(config_path)
    if local_path.is_file():
        local = tomllib.loads(local_path.read_text(encoding="utf-8"))
        paths = dict(local.get("paths") or {})
        mirror = local.get("vanilla_mirror")
        if "vanilla_root" in paths and isinstance(mirror, dict):
            installed = _steam_build_id(str(mirror.get("steam_manifest") or ""))
            if installed != str(mirror.get("buildid")):
                warnings.warn(
                    f"{local_path}: the local game copy is from build {mirror.get('buildid')}, the installed game "
                    f"is build {installed}; reading the game install instead. Refresh the copy.",
                    stacklevel=2,
                )
                paths.pop("vanilla_root")
        data["paths"] = {**(data.get("paths") or {}), **paths}
    return data


def local_load_order_path(config_path: Path) -> Path:
    return config_path.with_name(f"{config_path.stem}.local.toml")


@lru_cache(maxsize=8)
def _steam_build_id(manifest: str) -> str | None:
    try:
        text = _host_path(Path(manifest)).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    match = re.search(r'"buildid"\s+"(\d+)"', text)
    return match.group(1) if match else None


def _resolve_load_order_path(path: Path) -> Path:
    path = _host_path(path)
    if path.is_absolute() or path.exists():
        return path
    for base in (Path.cwd(), *Path.cwd().parents):
        candidate = base / path
        if candidate.exists():
            return candidate
    package_root = Path(__file__).resolve().parents[2]
    candidate = package_root / path
    if candidate.exists():
        return candidate
    return path


def _config_path(base_dir: Path, raw: str | Path) -> Path:
    path = _host_path(Path(raw))
    if path.is_absolute():
        return path
    return base_dir / path


def _host_path(path: Path) -> Path:
    path_text = str(path)
    match = re.match(r"^([A-Za-z]):[\\/](.*)$", path_text)
    if not match:
        return path
    if os.name == "nt":
        return path
    drive = match.group(1).lower()
    remainder = match.group(2).replace("\\", "/")
    return Path("/mnt") / drive / remainder


def load_merged_directory(
    profile: DataProfile,
    relative_dir: str | Path,
    *,
    scope: str = "in_game",
    include_scalars: bool = False,
) -> MergedDirectory:
    """Merge one database folder over the profile's layers the way the engine does.

    The engine ignores an INJECT/TRY_INJECT/INJECT_OR_CREATE into a block that a REPLACE, a TRY_REPLACE or a
    REPLACE_OR_CREATE of an existing object rewrote (verified in game 2026-09-21/23: the river_flowing_through_N
    injects of Prosper or Perish never applied once its TRY_REPLACE existed), so such an inject is dropped with a
    warning. An inject before the replace is overwritten by it anyway.
    """
    relative = Path(relative_dir)
    effective: dict[str, MergedEntry] = {}
    replaced: dict[str, SourceRecord] = {}
    file_objects: dict[Path, set[str]] = {}
    warnings: list[str] = []

    for layer in profile.layers:
        roots = [common / relative for common in layer.common_dirs_for(scope)]
        for relative_file, file in _effective_files_for_layer(roots):
            for key in file_objects.get(relative_file, set()):
                effective.pop(key, None)
                replaced.pop(key, None)
            file_objects[relative_file] = set()
            for parsed_entry in parse_file(file).entries:
                if not include_scalars and not isinstance(parsed_entry.value, CList):
                    continue
                mode, key = _entry_mode(parsed_entry.key)
                source = _source_record(layer, mode, parsed_entry)
                existing = effective.get(key)

                if mode in {"CREATE", "REPLACE", "REPLACE_OR_CREATE"}:
                    if mode == "REPLACE" and existing is None:
                        warnings.append(_missing_warning(mode, key, parsed_entry, layer))
                    effective[key] = _merged_entry(key, parsed_entry, layer, mode, (source,))
                    file_objects[relative_file].add(key)
                    if mode == "REPLACE" or (mode == "REPLACE_OR_CREATE" and existing is not None):
                        replaced[key] = source
                    else:
                        replaced.pop(key, None)
                elif mode == "TRY_REPLACE":
                    if existing is not None:
                        effective[key] = _merged_entry(
                            key,
                            parsed_entry,
                            layer,
                            mode,
                            (*existing.source_history, source),
                        )
                        file_objects[relative_file].add(key)
                        replaced[key] = source
                elif mode in {"INJECT", "TRY_INJECT", "INJECT_OR_CREATE"}:
                    if key in replaced:
                        warnings.append(_replaced_inject_warning(mode, key, parsed_entry, replaced[key]))
                        continue
                    if existing is None:
                        if mode == "INJECT":
                            warnings.append(_missing_warning(mode, key, parsed_entry, layer))
                        if mode == "INJECT_OR_CREATE":
                            effective[key] = _merged_entry(
                                key, parsed_entry, layer, mode, (source,)
                            )
                            file_objects[relative_file].add(key)
                        continue
                    effective[key] = MergedEntry(
                        key=key,
                        value=_inject_lists(existing.value, parsed_entry.value),
                        location=parsed_entry.location,
                        source_layer=layer.id,
                        source_mod=None if layer.kind == "vanilla" else layer.name,
                        source_mode=mode,
                        source_history=(*existing.source_history, source),
                    )
                    file_objects[relative_file].add(key)
                else:
                    warnings.append(f"Unsupported database entry mode {mode!r} for {key}")

    return MergedDirectory(entries=list(effective.values()), warnings=warnings)


def _effective_files_for_layer(roots: Path | list[Path] | tuple[Path, ...]) -> list[tuple[Path, Path]]:
    """(relative path, file) of a layer's folders in load order: one sorted list over all its roots, a later root's
    file replacing an earlier one with the same relative path (vanilla and its DLC folders load like that)."""
    by_relative_path: dict[Path, Path] = {}
    for root in [roots] if isinstance(roots, Path) else roots:
        for path in iter_text_files(root):
            by_relative_path[path.relative_to(root)] = path
    return [
        (key, by_relative_path[key])
        for key in sorted(by_relative_path, key=lambda item: item.as_posix())
    ]


def _entry_mode(raw_key: str) -> tuple[str, str]:
    if ":" not in raw_key:
        return "CREATE", raw_key
    prefix, key = raw_key.split(":", 1)
    mode = prefix.strip().upper()
    return mode, key


def _source_record(layer: GameLayer, mode: str, entry: CEntry) -> SourceRecord:
    return SourceRecord(
        layer_id=layer.id,
        layer_name=layer.name,
        mod_name=None if layer.kind == "vanilla" else layer.name,
        mode=mode,
        file=str(entry.location.path or ""),
        line=entry.location.line,
    )


def _merged_entry(
    key: str,
    parsed_entry: CEntry,
    layer: GameLayer,
    mode: str,
    history: tuple[SourceRecord, ...],
) -> MergedEntry:
    return MergedEntry(
        key=key,
        value=parsed_entry.value,
        location=parsed_entry.location,
        source_layer=layer.id,
        source_mod=None if layer.kind == "vanilla" else layer.name,
        source_mode=mode,
        source_history=history,
    )


def _inject_lists(base: CList, patch: CList) -> CList:
    entries = list(base.entries)
    items = [*base.items, *patch.items]
    for patch_entry in patch.entries:
        if patch_entry.key in REPEATABLE_INJECT_KEYS:
            entries.append(patch_entry)
            continue
        match_index = _last_entry_index(entries, patch_entry.key)
        if (
            match_index is not None
            and isinstance(entries[match_index].value, CList)
            and isinstance(patch_entry.value, CList)
        ):
            existing = entries[match_index]
            entries[match_index] = CEntry(
                key=existing.key,
                op=patch_entry.op,
                value=_inject_lists(existing.value, patch_entry.value),
                location=patch_entry.location,
            )
        else:
            entries.append(patch_entry)
    return CList(entries=entries, items=items)


def _last_entry_index(entries: list[CEntry], key: str) -> int | None:
    for index in range(len(entries) - 1, -1, -1):
        if entries[index].key == key:
            return index
    return None


def _replaced_inject_warning(mode: str, key: str, entry: CEntry, replace: SourceRecord) -> str:
    return (
        f"{mode}:{key} in {entry.location.path}:{entry.location.line} is ignored: "
        f"{replace.mode}:{key} in {replace.file}:{replace.line} replaced the block "
        "(the engine ignores an inject into a replaced block)"
    )


def _missing_warning(mode: str, key: str, entry: CEntry, layer: GameLayer) -> str:
    return (
        f"{mode}:{key} in {entry.location.path}:{entry.location.line} "
        f"has no existing object in layer {layer.id}"
    )
