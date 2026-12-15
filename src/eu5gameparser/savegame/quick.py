"""Quick questions about a save: cached engine tables + one Polars expression.

    uv run eu5q 'buildings.filter(pl.col("building_type") == "victualling_yard").group_by("super_region").len()'
    uv run eu5q --save pp_mkt_m24 'pops.group_by("religion").agg(pl.col("size").sum()).sort("size")'
    uv run eu5q --tables                       # table names and columns

Run it from the constructor (or pass --load-order). The save defaults to the newest file in the save folder; --save
takes a name or a path. The engine's tables for a save are cached under ~/.cache/eu5save/quick/ (keyed by size,
mtime and the engine source time), the parsed game data under ~/.cache/eu5save/game_data/ (keyed by the load order
and the newest file in each mod folder), so the first question on a save takes about 2 s and every further one well under a second.

Tables (engine names; see eu5save/README.md and SAVE_SCHEMA.tsv): locations (with area/region/super_region),
buildings (+ location hierarchy), markets, market_goods, market_food, rgo_flows, pops (+ location, culture,
religion names), cultures, religions, languages, roads, location_variables, countries_raw, subjects_raw, provinces_raw,
province_food, province_variables, country_ai, country_tariffs, country_advances, country_government, location_state (+ winter), location_war, location_institutions, town_rights, industry_promotions, subunits, explorations, colonies, expeditions, explorers, location_pop_changes, timed_modifiers, disasters, works_of_art, trades, merchants, ...
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

import polars as pl

from eu5gameparser.load_order import read_load_order

SAVES = Path("/mnt/c/Users/Anwender/Documents/Paradox Interactive/Europa Universalis V/save games")
CACHE = Path(os.environ.get("EU5SAVE_QUICK_CACHE", Path.home() / ".cache" / "eu5save"))


def _save_path(save: str | None) -> Path:
    if save is None:
        return max(SAVES.glob("*.eu5"), key=lambda p: p.stat().st_mtime)
    path = Path(save)
    if path.exists():
        return path
    path = SAVES / (save if save.endswith(".eu5") else f"{save}.eu5")
    if not path.exists():
        raise SystemExit(f"no save {save!r} (looked for {path})")
    return path


def _newest_mtime(root: Path) -> float:
    newest = 0.0
    for folder, _, files in os.walk(root):
        for name in files:
            try:
                newest = max(newest, os.stat(os.path.join(folder, name)).st_mtime)
            except OSError:
                pass
    return newest


def _game_data(profile: str, load_order: Path) -> Path:
    """game_data.json for the engine, rebuilt only when the load order or a mod file changed."""
    order = read_load_order(load_order)
    key = [profile, json.dumps(order.get("paths", {}), sort_keys=True, default=str)]
    for mod in order.get("mods", []):
        root = Path(mod.get("root", ""))
        root = root if root.is_absolute() else load_order.parent / root
        key.append(f"{root}:{_newest_mtime(root)}")
    digest = hashlib.sha1("|".join(key).encode()).hexdigest()[:16]
    path = CACHE / "game_data" / f"{profile}_{digest}.json"
    if not path.exists():
        from eu5gameparser.domain.eu5 import load_eu5_data
        from eu5gameparser.savegame.engine import write_game_data
        from eu5gameparser.savegame.hierarchy import load_location_hierarchy

        path.parent.mkdir(parents=True, exist_ok=True)
        eu5 = load_eu5_data(profile=profile, load_order_path=load_order)
        hierarchy = load_location_hierarchy(profile=profile, load_order_path=load_order)
        write_game_data(eu5, hierarchy, path)
    return path


class Tables:
    """Engine tables of one save as attributes (lazy parquet reads), plus `pops` with names joined."""

    def __init__(self, folder: Path, save: Path):
        self.folder, self.save = folder, save
        self._cache: dict[str, pl.DataFrame] = {}

    def names(self) -> list[str]:
        return sorted(p.stem for p in self.folder.glob("*.parquet"))

    def __getattr__(self, name: str) -> pl.DataFrame:
        if name.startswith("_"):
            raise AttributeError(name)
        if name not in self._cache:
            self._cache[name] = self._pops() if name == "pops" else self._read(name)
        return self._cache[name]

    def _read(self, name: str) -> pl.DataFrame:
        path = self.folder / f"{name}.parquet"
        if not path.exists():
            raise AttributeError(f"no table {name!r}; tables: {', '.join(self.names())}")
        frame = pl.read_parquet(path)
        if name == "buildings" and "location_id" in frame.columns:
            loc = self._read("locations").select("location_id", "slug", "country_tag", "province_slug", "area",
                                                 "region", "macro_region", "super_region")
            frame = frame.join(loc, on="location_id", how="left")
        return frame

    def _pops(self) -> pl.DataFrame:
        pops = self._read("pops").join(
            self._read("locations").select("location_id", "slug", "country_tag", "area", "region", "super_region"),
            on="location_id", how="left")
        for table, key, name in (("cultures", "culture_id", "culture"), ("religions", "religion_id", "religion")):
            if (self.folder / f"{table}.parquet").exists():
                pops = pops.join(self._read(table).select(key, name), on=key, how="left")
        return pops


def load(save: str | Path | None = None, *, profile: str = "constructor",
         load_order: str | Path = "constructor.load_order.toml") -> Tables:
    path = _save_path(None if save is None else str(save))
    stat = path.stat()
    from eu5gameparser.savegame.engine import _newest_source_mtime

    # the engine version is part of the key: a changed engine (new tables or columns) re-extracts the save
    engine = int(_newest_source_mtime())
    folder = CACHE / "quick" / f"{path.stem}-{stat.st_size}-{stat.st_mtime_ns}-e{engine}"
    if not (folder / "locations.parquet").exists():
        from eu5gameparser.savegame.engine import ensure_built, run_engine

        ensure_built()

        game_data = _game_data(profile, Path(load_order).resolve())
        work = Path(tempfile.mkdtemp(prefix="eu5q_", dir=CACHE))
        result = run_engine([path], work, game_data=game_data, jobs=1)[0]
        if not result.ok:
            raise SystemExit(f"{path.name}: {result.error}")
        folder.parent.mkdir(parents=True, exist_ok=True)
        shutil.rmtree(folder, ignore_errors=True)
        shutil.move(str(result.out), folder)
        shutil.rmtree(work, ignore_errors=True)
        for old in folder.parent.glob(f"{path.stem}-*"):      # keep one cached state per save name
            if old != folder:
                shutil.rmtree(old, ignore_errors=True)
    return Tables(folder, path)


def main() -> None:
    ap = argparse.ArgumentParser(description="Quick Polars questions on a save (cached engine tables).")
    ap.add_argument("expr", nargs="?", help="Polars expression; tables are names (locations, buildings, pops, ...)")
    ap.add_argument("--save", help="save name or path (default: newest)")
    ap.add_argument("--profile", default="constructor")
    ap.add_argument("--load-order", default="constructor.load_order.toml")
    ap.add_argument("--tables", action="store_true", help="list tables and columns")
    ap.add_argument("--rows", type=int, default=40)
    args = ap.parse_args()
    t = load(args.save, profile=args.profile, load_order=args.load_order)
    date = pl.read_parquet(t.folder / "metadata.parquet")["date"][0] if (t.folder / "metadata.parquet").exists() else "?"
    print(f"# {t.save.name} ({date})", file=sys.stderr)
    if args.tables or not args.expr:
        for name in t.names():
            print(f"{name}: {', '.join(pl.read_parquet_schema(t.folder / f'{name}.parquet'))}")
        return
    pl.Config.set_tbl_rows(args.rows)
    pl.Config.set_tbl_cols(30)
    pl.Config.set_tbl_width_chars(200)
    scope = {"pl": pl, "t": t}
    used = set(re.findall(r"\b([a-z_]+)\b", args.expr))
    scope.update({name: getattr(t, name) for name in set(t.names() + ["pops"]) & used})
    print(eval(args.expr, scope))


if __name__ == "__main__":
    main()
