"""Run the Rust savegame engine (`eu5save/`) and assemble its Parquet output into `SavegameTables`.

The engine reads each save once, extracts and derives every save table (locations, markets, goods,
buildings, flows, accounting) and writes Parquet per save. Python adds what needs Python-side state:
the countries table (Polars dtype inference as before), the market population pools, the catalogs
(localized names) and the empty extended tables.

Under WSL, saves on a Windows drive (`/mnt/<drive>/...`) are read by the Windows build of the engine
(`eu5save.exe`), which reads NTFS natively (~6-15x faster than through the WSL file bridge) and keeps
its memory out of the WSL VM. Everywhere else the Linux build runs.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from eu5gameparser.domain.eu5 import Eu5Data
from eu5gameparser.savegame import exporter as ex
from eu5gameparser.savegame.notebook_labels import NotebookLabelResolver
from eu5gameparser.savegame.references import SaveReferenceMaps, merge_country_subject_relationships

ENGINE_DIR = Path(__file__).resolve().parents[3] / "eu5save"
LINUX_BINARY = ENGINE_DIR / "target" / "release" / "eu5save"
WINDOWS_BINARY = ENGINE_DIR / "target" / "x86_64-pc-windows-gnu" / "release" / "eu5save.exe"
ENGINE_TABLES = (
    "metadata",
    "countries_raw",
    "subjects_raw",
    "locations",
    "markets",
    "market_food",
    "market_goods",
    "market_good_bucket_flows",
    "buildings",
    "building_methods",
    "rgo_flows",
    "production_method_good_flows",
    "production_method_population_flows",
    "accounting_checks",
)
# Engine-only tables the dataset stores per snapshot as they are: trade routes (from/to market, good, amount),
# merchant capacity per market and country, the country economy (income, expense, sliders, war exhaustion) and the
# institution spread per location, the town rights (one row per granted right), the industry promotions and the province
# food pools (stock, capacity, monthly change, structural change, base consumption, growth terms).
DATASET_ENGINE_TABLES = (
    "trades",
    "merchants",
    "country_ai",
    "location_institutions",
    "town_rights",
    "industry_promotions",
    "province_food",
)
MAX_SAVES_PER_CALL = 40  # keeps the Windows command line well below its 32k character limit
# Saves the engine parses at once. Each needs ~1 GB on the side that runs the engine (Windows for
# saves on a Windows drive); past ~8 the gain flattens (memory bandwidth). Override: EU5SAVE_JOBS.
DEFAULT_JOBS = int(os.environ.get("EU5SAVE_JOBS", "12"))


class EngineError(RuntimeError):
    pass


def _newest_source_mtime() -> float:
    sources = [
        ENGINE_DIR / "Cargo.toml",
        ENGINE_DIR / "Cargo.lock",
        *(ENGINE_DIR / "src").glob("*.rs"),
    ]
    return max((p.stat().st_mtime for p in sources if p.is_file()), default=0.0)


def _cargo() -> str | None:
    found = shutil.which("cargo")
    if found:
        return found
    candidate = Path.home() / ".cargo" / "bin" / "cargo"
    return str(candidate) if candidate.is_file() else None


def ensure_built(*, windows: bool | None = None) -> None:
    """Build the engine when its sources are newer than the binaries (no-op otherwise or without cargo)."""
    cargo = _cargo()
    if cargo is None or not ENGINE_DIR.is_dir():
        return
    newest = _newest_source_mtime()
    env = {
        **os.environ,
        "PATH": f"{Path(cargo).parent}:{Path.home() / '.local' / 'bin'}:{os.environ.get('PATH', '')}",
    }
    if not LINUX_BINARY.is_file() or LINUX_BINARY.stat().st_mtime < newest:
        subprocess.run(
            [cargo, "build", "--release", "--quiet"], cwd=ENGINE_DIR, env=env, check=True
        )
    want_windows = _in_wsl() if windows is None else windows
    if want_windows and (not WINDOWS_BINARY.is_file() or WINDOWS_BINARY.stat().st_mtime < newest):
        if shutil.which("cargo-zigbuild", path=env["PATH"]):
            subprocess.run(
                [cargo, "zigbuild", "--release", "--quiet", "--target", "x86_64-pc-windows-gnu"],
                cwd=ENGINE_DIR,
                env=env,
                check=True,
            )


@dataclass
class EngineContext:
    """Game data loaded once per run: parser data, hierarchy, catalogs and the engine's game-data JSON."""

    eu5_data: Eu5Data
    hierarchy: dict[str, dict[str, str | None]]
    catalogs: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]
    game_data_path: Path

    @classmethod
    def load(
        cls,
        *,
        profile: str,
        load_order_path: str | Path,
        work_dir: str | Path,
        eu5_data: Eu5Data | None = None,
    ) -> EngineContext:
        from eu5gameparser.domain.eu5 import load_eu5_data
        from eu5gameparser.savegame.hierarchy import load_location_hierarchy

        eu5 = eu5_data or load_eu5_data(profile=profile, load_order_path=load_order_path)
        try:
            hierarchy = load_location_hierarchy(profile=profile, load_order_path=load_order_path)
        except (OSError, KeyError, ValueError):
            hierarchy = {}
        try:
            labels = NotebookLabelResolver.from_profile(
                profile=profile, load_order_path=load_order_path
            )
        except (OSError, KeyError, ValueError):
            labels = NotebookLabelResolver()
        catalogs = (
            ex._goods_catalog(eu5, labels),
            ex._building_catalog(eu5, labels),
            ex._production_method_catalog(eu5, labels),
        )
        game_data = write_game_data(eu5, hierarchy, Path(work_dir) / "game_data.json")
        ensure_built()
        return cls(eu5_data=eu5, hierarchy=hierarchy, catalogs=catalogs, game_data_path=game_data)

    def extract(
        self, saves: Iterable[str | Path], out_dir: str | Path, *, jobs: int = DEFAULT_JOBS
    ) -> list[EngineResult]:
        return run_engine(saves, out_dir, game_data=self.game_data_path, jobs=jobs)

    def assemble(self, result: EngineResult) -> ex.SavegameTables:
        if not result.ok or result.out is None:
            raise EngineError(f"{result.save}: {result.error}")
        return assemble_engine_output(
            result.out, self.eu5_data, catalogs=self.catalogs, save_path=result.save
        )


@dataclass(frozen=True)
class EngineResult:
    save: Path
    ok: bool
    out: Path | None
    date: str | None
    playthrough_id: str | None
    transient: bool
    error: str | None
    seconds: float
    raw: dict[str, Any]


def write_game_data(
    eu5_data: Eu5Data, hierarchy: dict[str, dict[str, str | None]], path: str | Path
) -> Path:
    """The game data the engine's derived tables need, as JSON (rows in parser order)."""

    def rows(frame: pl.DataFrame, columns: list[str]) -> list[dict[str, Any]]:
        present = [c for c in columns if c in frame.columns]
        return frame.select(present).to_dicts()

    payload = {
        "goods": rows(eu5_data.goods, ["name", "category", "method", "default_market_price"]),
        "production_methods": rows(
            eu5_data.building_data.production_methods,
            ["name", "produced", "output", "output_value", "input_goods", "input_amounts"],
        ),
        "buildings": rows(eu5_data.building_data.buildings, ["name", "pop_type"]),
        "hierarchy": hierarchy,
    }
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, allow_nan=False), encoding="utf-8")
    return target


def _in_wsl() -> bool:
    return bool(os.environ.get("WSL_DISTRO_NAME")) or "microsoft" in os.uname().release.lower()


def _windows_drive_path(path: Path) -> bool:
    parts = path.resolve().parts
    return len(parts) > 2 and parts[1] == "mnt" and len(parts[2]) == 1


def _wslpath(path: Path) -> str:
    return subprocess.run(
        ["wslpath", "-w", str(path)], check=True, capture_output=True, text=True
    ).stdout.strip()


def _windows_tools_dir(saves: list[Path]) -> Path:
    override = os.environ.get("EU5SAVE_WINDOWS_DIR")
    if override:
        return Path(override)
    # /mnt/c/Users/<user>/... -> /mnt/c/Users/<user>/AppData/Local/eu5save
    parts = saves[0].resolve().parts
    if len(parts) > 4 and parts[3].lower() == "users":
        return Path(*parts[:5]) / "AppData" / "Local" / "eu5save"
    raise EngineError("cannot place the Windows engine; set EU5SAVE_WINDOWS_DIR")


def _installed_windows_binary(saves: list[Path]) -> Path:
    """Copy the Windows build next to the saves' user profile (a Windows-local path it can start from)."""
    if not WINDOWS_BINARY.is_file():
        raise EngineError(f"Windows engine not built: {WINDOWS_BINARY} (see eu5save/README.md)")
    target = _windows_tools_dir(saves) / "eu5save.exe"
    if not target.is_file() or target.stat().st_mtime < WINDOWS_BINARY.stat().st_mtime:
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(WINDOWS_BINARY, target)
    return target


def engine_command(saves: list[Path]) -> tuple[list[str], bool]:
    """(base command, uses Windows paths)."""
    override = os.environ.get("EU5SAVE_BIN")
    if override:
        return [override], override.lower().endswith(".exe")
    if (
        os.environ.get("EU5SAVE_PLATFORM", "auto") != "linux"
        and _in_wsl()
        and saves
        and all(_windows_drive_path(s) for s in saves)
        and WINDOWS_BINARY.is_file()
    ):
        return [str(_installed_windows_binary(saves))], True
    if not LINUX_BINARY.is_file():
        raise EngineError(
            f"engine not built: {LINUX_BINARY} (cargo build --release in {ENGINE_DIR})"
        )
    return [str(LINUX_BINARY)], False


def run_engine(
    saves: Iterable[str | Path],
    out_dir: str | Path,
    *,
    game_data: str | Path,
    jobs: int = DEFAULT_JOBS,
) -> list[EngineResult]:
    """Extract every save into `out_dir/<save stem>/`; one result per save (failures included), in input order."""
    save_list = [Path(s).resolve() for s in saves]
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    results: list[EngineResult] = []
    for start in range(0, len(save_list), MAX_SAVES_PER_CALL):
        batch = save_list[start : start + MAX_SAVES_PER_CALL]
        command, windows = engine_command(batch)
        convert = _wslpath if windows else str
        args = [
            *command,
            "extract",
            "--out",
            convert(out),
            "--jobs",
            str(max(1, jobs)),
            "--game-data",
            convert(Path(game_data)),
            *[convert(s) for s in batch],
        ]
        completed = subprocess.run(args, capture_output=True, text=True)
        by_name = {s.name: s for s in batch}
        seen: set[str] = set()
        for line in completed.stdout.splitlines():
            if not line.strip().startswith("{"):
                continue
            raw = json.loads(line)
            reported = str(raw.get("save", ""))
            name = reported.replace("\\", "/").rsplit("/", 1)[-1]
            save = by_name.get(name, Path(reported))
            seen.add(name)
            results.append(
                EngineResult(
                    save=save,
                    ok=bool(raw.get("ok")),
                    out=out / save.stem if raw.get("ok") else None,
                    date=raw.get("date"),
                    playthrough_id=raw.get("playthrough_id"),
                    transient=bool(raw.get("transient")),
                    error=raw.get("error"),
                    seconds=float(raw.get("seconds") or 0.0),
                    raw=raw,
                )
            )
        for save in batch:
            if save.name not in seen:
                results.append(
                    EngineResult(
                        save,
                        False,
                        None,
                        None,
                        None,
                        False,
                        f"engine exited {completed.returncode}: {completed.stderr.strip()[-500:]}",
                        0.0,
                        {},
                    )
                )
    order = {save.name: index for index, save in enumerate(save_list)}
    results.sort(key=lambda result: order.get(result.save.name, len(order)))
    return results


def _countries(
    countries_raw: pl.DataFrame, subjects_raw: pl.DataFrame
) -> dict[int, dict[str, Any]]:
    countries: dict[int, dict[str, Any]] = {}
    for row in countries_raw.iter_rows(named=True):
        countries[row.pop("country_id")] = row
    relationships = {
        row["subject_id"]: {
            "overlord_country_id": row["overlord_country_id"],
            "subject_type": row["subject_type"],
        }
        for row in subjects_raw.iter_rows(named=True)
    }
    merge_country_subject_relationships(countries, relationships)
    return countries


def _cultures(base: Path, fallback: pl.DataFrame) -> pl.DataFrame:
    """culture_manager: culture_id, culture, language (the culture's language or dialect key)."""
    path = base / "cultures.parquet"
    return pl.read_parquet(path) if path.exists() else fallback


def _pops(base: Path, locations: pl.DataFrame, fallback: pl.DataFrame) -> pl.DataFrame:
    """One row per pop (engine table `pops`) with the location slug and culture key."""
    path = base / "pops.parquet"
    if not path.exists():
        return fallback
    pops = pl.read_parquet(path).join(
        locations.select("location_id", pl.col("slug").alias("location_slug")), on="location_id", how="left")
    cultures = _cultures(base, pl.DataFrame())
    if not cultures.is_empty():
        pops = pops.join(cultures.select("culture_id", "culture"), on="culture_id", how="left")
    religions = _religions(base, pl.DataFrame())
    if not religions.is_empty():
        pops = pops.join(religions.select("religion_id", "religion"), on="religion_id", how="left")
    return pops


def _religions(base: Path, fallback: pl.DataFrame) -> pl.DataFrame:
    """religion_manager: religion_id, religion (definition key), group."""
    path = base / "religions.parquet"
    return pl.read_parquet(path) if path.exists() else fallback


def assemble_engine_output(
    out_dir: str | Path,
    eu5_data: Eu5Data,
    *,
    labels: NotebookLabelResolver | None = None,
    catalogs: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame] | None = None,
    save_path: str | Path | None = None,
) -> ex.SavegameTables:
    """`SavegameTables` from one save's engine output directory."""
    base = Path(out_dir)
    t = {name: pl.read_parquet(base / f"{name}.parquet") for name in ENGINE_TABLES}
    countries = _countries(t["countries_raw"], t["subjects_raw"])
    extended = ex._reference_extended_tables(SaveReferenceMaps(countries=countries))
    extended["countries"] = ex._with_country_subject_metadata(extended["countries"], countries)
    metadata = t["metadata"]
    if save_path is not None:
        metadata = metadata.with_columns(pl.lit(str(save_path)).alias("path"))
    market_goods = t["market_goods"]
    categories = sorted(
        c for c in market_goods.columns if c.startswith(("supplied_", "demanded_", "taken_"))
    )
    if catalogs is None:
        labels = labels or NotebookLabelResolver()
        catalogs = (
            ex._goods_catalog(eu5_data, labels),
            ex._building_catalog(eu5_data, labels),
            ex._production_method_catalog(eu5_data, labels),
        )
    cast = lambda frame, schema: frame.select(list(schema)).cast(schema)  # noqa: E731
    locations = cast(t["locations"], ex._locations_schema())
    markets = cast(t["markets"], ex._markets_schema())
    population_flows = cast(t["production_method_population_flows"], ex._population_flow_schema())
    return ex.SavegameTables(
        save_metadata=cast(metadata, ex._metadata_schema()),
        markets=markets,
        market_food=cast(t["market_food"], ex._market_food_schema()),
        market_goods=cast(market_goods, ex._market_goods_schema(categories)),
        market_good_bucket_flows=cast(t["market_good_bucket_flows"], ex._bucket_flow_schema()),
        locations=locations,
        buildings=cast(t["buildings"], ex._buildings_schema()),
        building_methods=cast(t["building_methods"], ex._building_methods_schema()),
        rgo_flows=cast(t["rgo_flows"], ex._rgo_flow_schema()),
        production_method_good_flows=cast(t["production_method_good_flows"], ex._flow_schema()),
        production_method_population_flows=population_flows,
        market_population_pools=ex._market_population_pool_table(
            markets, locations, population_flows
        ),
        accounting_checks=cast(t["accounting_checks"], ex._accounting_schema()),
        countries=extended["countries"],
        population=_pops(base, locations, extended["population"]),
        provinces=extended["provinces"],
        cultures=_cultures(base, extended["cultures"]),
        religions=_religions(base, extended["religions"]),
        estates=extended["estates"],
        loans=extended["loans"],
        characters=extended["characters"],
        dynasties=extended["dynasties"],
        goods_catalog=catalogs[0],
        building_catalog=catalogs[1],
        production_method_catalog=catalogs[2],
        engine_extras=engine_extra_tables(base),
    )


def engine_extra_tables(out_dir: str | Path) -> dict[str, pl.DataFrame]:
    """The DATASET_ENGINE_TABLES one save's engine output has (older engine builds lack some)."""
    base = Path(out_dir)
    return {
        name: pl.read_parquet(base / f"{name}.parquet")
        for name in DATASET_ENGINE_TABLES
        if (base / f"{name}.parquet").is_file()
    }
