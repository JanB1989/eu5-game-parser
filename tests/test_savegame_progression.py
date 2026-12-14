# ruff: noqa: E501

import os
import shutil
import time
from pathlib import Path

import polars as pl
from typer.testing import CliRunner

import eu5gameparser.cli as cli_module
import eu5gameparser.savegame.dataset as dataset_module
from eu5gameparser.cli import app
from eu5gameparser.domain.eu5 import load_eu5_data
from eu5gameparser.savegame import (
    SavegameDataset,
    ingest_savegame_dataset,
    load_savegame_tables,
    parse_ingame_date,
    playthrough_id_from_path,
    scan_for_work,
    watch_savegame_dataset,
    write_savegame_progression_html,
)
from eu5gameparser.savegame.dataset import IngestResult
from eu5gameparser.savegame.hierarchy import load_location_hierarchy

FIXTURE_ROOT = Path(__file__).parent / "fixtures" / "eu5"
SAVE_FIXTURE = Path(__file__).parent / "fixtures" / "savegames" / "minimal_text_save.eu5"


def test_playthrough_id_from_autosave_and_manual_names() -> None:
    assert (
        playthrough_id_from_path("autosave_63a1e8ba-d746-47ff-8fc7-7c0c089e54c2_6.eu5")
        == "63a1e8ba_d746_47ff_8fc7_7c0c089e54c2"
    )
    assert playthrough_id_from_path("SP Observer 1482.eu5") == "SP_Observer_1482"


def test_reloaded_autosave_starts_a_branch_with_the_parent_history(tmp_path: Path) -> None:
    dataset = SavegameDataset(tmp_path / "dataset")
    pid = "aaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee"
    save = Path("autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.eu5")

    def snapshot(playthrough: str, sid: str, date_sort: int, mtime_ns: int) -> dict:
        folder = dataset.tables_root / "locations" / f"playthrough_id={playthrough}"
        folder.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"location_id": [1], "snapshot_id": [sid], "playthrough_id": [playthrough]}).write_parquet(
            folder / f"{sid}.parquet"
        )
        return {"snapshot_id": sid, "playthrough_id": playthrough, "date_sort": date_sort, "mtime_ns": mtime_ns}

    dataset.write_manifest(
        [snapshot(pid, f"{y}_04_01_x", y * 10000 + 401, i) for i, y in enumerate((1427, 1432, 1437, 1442), 1)]
    )
    line = dataset_module._line_playthrough_id
    # the original game goes on: later date, later file time
    assert line(dataset, save, 14470401, 5) == pid
    # 1432 reloaded: its first autosave (1437) is older in game time than the newest save written before it
    branch = line(dataset, save, 14370401, 10)
    assert branch == f"{pid}_r1432_04_01"
    copies = dataset.snapshots(branch)
    assert copies["date_sort"].to_list() == [14270401, 14320401]
    assert copies["branch_of"].to_list() == [pid, pid]
    copied = pl.read_parquet(dataset.tables_root / "locations" / f"playthrough_id={branch}" / "1432_04_01_x_r1432_04_01.parquet")
    assert copied["playthrough_id"].to_list() == [branch]
    assert copied["snapshot_id"].to_list() == ["1432_04_01_x_r1432_04_01"]
    dataset.write_manifest([{"snapshot_id": "1437_04_01_y", "playthrough_id": branch, "date_sort": 14370401, "mtime_ns": 10}])
    # the branch's next autosave continues the branch
    assert line(dataset, save, 14420401, 11) == branch
    # manual saves never branch
    assert line(dataset, Path("pp_test.eu5"), 13370401, 12) == "pp_test"


def test_parse_ingame_date() -> None:
    assert parse_ingame_date("1346.3.1") == (1346, 3, 1)
    assert parse_ingame_date("not-a-date") == (None, None, None)


def test_scan_for_work_dedupes_processed_state(tmp_path: Path) -> None:
    save_dir = tmp_path / "saves"
    save_dir.mkdir()
    save = save_dir / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.eu5"
    save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    now = time.time() - 20
    os.utime(save, (now, now))

    work, skipped = scan_for_work(tmp_path / "dataset", save_dir=save_dir, min_file_age_seconds=0)

    assert work == [save.resolve()]
    assert skipped == []


def test_ingest_writes_partitioned_dataset_and_lazy_cubes(tmp_path: Path) -> None:
    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_1.eu5"
    save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    now = time.time() - 20
    os.utime(save, (now, now))

    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )

    assert not result.failures
    assert len(result.processed) == 1
    dataset = SavegameDataset(tmp_path / "dataset")
    manifest = dataset.snapshots()
    assert manifest.height == 1
    assert manifest.item(0, "playthrough_id") == "aaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee"
    assert dataset.table_files("market_goods")
    assert dataset.scan("market_goods").collect().height == 3
    payload = dataset.build_progression_cubes(top_n=5)
    explorer_rows = payload["explorer"]["rows"]
    assert payload["snapshots"]
    assert payload["schemaVersion"] == 2
    assert payload["overviewSeries"]["development"][0]["development"] == 40.0
    assert any(
        row["domain"] == "goods"
        and row["metric"] == "supply"
        and row["dimension"] == "good_id"
        and row["entity_key"] == "masonry"
        for row in explorer_rows
    )
    assert any(
        row["domain"] == "buildings"
        and row["metric"] == "level_sum"
        and row["dimension"] == "building_type"
        and row["entity_key"] == "mason"
        for row in explorer_rows
    )
    assert payload["payloadSummary"]["explorerRows"] == len(explorer_rows)


def test_ingest_keeps_engine_tables_and_backfill_restores_them(tmp_path: Path) -> None:
    from eu5gameparser.savegame.dataset import backfill_engine_tables
    from eu5gameparser.savegame.engine import DATASET_ENGINE_TABLES

    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_1.eu5"
    save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    now = time.time() - 20
    os.utime(save, (now, now))
    load_order = _load_order_file(tmp_path)
    ingest_savegame_dataset(tmp_path / "dataset", save_paths=[save], profile="vanilla", load_order_path=load_order,
                            min_file_age_seconds=0)
    dataset = SavegameDataset(tmp_path / "dataset")
    playthrough = "aaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee"
    for table in DATASET_ENGINE_TABLES:
        assert dataset.table_files(table, playthrough), table
    trades = dataset.scan("trades", playthrough).collect()
    assert {"good_id", "from_market", "to_market", "cached"} <= set(trades.columns)

    # snapshots ingested before the dataset kept the tables get them from the save, the rest stays as it is
    shutil.rmtree(dataset.tables_root / "trades")
    market_goods = dataset.table_files("market_goods", playthrough)[0].stat().st_mtime_ns
    done = backfill_engine_tables(tmp_path / "dataset", playthrough_id=playthrough, profile="vanilla",
                                  load_order_path=load_order, workers=1, log=lambda _: None)
    assert done == 1
    assert dataset.table_files("trades", playthrough)
    assert dataset.table_files("market_goods", playthrough)[0].stat().st_mtime_ns == market_goods
    # nothing left to do, and a save that is gone is skipped
    assert backfill_engine_tables(tmp_path / "dataset", playthrough_id=playthrough, profile="vanilla",
                                  load_order_path=load_order, workers=1, log=lambda _: None) == 0
    shutil.rmtree(dataset.tables_root / "merchants")
    save.unlink()
    assert backfill_engine_tables(tmp_path / "dataset", playthrough_id=playthrough, profile="vanilla",
                                  load_order_path=load_order, workers=1, log=lambda _: None) == 0


def _numbered_saves(tmp_path: Path, count: int) -> list[Path]:
    """Distinct saves (different size, so the dedupe hash differs) from the text fixture."""
    saves = []
    for index in range(count):
        save = tmp_path / f"autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_{index}.eu5"
        save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8") + "\n#" + "x" * index + "\n", encoding="utf-8")
        saves.append(save)
    return saves


def test_ingest_keeps_what_it_read_when_the_save_is_replaced_and_reads_the_new_one_at_the_end(
    tmp_path: Path, monkeypatch
) -> None:
    from eu5gameparser.savegame.engine import EngineContext

    [save] = _numbered_saves(tmp_path, 1)
    original = EngineContext.extract
    calls = []

    def changing_extract(self, saves, out_dir, *, jobs=4):
        results = original(self, saves, out_dir, jobs=jobs)
        calls.append(len(list(saves)))
        if len(calls) == 1:  # the game writes a new save over the path just read
            save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8") + "\n# changed while parsing\n", encoding="utf-8")
            later = time.time() + 5
            os.utime(save, (later, later))
        return results

    monkeypatch.setattr(EngineContext, "extract", changing_extract)
    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )

    assert calls == [1, 1]  # the first read stands; the final check reads the new content once
    assert len(result.processed) == 2 and not result.failures and not result.transient
    assert result.dataset.read_manifest()["partial_hash"].n_unique() == 2


def test_ingest_of_a_running_game_survives_autosave_rotation(tmp_path: Path, monkeypatch) -> None:
    """EU5 renames its autosaves (_0 -> _1 -> _2) and writes a new _0 while the ingest runs: every save is stored once,
    known by its content, and the new one is read by the final check."""
    from eu5gameparser.savegame.engine import EngineContext

    saves = _numbered_saves(tmp_path, 2)
    original = EngineContext.extract
    calls = []

    def rotating_extract(self, batch, out_dir, *, jobs=4):
        results = original(self, batch, out_dir, jobs=jobs)
        calls.append(len(list(batch)))
        if len(calls) == 1:
            third = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_2.eu5"
            saves[1].rename(third)
            saves[0].rename(saves[1])
            saves[0].write_text(SAVE_FIXTURE.read_text(encoding="utf-8") + "\n# newest autosave\n", encoding="utf-8")
            later = time.time() + 5
            os.utime(saves[0], (later, later))
        return results

    monkeypatch.setattr(EngineContext, "extract", rotating_extract)
    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_dir=tmp_path,
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )

    assert calls == [2, 1]  # the two moved saves are known by content; only the new one is read again
    manifest = result.dataset.read_manifest()
    assert manifest.height == 3 and manifest["partial_hash"].n_unique() == 3
    assert not result.transient and not result.failures


def test_ingest_extracts_in_batches_and_stores_every_save(tmp_path: Path, monkeypatch) -> None:
    from eu5gameparser.savegame.engine import EngineContext

    saves = _numbered_saves(tmp_path, 5)
    batch_sizes: list[int] = []
    original = EngineContext.extract

    def recording_extract(self, batch, out_dir, *, jobs=4):
        batch_sizes.append(len(list(batch)))
        return original(self, batch, out_dir, jobs=jobs)

    monkeypatch.setattr(EngineContext, "extract", recording_extract)
    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=saves,
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
        workers=2,
        batch_size=2,
    )

    assert batch_sizes == [2, 2, 1]
    assert len(result.processed) == 5
    assert result.dataset.read_manifest().height == 5
    assert not (tmp_path / "dataset" / ".engine").exists()


def test_ingest_reports_engine_failures_and_continues(tmp_path: Path, monkeypatch) -> None:
    from dataclasses import replace as replace_result

    from eu5gameparser.savegame.engine import EngineContext

    saves = _numbered_saves(tmp_path, 2)
    original = EngineContext.extract

    def failing_first(self, batch, out_dir, *, jobs=4):
        results = original(self, batch, out_dir, jobs=jobs)
        return [
            replace_result(r, ok=False, out=None, error="engine exploded", transient=False)
            if r.save.name == saves[0].name
            else r
            for r in results
        ]

    monkeypatch.setattr(EngineContext, "extract", failing_first)
    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=saves,
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
        workers=2,
    )

    assert len(result.processed) == 1
    assert result.failures[0]["error"] == "engine exploded"
    assert result.failures[0]["path"] == str(saves[0].resolve())


def test_ingest_remembers_saves_from_another_map_and_skips_them(tmp_path: Path, monkeypatch) -> None:
    from dataclasses import replace as replace_tables

    import polars as pl

    from eu5gameparser.savegame.engine import EngineContext

    saves = _numbered_saves(tmp_path, 2)
    original = EngineContext.assemble

    def old_map_first(self, result):
        tables = original(self, result)
        if result.save.name != saves[0].name:
            return tables
        blank_first = pl.int_range(pl.len()) == 0
        locations = tables.locations.with_columns(
            pl.when(blank_first).then(None).otherwise(pl.col("province_slug")).alias("province_slug")
        )
        return replace_tables(tables, locations=locations)

    monkeypatch.setattr(EngineContext, "assemble", old_map_first)
    options = dict(
        save_paths=saves, profile="vanilla", load_order_path=_load_order_file(tmp_path), min_file_age_seconds=0
    )
    first = ingest_savegame_dataset(tmp_path / "dataset", **options)
    second = ingest_savegame_dataset(tmp_path / "dataset", **options)

    assert len(first.processed) == 1
    assert first.failures[0]["type"] == "MissingLocationHierarchyError"
    assert list(first.dataset.read_rejected().values())[0]["path"] == str(saves[0].resolve())
    assert not second.processed and not second.failures
    assert sorted(second.skipped) == sorted(save.resolve() for save in saves)


def test_ingest_skips_renamed_autosave_with_same_content(tmp_path: Path) -> None:
    save_a = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_1.eu5"
    save_b = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_2.eu5"
    save_a.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    save_b.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")

    first = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save_a],
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )
    second = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save_b],
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )

    assert len(first.processed) == 1
    assert not second.processed
    assert second.skipped == [save_b.resolve()]
    assert not second.failures


def test_ingest_cleans_stale_staging_files(tmp_path: Path) -> None:
    dataset = tmp_path / "dataset"
    staging = dataset / ".ingest_staging"
    staging.mkdir(parents=True)
    stale = staging / "stale.eu5"
    fresh = staging / "fresh.eu5"
    stale.write_text("stale", encoding="utf-8")
    fresh.write_text("fresh", encoding="utf-8")
    old = time.time() - (2 * 60 * 60)
    os.utime(stale, (old, old))

    result = ingest_savegame_dataset(dataset, save_paths=[], min_file_age_seconds=0)

    assert not result.failures
    assert not stale.exists()
    assert fresh.exists()


def test_watch_savegame_dataset_stops_after_max_cycles(tmp_path: Path, monkeypatch) -> None:
    calls: list[int] = []

    def fake_ingest(*args, **kwargs):
        calls.append(1)
        return IngestResult(
            dataset=SavegameDataset(tmp_path / "dataset"),
            processed=[],
            skipped=[],
            transient=[],
            failures=[],
            elapsed_seconds=0.01,
        )

    monkeypatch.setattr(dataset_module, "ingest_savegame_dataset", fake_ingest)

    results = watch_savegame_dataset(
        tmp_path / "dataset",
        save_dir=tmp_path,
        interval_seconds=0,
        max_cycles=2,
    )

    assert len(results) == 2
    assert len(calls) == 2


def test_savegame_watch_prints_busy_summary_without_spam(
    tmp_path: Path, monkeypatch
) -> None:
    runner = CliRunner()
    busy_result = IngestResult(
        dataset=SavegameDataset(tmp_path / "dataset"),
        processed=[],
        skipped=[],
        transient=[
            {
                "path": str(tmp_path / "autosave.eu5"),
                "error": "Save was busy while it was being staged",
                "type": "SaveChangedError",
            }
        ],
        failures=[],
        elapsed_seconds=0.01,
    )

    def fake_watch(*args, **kwargs):
        kwargs["on_cycle"](1, busy_result)
        return [busy_result]

    monkeypatch.setattr(cli_module, "watch_savegame_dataset", fake_watch)

    quiet = runner.invoke(
        app,
        [
            "savegame",
            "watch",
            "--save-dir",
            str(tmp_path),
            "--output",
            str(tmp_path / "dataset"),
            "--max-cycles",
            "1",
        ],
    )
    verbose = runner.invoke(
        app,
        [
            "savegame",
            "watch",
            "--save-dir",
            str(tmp_path),
            "--output",
            str(tmp_path / "dataset"),
            "--max-cycles",
            "1",
            "--verbose-busy",
        ],
    )

    assert quiet.exit_code == 0
    assert "busy=1" in quiet.output
    assert "autosave.eu5" not in quiet.output
    assert verbose.exit_code == 0
    assert "autosave.eu5" in verbose.output


def test_ingest_fails_when_location_hierarchy_is_missing(tmp_path: Path) -> None:
    fixture_root = tmp_path / "fixture_without_hierarchy"
    shutil.copytree(FIXTURE_ROOT / "game", fixture_root / "game")
    definitions = fixture_root / "game" / "in_game" / "map_data" / "definitions.txt"
    definitions.unlink()
    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_1.eu5"
    save.write_text(SAVE_FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")

    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=_load_order_for_root(tmp_path, fixture_root),
        min_file_age_seconds=0,
    )

    assert not result.processed
    assert result.failures
    assert result.failures[0]["type"] == "MissingLocationHierarchyError"
    assert "macro_region" in result.failures[0]["error"]
    assert not SavegameDataset(tmp_path / "dataset").table_files("locations")


def test_location_pop_ids_resolve_to_raw_pop_sizes(tmp_path: Path) -> None:
    save = tmp_path / "pop_ids.eu5"
    save.write_text(
        _save_with_population_section(
            population_section="""
population={
  database={
    100={ type=peasants size=1.5 }
    200={ type=laborers size=2.25 }
    300={ type=burghers size=0.75 }
  }
}
countries={ database={ 1={ definition=SWE country_name="Sweden" } } }
provinces={ database={ 5={ province_definition=uppland_province } } }
""",
        ),
        encoding="utf-8",
    )

    tables = load_savegame_tables(
        save_path=save,
        eu5_data=load_eu5_data(profile="vanilla", load_order_path=_load_order_file(tmp_path)),
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
    )

    locations = tables.locations.sort("location_id")
    assert locations.item(0, "total_population") == 3.75
    assert locations.item(1, "total_population") == 0.75
    assert locations.item(0, "population_peasants") == 1.5
    assert locations.item(0, "population_laborers") == 2.25
    assert locations.item(1, "population_burghers") == 0.75
    assert locations.item(0, "country_tag") == "SWE"
    assert locations.item(0, "owner_name") == "Sweden"
    assert locations.item(0, "province_slug") == "uppland_province"


def test_location_population_is_null_when_pop_database_is_missing(tmp_path: Path) -> None:
    save = tmp_path / "missing_pop_database.eu5"
    save.write_text(_save_with_population_section(population_section=""), encoding="utf-8")

    tables = load_savegame_tables(
        save_path=save,
        eu5_data=load_eu5_data(profile="vanilla", load_order_path=_load_order_file(tmp_path)),
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
    )

    assert tables.locations.item(0, "total_population") is None


def test_location_hierarchy_loads_from_profile_roots(tmp_path: Path) -> None:
    vanilla_root = tmp_path / "vanilla"
    definitions = vanilla_root / "game" / "in_game" / "map_data" / "definitions.txt"
    definitions.parent.mkdir(parents=True)
    definitions.write_text(
        """
europe={
  western_europe={
    scandinavian_region={
      svealand_area={
        uppland_province={ stockholm norrtalje }
      }
    }
  }
}
""".strip(),
        encoding="utf-8",
    )
    load_order = tmp_path / "load_order.toml"
    load_order.write_text(
        f"""
[paths]
vanilla_root = "{vanilla_root.as_posix()}"

[profiles]
vanilla = ["vanilla"]
""".strip(),
        encoding="utf-8",
    )

    hierarchy = load_location_hierarchy(profile="vanilla", load_order_path=load_order)

    assert hierarchy["stockholm"]["province_slug"] == "uppland_province"
    assert hierarchy["stockholm"]["area"] == "svealand_area"
    assert hierarchy["stockholm"]["region"] == "scandinavian_region"
    assert hierarchy["stockholm"]["macro_region"] == "western_europe"
    assert hierarchy["stockholm"]["super_region"] == "europe"


def test_aggregate_payload_groups_by_region_and_country(tmp_path: Path) -> None:
    fixture_root = _fixture_root_with_hierarchy(tmp_path)
    load_order = _load_order_for_root(tmp_path, fixture_root)
    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_2.eu5"
    save.write_text(
        _save_with_population_section(
            population_section="""
population={
  database={
    100={ type=peasants size=1 }
    200={ type=laborers size=2 }
    300={ type=peasants size=3 }
  }
}
countries={ database={ 1={ definition=SWE country_name="Sweden" } } }
provinces={ database={ 5={ province_definition=uppland_province } } }
""",
        ),
        encoding="utf-8",
    )

    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=load_order,
        min_file_age_seconds=0,
    )
    assert not result.failures
    payload = SavegameDataset(tmp_path / "dataset").build_progression_cubes(top_n=10)

    rows = payload["explorer"]["rows"]
    region = [
        row
        for row in rows
        if row["domain"] == "population"
        and row["metric"] == "pops"
        and row["dimension"] == "region"
        and row["entity_key"] == "scandinavian_region"
    ]
    country = [
        row
        for row in rows
        if row["domain"] == "population"
        and row["metric"] == "development"
        and row["dimension"] == "country_tag"
        and row["entity_key"] == "SWE"
    ]
    assert region and region[0]["value"] == 6
    assert country and country[0]["value"] == 30


def test_overview_series_derives_pop_types_employment_tax_and_food(tmp_path: Path) -> None:
    load_order = _load_order_file(tmp_path)
    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_3.eu5"
    save.write_text(
        _save_with_population_section(
            population_section="""
population={
  database={
    100={ type=peasants size=1 }
    200={ type=laborers size=2 }
    300={ type=peasants size=3 }
    400={ size=4 }
  }
}
countries={ database={ 1={ definition=SWE country_name="Sweden" } } }
provinces={ database={ 5={ province_definition=uppland_province } } }
""",
        ).replace(
            "center=1 food=10 max=20",
            "center=1 food=10 max=20 food_supply=5 food_consumption=3 missing=1",
        ).replace(
            "population={ pops={ 300 } }",
            "population={ pops={ 300 400 } }",
        ),
        encoding="utf-8",
    )

    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=load_order,
        min_file_age_seconds=0,
    )
    assert not result.failures
    payload = SavegameDataset(tmp_path / "dataset").build_progression_cubes()

    pops = {
        row["pop_type"]: row["value"]
        for row in payload["overviewSeries"]["popsByType"]
    }
    employment = payload["overviewSeries"]["employment"][0]
    tax = payload["overviewSeries"]["tax"][0]
    food = payload["overviewSeries"]["food"][0]

    assert pops["peasants"] == 4
    assert pops["laborers"] == 2
    assert pops["unknown"] == 4
    assert employment["total_pops"] == 10
    assert employment["employed_pops"] == 1
    assert employment["unemployed_pops"] == 0
    assert tax["collected_tax"] == 6
    assert tax["possible_tax"] == 8
    assert tax["uncollected_tax"] == 2
    assert food["food"] == 10
    assert food["food_max"] == 20
    assert food["food_supply"] == 5
    assert food["food_consumption"] == 3
    assert food["missing"] == 1


def test_explorer_cube_supports_books_good_metric(tmp_path: Path) -> None:
    load_order = _load_order_file(tmp_path)
    save = tmp_path / "autosave_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee_4.eu5"
    save.write_text(
        _save_with_population_section(population_section="").replace(
            "masonry={ supply=1 demand=2 price=3 }",
            "masonry={ supply=1 demand=2 price=3 } books={ supply=7 demand=1 price=2 }",
        ),
        encoding="utf-8",
    )

    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[save],
        profile="vanilla",
        load_order_path=load_order,
        min_file_age_seconds=0,
    )
    assert not result.failures
    rows = SavegameDataset(tmp_path / "dataset").build_progression_cubes()["explorer"]["rows"]

    books = [
        row
        for row in rows
        if row["domain"] == "goods"
        and row["metric"] == "supply"
        and row["dimension"] == "good_id"
        and row["entity_key"] == "books"
    ]
    global_supply = [
        row
        for row in rows
        if row["domain"] == "goods"
        and row["metric"] == "supply"
        and row["dimension"] == "global"
        and row["entity_key"] == "world"
    ]
    assert books and books[0]["value"] == 7
    assert global_supply and global_supply[0]["value"] == 8


def test_lightweight_country_table_reads_gold_without_extended(tmp_path: Path) -> None:
    save = tmp_path / "country_gold.eu5"
    save.write_text(
        _save_with_population_section(
            population_section="""
population={
  database={
    100={ type=peasants size=1.5 culture=1 religion=1 }
  }
}
countries={
  database={
    1={
      definition=SWE
      country_name="Sweden"
      population=12
      currency_data={ gold=33 stability=1 prestige=2 government_power=3 }
      economy={ expense=4 loan_capacity=5 coin_minting=6 }
      score={ score_rating={ ADM=7 MIL=8 } }
    }
  }
}
provinces={ database={ 5={ province_definition=uppland_province } } }
""",
        ),
        encoding="utf-8",
    )

    tables = load_savegame_tables(
        save_path=save,
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
    )

    assert tables.countries.height == 1
    assert tables.countries.item(0, "country_tag") == "SWE"
    assert tables.countries.item(0, "gold") == 33
    # the engine's pops table: one row per pop listed by a location
    assert tables.population.height == 3
    assert set(tables.population["location_slug"]) == {"stockholm", "norrtalje"}


def test_lightweight_country_table_reads_subject_dependencies(tmp_path: Path) -> None:
    save = tmp_path / "country_subjects.eu5"
    save.write_text(
        _save_with_population_section(
            population_section="""
population={ database={ 100={ type=peasants size=1.5 culture=1 religion=1 } } }
countries={
  database={
    1={ definition=SWE country_name="Sweden" }
    2={ definition=NOR country_name="Norway" }
    3={ definition=VIN country_name="Vinland" }
  }
}
diplomacy_manager={
  dependency={
    first=1
    second=2
    named_targets={ {
      flag="subject_type"
      target={ type=subject_type object=vassal }
    } }
  }
  dependency={
    first=1
    second=3
    named_targets={ {
      flag="subject_type"
      target={ type=subject_type object=colonial_nation }
    } }
  }
}
provinces={ database={ 5={ province_definition=uppland_province } } }
""",
        ),
        encoding="utf-8",
    )

    tables = load_savegame_tables(
        save_path=save,
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
    )

    norway = tables.countries.filter(pl.col("country_tag") == "NOR").row(0, named=True)
    vinland = tables.countries.filter(pl.col("country_tag") == "VIN").row(0, named=True)
    assert norway["subject_type"] == "vassal"
    assert norway["overlord_tag"] == "SWE"
    assert norway["overlord_name"] == "Sweden"
    assert norway["is_subject"] is True
    assert norway["is_colony"] is False
    assert vinland["subject_type"] == "colonial_nation"
    assert vinland["is_colony"] is True


def test_progression_html_smoke(tmp_path: Path) -> None:
    payload = {
        "schemaVersion": 2,
        "snapshots": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101}],
        "overviewSeries": {
            "popsByType": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "pop_type": "peasants", "value": 1}],
            "employment": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "total_pops": 1, "employed_pops": 1, "unemployed_pops": 0}],
            "development": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "development": 1}],
            "tax": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "collected_tax": 1, "uncollected_tax": 2, "possible_tax": 3}],
            "food": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "food": 10, "food_max": 20, "food_supply": 3, "food_consumption": 2, "food_balance": 1, "missing": 0}],
        },
        "explorer": {
            "metrics": [{"domain": "population", "key": "pops", "label": "Pops", "unit": "Pops", "formatter": "whole", "defaultSort": "desc"}],
            "dimensions": [{"key": "super_region", "label": "Super Region", "scope": "geography", "order": 10}],
            "aggregations": ["sum", "mean", "median", "min", "max"],
            "rows": [{"snapshot_id": "s1", "date": "1337.1.1", "date_sort": 13370101, "domain": "population", "metric": "pops", "dimension": "super_region", "entity_key": "scandinavia", "entity_label": "Scandinavia", "value": 1}],
        },
        "payloadSummary": {},
    }

    path = write_savegame_progression_html(payload, tmp_path / "savegame_progression.html")
    html = path.read_text(encoding="utf-8")

    assert "EU5 Savegame Progression" in html
    assert html.index("data-tab=\"overview\"") < html.index("data-tab=\"explorer\"")
    assert "data-tab=\"population\"" not in html
    assert "data-tab=\"markets\"" not in html
    assert "data-tab=\"food\"" not in html
    assert "data-tab=\"buildings\"" not in html
    assert "data-tab=\"compare\"" not in html
    assert "data-tab=\"locations\"" not in html
    assert "data-tab=\"aggregates\"" not in html
    assert "aggregateDimension" not in html
    assert "Overview" in html
    assert "Explorer" in html
    assert "echarts.init" in html
    assert "src=\"https://" not in html
    assert "src='https://" not in html
    assert "cdn.jsdelivr" not in html.lower()
    assert "Pops" in html
    assert "Collected Tax" in html
    assert "Uncollected Tax" in html
    assert "Pops by Type" in html
    assert "Food/month" in html
    assert "domainSelect" in html
    assert "metricSelect" in html
    assert "scopeSelect" in html
    assert "dimensionSelect" in html
    assert "aggregationSelect" in html
    assert "rankSelect" in html
    assert "limitSelect" in html
    assert "entityFilter" in html
    assert "combo-menu" in html
    assert "aggregate(values, kind)" in html
    assert "median(values)" in html
    assert "Export CSV" in html
    assert "aggregate" in html
    assert "delta" in html
    assert "In-game date" in html
    assert "name: unit" in html
    assert "payloadSummary" in html
    assert "locationsRaw" not in html


def test_savegame_progress_cli_writes_html(tmp_path: Path) -> None:
    result = ingest_savegame_dataset(
        tmp_path / "dataset",
        save_paths=[SAVE_FIXTURE],
        profile="vanilla",
        load_order_path=_load_order_file(tmp_path),
        min_file_age_seconds=0,
    )
    assert not result.failures

    output = tmp_path / "progression.html"
    cli = CliRunner().invoke(
        app,
        [
            "savegame",
            "progress",
            "--dataset",
            str(tmp_path / "dataset"),
            "--output",
            str(output),
        ],
    )

    assert cli.exit_code == 0, cli.stdout
    assert output.exists()
    assert "snapshots: 1" in cli.stdout


def _patch_fake_snapshot_executor(monkeypatch, outcomes: dict[str, object]) -> list[object]:
    executors: list[object] = []

    class FakeFuture:
        def __init__(self, outcome: object) -> None:
            self._outcome = outcome

        def result(self) -> dict:
            if isinstance(self._outcome, BaseException):
                raise self._outcome
            return self._outcome

    class FakeExecutor:
        def __init__(self, max_workers: int) -> None:
            self.max_workers = max_workers
            self.submitted: list[str] = []
            executors.append(self)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback) -> None:
            return None

        def submit(self, _fn, _root, save_path, *_args) -> FakeFuture:
            resolved = str(Path(save_path).resolve())
            self.submitted.append(resolved)
            return FakeFuture(outcomes[resolved])

    monkeypatch.setattr(dataset_module, "ProcessPoolExecutor", FakeExecutor)
    monkeypatch.setattr(dataset_module, "as_completed", lambda futures: list(futures))
    return executors


def _manifest_row(snapshot_id: str, save: Path) -> dict:
    return {
        "manifest_version": 1,
        "snapshot_id": snapshot_id,
        "playthrough_id": "aaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee",
        "save_playthrough_id": None,
        "playthrough_name": None,
        "save_label": None,
        "date": "1337.1.1",
        "year": 1337,
        "month": 1,
        "day": 1,
        "date_sort": 13370101,
        "path": str(save.resolve()),
        "mtime": 1.0,
        "mtime_ns": 1,
        "size": 1,
        "partial_hash": snapshot_id,
        "state_key": f"{save.resolve()}|1|1",
        "source_format": "text",
        "parser_profile": "vanilla",
        "processed_at": "2026-01-01T00:00:00",
        "parse_seconds": 0.01,
        "row_counts_json": "{}",
    }


def _load_order_file(tmp_path: Path) -> Path:
    path = tmp_path / "load_order.toml"
    path.write_text(
        f"""
[paths]
vanilla_root = "{FIXTURE_ROOT.as_posix()}"

[profiles]
vanilla = ["vanilla"]
""".strip(),
        encoding="utf-8",
    )
    return path


def _load_order_for_root(tmp_path: Path, root: Path) -> Path:
    path = tmp_path / "load_order.toml"
    path.write_text(
        f"""
[paths]
vanilla_root = "{root.as_posix()}"

[profiles]
vanilla = ["vanilla"]
""".strip(),
        encoding="utf-8",
    )
    return path


def _fixture_root_with_hierarchy(tmp_path: Path) -> Path:
    root = tmp_path / "fixture_eu5"
    shutil.copytree(FIXTURE_ROOT / "game", root / "game")
    definitions = root / "game" / "in_game" / "map_data" / "definitions.txt"
    definitions.parent.mkdir(parents=True, exist_ok=True)
    definitions.write_text(
        """
europe={
  western_europe={
    scandinavian_region={
      svealand_area={
        uppland_province={ stockholm norrtalje }
      }
    }
  }
}
""".strip(),
        encoding="utf-8",
    )
    return root


def _save_with_population_section(*, population_section: str) -> str:
    return f"""SAV02001e1576a50004dbc200000000
metadata={{
    date="1337.1.1"
    compatibility={{ locations={{stockholm norrtalje}} }}
}}
locations={{
    locations={{
        1={{
            owner=1
            controller=1
            market=1
            province=5
            development=10
            tax=2
            possible_tax=3
            population={{ pops={{ 100 200 }} }}
        }}
        2={{
            owner=1
            controller=1
            market=1
            province=5
            development=20
            tax=4
            possible_tax=5
            population={{ pops={{ 300 }} }}
        }}
    }}
}}
market_manager={{ database={{ 1={{ center=1 food=10 max=20 goods={{ masonry={{ supply=1 demand=2 price=3 }} }} }} }} }}
building_manager={{ database={{ 1={{ type=mason level=1 employed=1 location=1 owner=1 stone_bricks={{}} }} }} }}
{population_section}
"""


def test_scheduled_saves_of_a_headless_run_are_one_playthrough() -> None:
    folder = Path("/x/eu5_headless/pp-20261214-2222-s724051/save games")
    first = playthrough_id_from_path(folder / "scheduled_save_DESKTOP-HQNKRSB_1342_04_01.eu5")
    later = playthrough_id_from_path(folder / "scheduled_save_DESKTOP-HQNKRSB_1597_04_01.eu5")
    assert first == later
    assert "1342" not in first
