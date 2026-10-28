import json
from pathlib import Path

from eu5gameparser.domain.buildings import load_building_data
from eu5gameparser.domain.goods import load_goods_data
from eu5gameparser import load_order as load_order_module
from eu5gameparser.load_order import LoadOrderConfig

FIXTURE_ROOT = Path(__file__).parent / "fixtures" / "eu5"
MOD_ROOT = Path(__file__).parent / "fixtures" / "eu5_mod"


def _load_order_file(tmp_path: Path) -> Path:
    path = tmp_path / "load_order.toml"
    path.write_text(
        f"""
[paths]
vanilla_root = "{FIXTURE_ROOT.as_posix()}"

[[mods]]
id = "test_mod"
name = "Test Mod"
root = "{MOD_ROOT.as_posix()}"

[profiles]
vanilla = ["vanilla"]
test_mod = ["test_mod"]
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )
    return path


def test_profile_resolves_vanilla_mod_and_merged_layers(tmp_path: Path) -> None:
    config = LoadOrderConfig.load(_load_order_file(tmp_path))

    assert [layer.id for layer in config.profile("vanilla").layers] == ["vanilla"]
    assert [layer.id for layer in config.profile("test_mod").layers] == ["test_mod"]
    assert [layer.id for layer in config.profile("merged_default").layers] == [
        "vanilla",
        "test_mod",
    ]


def test_relative_roots_resolve_from_load_order_file(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    path = config_dir / "load_order.toml"
    path.write_text(
        """
[paths]
vanilla_root = "game"

[[mods]]
id = "test_mod"
root = "mods/Test"

[profiles]
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )

    config = LoadOrderConfig.load(path)

    assert config.vanilla_root == config_dir / "game"
    assert config.mods["test_mod"].root == config_dir / "mods" / "Test"


def test_windows_drive_roots_resolve_to_wsl_mounts(tmp_path: Path) -> None:
    path = tmp_path / "load_order.toml"
    path.write_text(
        r"""
[paths]
vanilla_root = 'C:\Games\Europa Universalis V'

[[mods]]
id = "test_mod"
root = 'D:\Mods\Test Mod'

[profiles]
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )

    config = LoadOrderConfig.load(path)

    assert config.vanilla_root == Path("/mnt/c/Games/Europa Universalis V")
    assert config.mods["test_mod"].root == Path("/mnt/d/Mods/Test Mod")


def test_windows_drive_paths_stay_native_on_windows(monkeypatch) -> None:
    monkeypatch.setattr(load_order_module.os, "name", "nt")
    path = Path(r"C:\Development\ProsperOrPerishConstructor\constructor.load_order.toml")

    assert load_order_module._host_path(path) == path


def test_mod_file_override_and_database_entry_modes(tmp_path: Path) -> None:
    load_order = _load_order_file(tmp_path)
    data = load_building_data(profile="merged_default", load_order_path=load_order)

    assert data.categories["name"].to_list() == ["mod_category"]

    mason = data.buildings.filter(data.buildings["name"] == "mason").row(0, named=True)
    assert mason["pop_type"] == "artisans"
    assert mason["unique_production_methods"] == [
        "stone_bricks",
        "clay_bricks",
        "plain_finish",
        "stone_upkeep",
        "gem_inlay",
        "masonry_rework",
        "polished_stone",
    ]
    assert mason["unique_production_method_groups"] == [
        ["stone_bricks", "clay_bricks"],
        ["plain_finish", "stone_upkeep", "gem_inlay", "masonry_rework"],
        ["polished_stone"],
    ]
    assert mason["source_layer"] == "test_mod"
    assert [record["mode"] for record in json.loads(mason["source_history"])] == [
        "CREATE",
        "INJECT",
    ]

    bridge = data.buildings.filter(data.buildings["name"] == "bridge_infrastructure").row(
        0, named=True
    )
    assert bridge["max_levels"] == "2"
    assert bridge["source_mode"] == "REPLACE"

    assert {"created_by_inject", "created_by_replace"}.issubset(
        set(data.buildings["name"].to_list())
    )
    assert "missing_try_replace" not in data.buildings["name"].to_list()


def test_mod_injection_updates_goods_and_replaces_food_values(tmp_path: Path) -> None:
    load_order = _load_order_file(tmp_path)
    data = load_goods_data(profile="merged_default", load_order_path=load_order)

    cotton = data.goods.filter(data.goods["name"] == "cotton").row(0, named=True)
    assert cotton["transport_cost"] == 0.2
    assert cotton["food"] == -5.0  # TRY_INJECT food = -5 replaces vanilla 8, as in the engine
    assert cotton["block_rgo_upgrade"] is False
    assert json.loads(cotton["demand_add"]) == {"peasants": 1.0}
    assert cotton["source_layer"] == "test_mod"

    victuals = data.goods.filter(data.goods["name"] == "victuals").row(0, named=True)
    assert victuals["food"] == 30.0
    assert victuals["source_mode"] == "CREATE"

    building_data = load_building_data(
        profile="merged_default", load_order_path=load_order, goods_data=data
    )
    rgo_cotton = building_data.production_methods.filter(
        building_data.production_methods["name"] == "rgo_cotton"
    ).row(0, named=True)
    assert rgo_cotton["source_kind"] == "generated_rgo"
    assert rgo_cotton["produced"] == "cotton"
    assert rgo_cotton["required_pop_type"] == "laborers"
    assert rgo_cotton["required_pop_amount"] == 1.0
    assert rgo_cotton["source_file"] == cotton["source_file"]
    assert rgo_cotton["source_line"] == cotton["source_line"]
    assert rgo_cotton["source_layer"] == cotton["source_layer"]
    assert rgo_cotton["source_mod"] == cotton["source_mod"]
    assert rgo_cotton["source_mode"] == cotton["source_mode"]
    assert rgo_cotton["source_history"] == cotton["source_history"]


def test_mod_only_profile_ignores_missing_try_modes(tmp_path: Path) -> None:
    data = load_building_data(profile="test_mod", load_order_path=_load_order_file(tmp_path))

    assert "mason" not in data.buildings["name"].to_list()
    assert {"created_by_inject", "created_by_replace"}.issubset(
        set(data.buildings["name"].to_list())
    )


def _steam_manifest(tmp_path: Path, build_id: str) -> Path:
    manifest = tmp_path / "appmanifest_1.acf"
    manifest.write_text(f"\"AppState\"\n{{\n\t\"buildid\"\t\t\"{build_id}\"\n}}\n", encoding="utf-8")
    load_order_module._steam_build_id.cache_clear()
    return manifest


def _local_override(tmp_path: Path, copy: Path, manifest: Path, build_id: str) -> None:
    (tmp_path / "load_order.local.toml").write_text(
        f"""
[paths]
vanilla_root = "{copy.as_posix()}"

[vanilla_mirror]
steam_manifest = "{manifest.as_posix()}"
buildid = "{build_id}"
""".strip(),
        encoding="utf-8",
    )


def test_local_override_points_vanilla_root_at_a_current_copy(tmp_path: Path) -> None:
    path = _load_order_file(tmp_path)
    copy = tmp_path / "copy"
    _local_override(tmp_path, copy, _steam_manifest(tmp_path, "7"), "7")

    config = LoadOrderConfig.load(path)

    assert config.vanilla_root == copy
    assert config.mods["test_mod"].root == MOD_ROOT


def test_local_override_is_ignored_once_the_installed_build_changed(tmp_path: Path) -> None:
    import pytest

    path = _load_order_file(tmp_path)
    _local_override(tmp_path, tmp_path / "copy", _steam_manifest(tmp_path, "8"), "7")

    with pytest.warns(UserWarning, match="build 7"):
        config = LoadOrderConfig.load(path)

    assert config.vanilla_root == FIXTURE_ROOT


def _static_modifier_profile(tmp_path: Path, vanilla: dict[str, str], mod: dict[str, str]):
    from eu5gameparser.load_order import DataProfile, GameLayer

    vanilla_root = tmp_path / "vanilla"
    mod_root = tmp_path / "mod"
    for root, relative, files in (
        (vanilla_root, Path("game/main_menu/common/static_modifiers"), vanilla),
        (mod_root, Path("main_menu/common/static_modifiers"), mod),
    ):
        folder = root / relative
        folder.mkdir(parents=True)
        for name, text in files.items():
            (folder / name).write_text(text, encoding="utf-8")
    return DataProfile(
        name="merged_default",
        layers=(
            GameLayer(id="vanilla", name="Vanilla", root=vanilla_root, kind="vanilla"),
            GameLayer(id="test_mod", name="Test Mod", root=mod_root, kind="mod"),
        ),
    )


def _static_modifiers(profile):
    from eu5gameparser.domain._modifier_blocks import load_modifier_block_data

    return load_modifier_block_data(profile, relative_dir="static_modifiers", scope="main_menu")


def test_an_inject_after_a_replace_is_ignored_like_the_engine(tmp_path: Path) -> None:
    profile = _static_modifier_profile(
        tmp_path,
        {"00_river.txt": "river_1 = { local_supply_limit_modifier = 0.05 free_building_levels = 1 }\n"},
        {
            "pp_00_river.txt": "TRY_REPLACE:river_1 = { free_building_levels = 3 local_build_buildings_efficiency = 0.1 }\n",
            "pp_location_adjustments.txt": (
                "TRY_INJECT:river_1 = { free_building_levels = 3 local_build_buildings_efficiency = 0.1 }\n"
                "INJECT:river_1 = { irrigant_cap_modifier = 1 }\n"
            ),
        },
    )

    data = _static_modifiers(profile)

    assert data.modifier_baseline("river_1", None, "free_building_levels") == 3.0
    assert data.modifier_baseline("river_1", None, "local_build_buildings_efficiency") == 0.1
    assert data.modifier_baseline("river_1", None, "irrigant_cap_modifier") == 0.0
    assert data.modifier_baseline("river_1", None, "local_supply_limit_modifier") == 0.0
    row = data.entries.filter(data.entries["name"] == "river_1").row(0, named=True)
    assert row["source_mode"] == "TRY_REPLACE"
    assert [record["mode"] for record in json.loads(row["source_history"])] == ["CREATE", "TRY_REPLACE"]
    ignored = [w for w in data.warnings if "is ignored" in w]
    assert len(ignored) == 2
    assert ignored[0].startswith("TRY_INJECT:river_1 in ")
    assert "TRY_REPLACE:river_1 in " in ignored[0] and "pp_00_river.txt:1" in ignored[0]


def test_an_inject_before_a_replace_is_overwritten_by_it(tmp_path: Path) -> None:
    profile = _static_modifier_profile(
        tmp_path,
        {"00_river.txt": "river_1 = { free_building_levels = 1 }\n"},
        {
            "a_inject.txt": "TRY_INJECT:river_1 = { irrigant_cap_modifier = 1 }\n",
            "b_replace.txt": "REPLACE:river_1 = { free_building_levels = 3 }\n",
        },
    )

    data = _static_modifiers(profile)

    assert data.modifier_baseline("river_1", None, "free_building_levels") == 3.0
    assert data.modifier_baseline("river_1", None, "irrigant_cap_modifier") == 0.0
    assert not [w for w in data.warnings if "is ignored" in w]


def test_injects_into_created_or_untouched_blocks_still_apply(tmp_path: Path) -> None:
    profile = _static_modifier_profile(
        tmp_path,
        {"00_mods.txt": "plain = { free_building_levels = 1 }\n"},
        {
            "a_define.txt": (
                "REPLACE_OR_CREATE:fresh = { free_building_levels = 2 }\n"
                "TRY_REPLACE:missing = { free_building_levels = 5 }\n"
            ),
            "b_inject.txt": (
                "INJECT:plain = { irrigant_cap_modifier = 1 }\n"
                "INJECT:fresh = { irrigant_cap_modifier = 2 }\n"
                "INJECT_OR_CREATE:missing = { irrigant_cap_modifier = 3 }\n"
            ),
        },
    )

    data = _static_modifiers(profile)

    assert data.modifier_baseline("plain", None, "irrigant_cap_modifier") == 1.0
    assert data.modifier_baseline("plain", None, "free_building_levels") == 1.0
    assert data.modifier_baseline("fresh", None, "irrigant_cap_modifier") == 2.0
    assert data.modifier_baseline("missing", None, "irrigant_cap_modifier") == 3.0
    assert data.modifier_baseline("missing", None, "free_building_levels") == 0.0
    assert not [w for w in data.warnings if "is ignored" in w]


def test_dlc_folders_join_the_vanilla_layer_in_file_name_order(tmp_path: Path) -> None:
    """The game mounts game/dlc/<folder>/ like game/: DLC files sort in among vanilla's by name, a DLC file with
    vanilla's relative path replaces it, and a mod still loads after all of them."""
    from eu5gameparser.load_order import DataProfile, GameLayer, dlc_roots, load_merged_directory

    profile = _static_modifier_profile(
        tmp_path,
        {
            "00_base.txt": "plain = { free_building_levels = 1 }\n",
            "50_replaced.txt": "old = { free_building_levels = 1 }\n",
        },
        {"zz_mod.txt": "TRY_INJECT:from_dlc = { irrigant_cap_modifier = 4 }\n"},
    )
    vanilla_root = tmp_path / "vanilla"
    for dlc, files in {
        "D002_second": {"50_replaced.txt": "new = { free_building_levels = 2 }\n"},
        "D001_first": {
            "10_dlc.txt": "from_dlc = { free_building_levels = 3 }\nINJECT:plain = { irrigant_cap_modifier = 1 }\n",
        },
    }.items():
        folder = vanilla_root / "game/dlc" / dlc / "main_menu/common/static_modifiers"
        folder.mkdir(parents=True)
        for name, text in files.items():
            (folder / name).write_text(text, encoding="utf-8")

    assert [path.name for path in dlc_roots(vanilla_root)] == ["D001_first", "D002_second"]
    data = _static_modifiers(profile)
    assert data.modifier_baseline("plain", None, "irrigant_cap_modifier") == 1.0
    assert data.modifier_baseline("from_dlc", None, "free_building_levels") == 3.0
    assert data.modifier_baseline("from_dlc", None, "irrigant_cap_modifier") == 4.0
    keys = {e.key for e in load_merged_directory(profile, "static_modifiers", scope="main_menu").entries}
    assert "new" in keys and "old" not in keys
    assert not data.warnings
    # a mod layer never reads game/dlc
    mod_only = DataProfile(name="mod", layers=(GameLayer(id="m", name="M", root=vanilla_root, kind="mod"),))
    assert load_merged_directory(mod_only, "static_modifiers", scope="main_menu").entries == []
