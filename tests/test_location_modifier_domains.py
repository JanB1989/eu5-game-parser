from pathlib import Path

from eu5gameparser.config import ParserConfig
from eu5gameparser.domain.building_types import load_building_type_data
from eu5gameparser.domain.location_ranks import load_location_rank_data
from eu5gameparser.domain.static_modifiers import load_static_modifier_data
from eu5gameparser.domain.topography import load_topography_data
from eu5gameparser.domain.vegetation import load_vegetation_data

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
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )
    return path


def test_load_location_rank_data_from_fixture() -> None:
    data = load_location_rank_data(ParserConfig(game_root=FIXTURE_ROOT))

    assert data.modifier_baseline("megalopolis", "rank_modifier", "free_building_levels") == 200.0
    assert data.modifier_baseline("city", "rank_modifier", "free_building_levels") == 100.0
    assert data.modifier_baseline("missing", "rank_modifier", "free_building_levels") == 0.0


def test_location_rank_injection_merges_with_vanilla(tmp_path: Path) -> None:
    data = load_location_rank_data(profile="merged_default", load_order_path=_load_order_file(tmp_path))

    assert data.modifier_baseline("megalopolis", "rank_modifier", "free_building_levels") == 200.0
    assert data.modifier_baseline("city", "rank_modifier", "free_building_levels") == 60.0


def test_load_static_modifier_data_from_fixture() -> None:
    data = load_static_modifier_data(ParserConfig(game_root=FIXTURE_ROOT))

    assert data.modifier_baseline("capital", None, "free_building_levels") == 5.0
    assert data.modifier_baseline("province_capital", None, "free_building_levels") == 2.0


def test_load_building_type_data_from_fixture() -> None:
    data = load_building_type_data(ParserConfig(game_root=FIXTURE_ROOT))

    assert "local_governor" in data._by_name
    assert "naval_governor" in data._by_name
    assert data.modifier_baseline("local_governor", "modifier", "local_proximity_source") == 80.0
    assert data.modifier_baseline("local_governor", "modifier", "free_building_levels") == 0.0


def test_load_topography_and_vegetation_data_from_fixture() -> None:
    topography = load_topography_data(ParserConfig(game_root=FIXTURE_ROOT))
    vegetation = load_vegetation_data(ParserConfig(game_root=FIXTURE_ROOT))

    assert topography.modifier_baseline("hills", "location_modifier", "free_building_levels") == -5.0
    assert topography.modifier_baseline("flatland", "location_modifier", "free_building_levels") == 0.0
    assert vegetation.modifier_baseline("woods", "location_modifier", "free_building_levels") == -3.0
