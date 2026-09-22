from pathlib import Path

from eu5gameparser.config import ParserConfig
from eu5gameparser.domain.pop_types import load_pop_type_data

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


def test_load_pop_types_from_synthetic_fixture() -> None:
    data = load_pop_type_data(ParserConfig(game_root=FIXTURE_ROOT))

    assert data.pop_types["name"].to_list() == ["nobles", "peasants", "laborers"]
    nobles = data.pop_types.filter(data.pop_types["name"] == "nobles").row(0, named=True)
    assert nobles["color"] == "pop_nobles"
    assert nobles["pop_food_consumption"] == 20.0
    assert nobles["upper"] is True
    assert nobles["has_cap"] is True


def test_mod_injection_updates_pop_food_consumption(tmp_path: Path) -> None:
    data = load_pop_type_data(profile="merged_default", load_order_path=_load_order_file(tmp_path))

    nobles = data.pop_types.filter(data.pop_types["name"] == "nobles").row(0, named=True)
    laborers = data.pop_types.filter(data.pop_types["name"] == "laborers").row(0, named=True)
    peasants = data.pop_types.filter(data.pop_types["name"] == "peasants").row(0, named=True)

    assert nobles["pop_food_consumption"] == 30.0
    assert laborers["pop_food_consumption"] == 1.75
    assert laborers["upper"] is True
    assert peasants["pop_food_consumption"] == 1.0
