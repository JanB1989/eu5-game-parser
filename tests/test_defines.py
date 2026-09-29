import json
from pathlib import Path

from eu5gameparser.domain.defines import load_define_data


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _setup(tmp_path: Path) -> Path:
    vanilla = tmp_path / "vanilla"
    mod = tmp_path / "mod"
    defines = vanilla / "game" / "loading_screen" / "common" / "defines"
    _write(defines / "00_defines.txt", "NAI = {\n\tA = 1\n\tB = 2\n}\nNMarket = {\n\tFOOD_PRICE = 0.05\n}\n")
    _write(defines / "01_more.txt", "NAI = {\n\tC = 3\n}\n")
    _write(defines / "jomini" / "00_jomini.txt", "NJomini = {\n\tJ = 7\n}\nNAI = {\n\tE = 5\n}\n")
    mod_defines = mod / "loading_screen" / "common" / "defines"
    _write(mod_defines / "pp_defines_adjustments.txt", "NAI = {\n\tB = 20\n}\nNMarket = {\n\tFOOD_PRICE = 0.1\n}\n")
    _write(mod_defines / "01_more.txt", "NAI = {\n\tD = 4\n}\n")
    path = tmp_path / "load_order.toml"
    path.write_text(
        f"""
[paths]
vanilla_root = "{vanilla.as_posix()}"

[[mods]]
id = "test_mod"
name = "Test Mod"
root = "{mod.as_posix()}"

[profiles]
vanilla = ["vanilla"]
merged_default = ["vanilla", "test_mod"]
""".strip(),
        encoding="utf-8",
    )
    return path


def test_defines_overlay_one_by_one(tmp_path: Path) -> None:
    lo = _setup(tmp_path)
    merged = load_define_data(profile="merged_default", load_order_path=lo)

    # the mod sets B; A and E keep their vanilla values although the mod opens NAI again
    assert merged.numeric_value("NAI", "A") == 1.0
    assert merged.numeric_value("NAI", "B") == 20.0
    assert merged.numeric_value("NAI", "E") == 5.0
    assert merged.numeric_value("NJomini", "J") == 7.0
    assert merged.numeric_value("NMarket", "FOOD_PRICE") == 0.1
    # a mod file with the same relative path replaces the vanilla file: C is gone, D is set
    assert merged.numeric_value("NAI", "C") is None
    assert merged.numeric_value("NAI", "D") == 4.0

    row = merged.defines.filter((merged.defines["group"] == "NAI") & (merged.defines["name"] == "B")).row(0, named=True)
    assert row["source_layer"] == "test_mod"
    assert row["source_mod"] == "Test Mod"
    assert row["source_file"].endswith("pp_defines_adjustments.txt")
    assert [r["layer_id"] for r in json.loads(row["source_history"])] == ["vanilla", "test_mod"]


def test_vanilla_profile_keeps_every_group_across_files(tmp_path: Path) -> None:
    lo = _setup(tmp_path)
    vanilla = load_define_data(profile="vanilla", load_order_path=lo)

    # NAI is opened in three vanilla files; every define of each survives
    assert {n for g, n in vanilla.defines.select("group", "name").iter_rows() if g == "NAI"} == {"A", "B", "C", "E"}
    assert vanilla.numeric_value("NAI", "B") == 2.0
    assert vanilla.numeric_value("NMarket", "FOOD_PRICE") == 0.05
    assert vanilla.defines.height == 6
