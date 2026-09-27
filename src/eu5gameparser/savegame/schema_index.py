"""Save field index: which fields EU5 text saves carry in this game patch (eu5save/SAVE_SCHEMA.tsv).

    uv run python -m eu5gameparser.savegame.schema_index SAVE... [--out eu5save/SAVE_SCHEMA.tsv]

The Rust engine walks every section of the saves (`eu5save schema`); numeric and date keys become `*`, anonymous
list items `[]`, and maps with more than 30 keys that are data (goods, methods, reforms, ...) become `<key>`.
One row per path: in how many of the saves it occurs, how often in total, value kinds, one example. Grep it
before looking for a field, never the save itself; a field the engine does not extract yet goes into the engine.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
from collections import defaultdict
from pathlib import Path

from eu5gameparser.savegame.engine import engine_command, ensure_built

MAP_KEYS = 30
DEFAULT_OUT = Path(__file__).resolve().parents[3] / "eu5save" / "SAVE_SCHEMA.tsv"


def run_schema(saves: list[Path]) -> dict:
    ensure_built()
    command, windows = engine_command(saves)
    convert = (lambda p: subprocess.run(["wslpath", "-w", str(p)], capture_output=True, text=True).stdout.strip()) if windows else str
    done = subprocess.run([*command, "schema", *[convert(s) for s in saves]], capture_output=True, text=True, check=True)
    return json.loads(done.stdout)


RECORD_KEYS = 200


def _data_keys(fields: dict[str, dict]) -> set[str]:
    """Paths whose last key is data, not a field name: children of maps with more than MAP_KEYS keys. Records
    (a parent ending in `*`, e.g. one location) keep their field names; a record with more than RECORD_KEYS keys
    (buildings: one key per production method) only loses the keys found in fewer than a fifth of the records."""
    children: dict[str, set[str]] = defaultdict(set)
    for path in fields:
        parent, _, last = path.rpartition(".")
        if parent and last not in ("*", "[]", "<key>"):
            children[parent].add(last)
    out = set()
    for parent, keys in children.items():
        if len(keys) <= MAP_KEYS:
            continue
        if parent.endswith("*"):
            if len(keys) <= RECORD_KEYS:
                continue
            total = fields[parent]["count"]
            out |= {f"{parent}.{k}" for k in keys if fields[f"{parent}.{k}"]["count"] < 0.2 * total}
        else:
            out |= {f"{parent}.{k}" for k in keys}
    return out


def collapse(fields: dict[str, dict]) -> dict[str, dict]:
    """Replace data keys by <key>, top down, merging stats; ``keys`` = distinct data keys at the last <key>."""
    final = {path: path for path in fields}
    stats = fields
    while data := _data_keys(stats):
        step = {}
        for path in stats:
            parts = path.split(".")
            for i in range(1, len(parts)):
                if ".".join(parts[: i + 1]) in data:
                    parts[i] = "<key>"
                    break
            step[path] = ".".join(parts)
        merged: dict[str, dict] = {}
        for path, f in stats.items():
            m = merged.setdefault(step[path], {"count": 0, "saves": 0, "kinds": defaultdict(int), "example": ""})
            m["count"] += f["count"]
            m["saves"] = max(m["saves"], f["saves"])
            for k, v in f["kinds"].items():
                m["kinds"][k] += v
            m["example"] = m["example"] or f["example"]
        final = {orig: step[cur] for orig, cur in final.items()}
        stats = merged
    for orig, path in final.items():
        parts = path.split(".")
        if "<key>" in parts:
            i = len(parts) - 1 - parts[::-1].index("<key>")
            stats[path].setdefault("keys", set()).add(orig.split(".")[i])
    for f in stats.values():
        if f.get("keys"):
            f["sample"] = sorted(f["keys"])[0]
    return stats


def write(result: dict, out: Path) -> int:
    fields = collapse(result["fields"])
    meta = {k: v["example"] for k, v in result["fields"].items() if k.startswith("metadata.")}
    names = [Path(s.replace("\\", "/")).name for s in result["saves"]]
    header = [
        "# EU5 save field index (eu5gameparser.savegame.schema_index; regenerate after a game patch)",
        f"# game version {meta.get('metadata.version', '?')}, build {meta.get('metadata.code_version_info.game_code_info.code_branch', '?')}",
        f"# generated {dt.datetime.now().strftime('%Y-%m-%d %H:%M')} from {len(names)} saves: {', '.join(names)}",
        "# path: numeric/date keys = *, list items = [], data keys of big maps = <key>; saves = in how many of the saves",
        "path\tsaves\tcount\tkinds\texample\tdata_keys",
    ]
    rows = []
    for path in sorted(fields):
        f = fields[path]
        kinds = ",".join(sorted(f["kinds"]))
        example = str(f["example"]).replace("\t", " ").replace("\n", " ")
        keys = f"{len(f['keys'])} keys, e.g. {f['sample']}" if f.get("keys") else ""
        rows.append(f"{path}\t{f['saves']}\t{f['count']}\t{kinds}\t{example}\t{keys}")
    out.write_text("\n".join([h for h in header if h] + rows) + "\n", encoding="utf-8")
    return len(rows)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("saves", nargs="+", type=Path)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = ap.parse_args()
    n = write(run_schema(args.saves), args.out)
    print(f"{n} paths -> {args.out}")


if __name__ == "__main__":
    main()
