# eu5save — the savegame engine

Reads EU5 text saves and writes every savegame table as Parquet. It replaced the pure-Python save parser
(2026-09-27) and produces identical tables, about 30–60× faster at a fifth of the memory. Verified table by
table against the Python parser on 5 saves (1347–1838) with the same game data, and on all 100 saves of a run
against a dataset the Python parser built the night before (identical apart from one production method whose
game data changed in between). A full run of 100 saves ingests in 140 s (was about 90 minutes).

| per 600 MB save | pure Python (old) | eu5save |
| --- | --- | --- |
| time | 64–92 s | 1.2–2.7 s (+0.2 s Python assembly) |
| peak memory | 4–6 GB | ~1.1 GB (about the file size) |

## How it works

1. **Read once.** The whole save is read into memory; the file state is checked before and after, so an
   autosave the game rewrites mid-read is reported as transient instead of parsed half-written.
2. **Sections** (`sections.rs`): the eight top-level sections the tables need are located with SIMD byte
   search (memchr) — about 0.1 s for 600 MB.
3. **Tapes** (`tape.rs`): the four structured sections are parsed in parallel into flat tapes of spans
   into the buffer (no per-value allocation). Values are only decoded when a field is read.
4. **References** (`references.rs`): pops, countries, provinces and subject relations come from regex
   scans over the raw section text, exactly as the old `references.py` did.
5. **Extract** (`extract.rs`) builds the base tables (locations, markets, goods, buildings, …);
   **derive** (`derive.rs`) the flow allocation, population flows, market food, bucket flows and accounting.
   Game data (production methods, goods, building pop types, location hierarchy) comes as JSON written by
   `eu5gameparser.savegame.engine.write_game_data`.
6. **Write**: every table is encoded in memory (zstd level 1, no statistics) in parallel and written once.

Python (`eu5gameparser.savegame.engine`) adds the pieces that depend on Python state: the countries table
(Polars dtype inference), the market population pools, the catalogs with localized names.

## Exactness rules

The tables must stay identical to what the Python exporter produced, so the Rust code mirrors Python's
semantics, not just its intent (`pyscalar.rs`):

- scalars follow `parse_scalar` (yes/no → bool, `.`/`e`/`E` → `float()`, else `int()`, failures stay text);
  `int()`/`float()` accept PEP 515 underscores, `inf`/`nan`; floats print like `repr(float)`;
- `x or 0.0`, `max(a, b)` / `min(a, b)` argument order (decides how NaN comes out), dict "last duplicate
  wins, first position kept";
- `sum()` is CPython ≥ 3.12's Neumaier-compensated sum (`py_sum`); running totals are plain `+=`;
- whitespace is Python's `str.isspace` set, including its multi-byte characters.

## Build

```bash
cargo build --release                                              # Linux build (target/release/eu5save)
cargo zigbuild --release --target x86_64-pc-windows-gnu            # Windows build (needs uv tool cargo-zigbuild)
cargo test --release                                               # unit tests
```

`eu5gameparser.savegame.engine.ensure_built()` rebuilds automatically when a source file is newer than the
binary (it runs on every `EngineContext.load`, a no-op when current).

## Which build runs

Under WSL, when every save lives on a Windows drive (`/mnt/<drive>/…`), the Windows build runs: it reads
NTFS natively (~2.9 GB/s against 170–500 MB/s through the WSL file bridge) and its memory counts against
Windows, not the WSL VM. It is copied to `%LOCALAPPDATA%\eu5save\eu5save.exe` and started through WSL
interop with Windows paths. Otherwise the Linux build runs.

| variable | effect |
| --- | --- |
| `EU5SAVE_BIN` | run this binary |
| `EU5SAVE_PLATFORM=linux` | never use the Windows build |
| `EU5SAVE_WINDOWS_DIR` | where to place the Windows build (default derived from the save path) |

## Command line

```bash
eu5save extract --out DIR [--jobs N] [--game-data game_data.json] SAVE...
```

One JSON line per save on stdout (`ok`, `date`, `playthrough_id`, `seconds`, per-phase `timings`, row
counts, or `error` with `transient`). Without `--game-data` only the raw tables are written.

## Adding a field

1. Read it in `extract.rs` (`tape.to_float(data, b"field")` etc. — use the `Tape` helpers, they carry the
   Python semantics) and push a column.
2. Add the column to the table's schema in `eu5gameparser/savegame/exporter.py` (`_…_schema`), which fixes
   its position and dtype.
3. `cargo test --release` and the Python suite; for anything that changes existing values, compare a few
   real saves before and after.
