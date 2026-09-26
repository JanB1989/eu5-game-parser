# eu5gameparser-native

Optional Rust fast path for `eu5gameparser`. Each function mirrors a pure-Python one exactly; without
the extension (or with `EU5_PARSER_NATIVE=0`) the pure-Python code runs.

| Native function | Python counterpart |
| --- | --- |
| `extract_top_level_sections` | `savegame.exporter._extract_top_level_sections` |
| `matching_brace` | `savegame.exporter._matching_brace`, `savegame.references._matching_brace` |
| `parse_value_text` | `clausewitz.parser.parse_value_text(..., source_locations=False)` |

Build and install into an environment (needs a Rust toolchain, `rustup` in WSL):

```bash
cd native
uvx maturin build --release -i /path/to/.venv/bin/python
uv pip install --python /path/to/.venv/bin/python target/wheels/eu5gameparser_native-*.whl
```

Verified 2026-09-27: 3,840 game and mod script files parse to identical values (types included) and
identical errors; 5 savegames (1347-1838) give identical parquet tables, savegame load 64-92 s -> 23-30 s.
