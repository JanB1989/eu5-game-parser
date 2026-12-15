# eu5save — the savegame engine

Reads EU5 text saves and writes every savegame table as Parquet. It replaced the pure-Python save parser
(2026-09-27) and produces identical tables, about 30–60× faster at a fifth of the memory. Verified table by
table against the Python parser on 5 saves (1347–1838) with the same game data, and on all 100 saves of a run
against a dataset the Python parser built the night before (identical apart from one production method whose
game data changed in between). A full run of 100 saves ingests in 140 s (was about 90 minutes); with
mimalloc and 12 jobs (2026-09-27) all 194 saves of the save folder take 131 s, 64 saves 64 s, and an ingest
with nothing new about 4 s.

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

The allocator is **mimalloc** (`main.rs`). With the platform allocator the save threads serialised on the
Windows heap: 12 jobs were slower than 4. With mimalloc, per 24 saves on a Ryzen 9 9950X:

| jobs | 4 | 8 | 12 | 16 |
| --- | --- | --- | --- | --- |
| system allocator | 1.26 s/save | – | 1.64 s/save | – |
| mimalloc | 0.86 s/save | 0.61 s/save | 0.59 s/save | 0.57 s/save |

Past ~8 jobs the gain flattens (memory bandwidth). Each job needs about 1 GB (12 jobs peak ~11 GB on the
Windows side). The default is 12 (`DEFAULT_JOBS` in `engine.py`, override with `EU5SAVE_JOBS` or
`--workers`). Batches hold two saves per job and are extracted while Python stores the previous batch.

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
| `EU5SAVE_JOBS` | saves parsed at once (default 12) |

The Windows build needs `CFLAGS_x86_64_pc_windows_gnu = "-Wno-error=date-time"` for zig cc to compile
mimalloc; `.cargo/config.toml` sets it.

## Ingest bookkeeping (`dataset.py`)

- A save is skipped when its file state (resolved path, mtime, size) or its size plus the hash of its first
  64 KB is already in the manifest. Only saves with an unknown file state are hashed, in parallel.
- The save folder is resolved once and file states are read in parallel threads: every `Path.resolve()` of
  a file under `/mnt/c` walks all path components through the WSL file bridge (about 11 s for 200 saves).
- Saves from another map version (some locations resolve, some do not) are recorded in
  `<dataset>/rejected.json` and skipped until their file changes. Delete the file to retry them. A load order
  that resolves no location at all is a configuration error and is never recorded.

## Command line

```bash
eu5save extract --out DIR [--jobs N] [--game-data game_data.json] SAVE...
```

One JSON line per save on stdout (`ok`, `date`, `playthrough_id`, `seconds`, per-phase `timings`, row
counts, or `error` with `transient`). Without `--game-data` only the raw tables are written.

## Quick questions (eu5q)

The package script eu5q (eu5gameparser/savegame/quick.py) caches the engine output per save and the game data per
mod state, then evaluates one Polars expression over the tables: about 8 s for the first question on a save,
about 1 s after. See the module docstring.

## Field index

`SAVE_SCHEMA.tsv` is every field path of the saves with counts, kinds and one example, so nobody has to open a
save to see what it stores. `eu5save schema SAVE...` walks all top-level sections (block keys such as
`{ demand=pop_demand }={ ... }` in `population` show as `{block}`); `uv run python -m eu5gameparser.savegame.schema_index SAVE...`
collapses data keys and writes the TSV with the game version and a timestamp in its header. Regenerate after a
game patch from a few saves spread over the timeline.

## Script variables and market fields

- `location_variables` (location_id, name, value): every script variable whose flag starts with `pp_` in a location
  block (`variables`), decoded from the save fixed point (identity / 100000, negatives wrap as unsigned 64 bit). A
  console script that sets `pp_*` location variables before a save thus lands in a table (measuring kits:
  constructor `tools/markets/pp_mk.txt`, `tools/migration/`). A flag variable (`set_variable = name`, `data.type =
  boolean`, identity 1) reads 1.0 (until 2026-12-04: 0.00001); a variable without `identity` (value 0) is not listed.
  The same holds for `country_variables` and `province_variables` (province_id, name, value; `provinces.database.*
  .variables`). `province_food` carries one of them as a column: `pp_tav_bal_avg`, the province's food balance (food
  made - food eaten a month) as the mod's Tavern keeps it, a running average over 36 months (null in saves before
  2026-12-15 and where the variable is unset or 0). The dataset keeps the Great Sites rows of it as `great_site_markers`
  (`pp_site_*`, `pp_hs_*`, `pp_surveyed_*`; `engine.DATASET_TABLE_FILTERS`), not the whole table.
- `expeditions` (expedition_id, country_id, expedition_type, start, end_date, failed, location_id, leader, running,
  status, path_length, path_index, waypoints, finds, areas, purse): one row per completed expedition
  (`countries.database.*.completed_expeditions[]`; expedition_id null, failed false where the save omits it; the save
  keeps a country's whole history, so every save repeats the earlier rows) and per running one
  (`expedition_manager.database`, running = true, country_id = owner, location_id = path[path_index], waypoints = count
  of dynamic_waypoints, finds / areas / purse = the mod's expedition variables pp_exp_finds / pp_exp_areas /
  pp_exp_purse). Kept in the dataset.
- `location_war` (location_id, last_controller_change, previous_controller, looted): the location's war state as
  saved (dates as strings, previous controller as country id). `country_ai` carries `war_exhaustion` (`currency_data.war_exhaustion`) and `bankrupt`, the date the current
  or last bankruptcy started (`economy.bankrupt`, null when never bankrupt). Both explain lost building levels:
  bankruptcy cuts levels of the country's own buildings, occupation can burn `destroyable_building` types.
- `location_institutions` (location_id, institution, progress): institution spread per location
  (`institutions.<institution>`, 0..100; 100 = present). Only institutions that reached the location are saved, so a
  missing row means 0. The dataset keeps it per snapshot (`DATASET_ENGINE_TABLES`); the run report counts the
  institutions at 100 per location.
- `country_tariffs` (country_id, direction import/export, good, rate): EU5 1.4 trade policies
  (`goods_import_tariffs` / `goods_export_tariffs`; > 0 tariff, < 0 subvention). `country_ai` carries
  `trade_policy_strategy` (`automated_trade_policy_strategy`) and `last_months_tariff_income`.
- `country_ai` also carries `last_months_building_maintenance`, `last_months_fort_maintenance`, `last_months_subject_tax`,
  `last_months_foreign_building_income`, `monthly_trade_balance`, `monthly_trade_value`, `last_month_gold_income` and
  `monthly_gold` (the last 12 months of income, oldest first, comma-joined): the AI closes its buildings without goods
  output when building maintenance passes a share of its monthly income (constructor `tools/ai_maintenance_sim.py`).
- `country_ai` reach and maritime columns (2026-10-09): `colonial_range`, `naval_range` (effective values),
  `expected_navy_size`, `max_sailors`, `monthly_sailors`, `great_power_rank`, `tax_base` (last entry of
  `historical_tax_base`; the AI's colonial charter gate compares tax base with AI_COLONIZE_TAX_BASE_THRESHOLD).
- `location_pop_changes` (location_id, pop_type, cause, amount): last month's population change per location and pop
  type by cause (`population.pop_stats.<type>.changes`, k people): Reproduction, Starvation, MigrationIn/Out,
  PromotionIn/Out, DemotionIn/Out, Assimilation, Conversion, LeviesIn/Out, SlaveTrade, Disease, Events. One month
  only, so aggregate over many locations or several saves.
  Disease deaths never appear there (none even in the Black Death saves): read `disease_deaths`.
- `disease_outbreaks` (outbreak_id, disease, origin, outbreak_date, died_out_date, locations_now, locations_ever,
  max_sub_units) and `disease_deaths` (disease, country_id, outbreak_id, deaths in k people), from
  `disease_outbreak_manager`. The save keeps every outbreak since 1337 and each country's deaths per outbreak, also
  after it died out and after the country died, so one save holds the whole run's disease deaths (cumulative; the
  difference of two saves is the deaths in between). Deaths are per country, not per location.
- `disease_outbreak_locations` (outbreak_id, location_id): every location the save lists for an outbreak
  (`locations_ever_affected`, sea zones included); about 300k rows in an 1837 save. Far from every place it struck:
  in 1352 the Black Death lists 4 of France's 169 locations while France lost 46 % of its people. Engine-only.
- `disease_location_state` (disease, location_id, date, origin, percent, resistance, stagnated_counter): each disease's
  state per location (`data[].locations[]`, fixed-point numbers raw). `resistance` rises where the disease passed
  (Black Death 1347-1352, Western Europe: about 0.06e9 to 1.0e9; correlation with the location's population change
  -0.94), so its rise between two saves marks the places a disease struck. `date` is no infection date (still the
  1337 setup date in 1352). Kept in the dataset.
- `explorations` (exploration_id, country_id, character_id, area, from, to, location, progress): every running
  exploration (`exploration_manager.database`). `colonies` (colony_id, country_id, prov, target, months, migrations):
  every colonial charter (`colony_manager.database`; prov = target province key, target = location being settled).
  `explorers` (character_id, country_id, explorer_trait, exploration, exploration_construction, adm, dip, mil,
  birth_date): living characters with an `explorer_trait` or an exploration (`character_db.database`, read for this
  table only). `constructions` carries `exploration_area` and `explorer` for explorations still being prepared.
- `timed_modifiers` (scope country/province/location, id, modifier, start_date, end_date, size): every timed modifier
  (`timed_modifiers.timed_modifiers`) of countries, provinces and locations; end 9999.1.1 = permanent. `disasters`
  (disaster_id, type, owner, start, status): `disaster_manager.database`.
- `trades` (trade_id, good_id, size, capacity, power, cached_profit_tc, cached, effect, happened, trade_path, country_id,
  from_market, to_market, from_location, to_location, path_cost, trade_port_cost, trade_sea_cost, trade_land_cost,
  trade_mixed_cost): every trade (`trade_manager.database`) joined with its path (`trade_path_manager`). `from_market`
  exports, `to_market` imports (checked against `market_goods.demanded_Trade` / `supplied_Trade`, r 0.85-0.93);
  `cached` is the amount moved last month (null when `happened` is null: the route did not run). `size` is the
  merchant capacity used (`merchants.used` = sum of `size` per capacity market) and `capacity` is the MARKET id whose
  capacity the trade uses (16777216 = none), not an amount. EU5 1.4: `country_id` comes from the trade's
  `trade_owner` (1.3: the path's `country`) and the costs from `trade_path_manager.market_pair_costs[]` by (from, to)
  market: `path_cost` = TRADE_PATH_TRAVEL_COST_MULT (10) x the sum of the four raw components; the engine's trade
  range check uses the raw components (with the trader's sea/land efficiencies), not `path_cost`. `merchants` (market_id, country_id, capacity, used, power,
  original_capacity, original_power): each country's merchant capacity in a market (`market_manager.database.*.merchant`).
- `wars` (war_id, original_attacker, original_attacker_target, start_date, goal, goal_text): one row per war
  (`war_manager.database`); `goal` is the war goal block present (take_province, superiority, independence, revolt,
  dependency, destroy_army, opinion_improvement, scripted_mutual/oneway) and `goal_text` its compact text, e.g.
  `{type=... casus_belli=... target={target_locations={...} target_province=N}}`. Participants: `war_participants`.
- `peace_offers` (country_id, target, offer, takers, givers, taker_warleader, giver_warleader, kind, text): one row per
  treaty item of every AI's stored preferred peace offer (`countries.database.*.ai_memory.preffered_peace_offers`,
  the save's spelling); `takers`/`givers` space-joined country ids, `kind` the item key (cede_city, gold,
  war_reparations, become_subject, annul_treaties, ...), `text` its content (`{location=N}` for cede_city). These are
  the AI's ideal deals, not what it signs; judge peace behaviour by ownership changes between saves.
- `diplomacy` (kind, first, second, object, start_date, expiration_date, progress, monthly): one row per pair relation
  of `diplomacy_manager`. `kind` is the block key: `dependency` (first = overlord, second = subject, object = subject
  type: vassal, union, dominion, tributary, ...), `scripted_mutual` (object alliance, ...), `scripted_oneway` (first
  gives, second receives; object guarantee, ...), `royal_marriage`, `annex` (progress, monthly), `annul_treaties`,
  `war_reparations`, `casus_belli` (object = CB type), `opinion_improvement`, `building_spy_network`,
  `create_casus_belli`, `support_rebels`; plus per country block `rival` (rivals_2, start_date = since) and `enemy`
  (enemies), and `truce` (computed, below) for every truce still running at the save date (start_date = peace date,
  progress = war score share).
- `country_relations` (country_id, other_id, last_war, war, war_score, trust, disposition, truce_end): the relations
  of `diplomacy_manager.<country>.relations.<other>` that carry last_war, war or war_score (directed: country_id's
  view; both directions are saved). `war` = id of the war the two are fighting now. **Truces have no field of their
  own** (1.4.9): a truce is `last_war` (date of the last peace between the two) plus the war score share `war_score`
  (0..100) the peace used; the game's truce lasts 12 x (TRUCE_YEARS 5 + SCALED_TRUCE_YEARS 10 x war_score / 100)
  months (engine decompile, private `peaceai/notes_warscore.md` section 7), so `truce_end` is computed here
  (null while at war; 5 years after a white peace, 15 after a 100 % deal; the fraction of a month as 30 days).
- `io_special_status` (io_id, status, country_id, io_type, leader; io_type = the organization's `type`, e.g. hre,
  union (personal unions are organizations, not dependencies), defensive_league, coalition, leader = its `leader` country): `international_organization_manager.database.*.countries_with_special_status_v2` (e.g. japanese_emperor, elector, free_city); status "member" rows list every member (all_members).
- `situations` (situation, status, start, end): `situation_manager.<name>` (status before/active/after, dates).
- `provinces_raw` (province_id, province_definition, capital_location_id, owner_country_id): one row per province
  and owner (`provinces.database`; a province split between owners has one entry, with its own capital, per owner).
  The constructor's `config/start_province_capitals.txt` is the capitals of a game-start save.
- The savegame dataset keeps `trades`, `merchants` and `country_ai` per snapshot (`engine.DATASET_ENGINE_TABLES`);
  `dataset.backfill_engine_tables` adds them to snapshots ingested before, from the saves still on disk.
- `locations` carries `market_access`, `market_attraction` (to the current market, value of the last monthly tick),
  `second_best_market_access` (to `second_best_market_id`, the market with the highest access) and `language`
  (dominant language); `markets` carries `language` (the market language). See constructor `docs/market_rulebook.md`.
- `country_government` (country_id, kind, slot, object, date): one row per implemented privilege (kind `privilege`,
  slot null; `countries.database.*.government.implemented_privileges[]`) and per implemented law (kind `law`, slot = the
  law, object = its policy; `implemented_laws.<law>`), with the date each was set. A final table since 2026-12-04 (was
  raw output only); the constructor's start food reference reads the privileges' and policies' food lines from it.
- `location_state` carries `winter` (2026-12-04): the location's current winter level (`locations.*.winter`: mild /
  normal / severe; null without a winter). The level changes month by month, so one save shows one month of it.
- `pops` (pop_id, location_id, pop_type, size, culture_id, religion_id, estate, status, satisfaction, literacy):
  every pop a location lists; `load_savegame_tables` returns it as `population` with slug and culture key.
- `languages` (language, power: `language_manager.power`, 0..1 relative to the top language) and `cultures`
  (culture_id, culture, language: the culture's language or dialect key; dialects belong to the language whose
  block defines them in `in_game/common/languages`).

## Adding a field

1. Read it in `extract.rs` (`tape.to_float(data, b"field")` etc. — use the `Tape` helpers, they carry the
   Python semantics) and push a column.
2. Add the column to the table's schema in `eu5gameparser/savegame/exporter.py` (`_…_schema`), which fixes
   its position and dtype.
3. `cargo test --release` and the Python suite; for anything that changes existing values, compare a few
   real saves before and after.
