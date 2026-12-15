//! Raw base tables from one text save, mirroring `savegame.exporter` field by field.
//!
//! Output tables (joined with game data and finished by the Python assembler):
//! metadata, location_slugs, countries_raw, subjects_raw, provinces_raw, locations_raw, markets_raw,
//! market_goods_raw, buildings_raw.

use std::collections::{BTreeSet, HashMap};

use anyhow::{bail, Context, Result};

use crate::pyscalar::{or_zero, py_int, py_sum};
use crate::references::{self, Patterns, Pop};
use crate::sections::{extract_top_level_sections, SectionValue};
use crate::table::{Column, Table};
use crate::tape::{NodeId, Tape};

pub const TARGET_SECTIONS: [&str; 4] = ["metadata", "market_manager", "locations", "building_manager"];
pub const REFERENCE_SECTIONS: [&str; 4] = ["population", "countries", "provinces", "diplomacy_manager"];
/// Small optional sections (languages and cultures; older saves may lack them).
pub const LANGUAGE_SECTIONS: [&str; 4] = ["language_manager", "culture_manager", "road_network", "religion_manager"];
/// Optional sections read for the AI building study (constructions in progress).
pub const AI_SECTIONS: [&str; 20] = [
    "construction_manager",
    "cabinet_manager",
    "disease_outbreak_manager",
    "war_manager",
    "estate_manager",
    "disaster_manager",
    "work_of_art_manager",
    "trade_manager",
    "trade_path_manager",
    "townrights_manager",
    "industrypromotions_manager",
    "subunit_manager",
    "exploration_manager",
    "colony_manager",
    "expedition_manager",
    "character_db",
    "situation_manager",
    "international_organization_manager",
    "rebel_manager",
    "game_rules",
];
pub const POP_TYPES: [&str; 8] = ["nobles", "clergy", "burghers", "laborers", "soldiers", "peasants", "slaves", "tribesmen"];

const RESERVED_BUILDING_KEYS: &[&[u8]] = &[
    b"type", b"building", b"location", b"level", b"max_level", b"employed", b"employment",
    b"employment_requirement", b"employment_requirement_status", b"name", b"owner", b"open", b"subsidized",
    b"upkeep", b"last_months_profit", b"establishment_progress", b"building_id", b"id",
];

pub struct Extracted {
    pub tables: Vec<(&'static str, Table)>,
    pub countries: Vec<references::Country>,
    pub provinces: Vec<references::Province>,
    pub date: Option<String>,
    pub playthrough_id: Option<String>,
    pub timings: Vec<(&'static str, f64)>,
}

/// The save body: UTF-8 BOM stripped, then everything after the first newline (the SAV header line).
pub fn body(bytes: &[u8]) -> Result<&[u8]> {
    let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes);
    match memchr::memchr(b'\n', bytes) {
        Some(at) => Ok(&bytes[at + 1..]),
        None => bail!("text save has no SAV header terminator"),
    }
}

/// An ordered dict with Python semantics: assignment keeps the first position, the last value wins.
#[derive(Default)]
struct OrderedAmounts {
    keys: Vec<String>,
    values: Vec<f64>,
}

impl OrderedAmounts {
    fn set(&mut self, key: &str, value: f64) {
        match self.keys.iter().position(|k| k == key) {
            Some(at) => self.values[at] = value,
            None => {
                self.keys.push(key.to_string());
                self.values.push(value);
            }
        }
    }

    fn get(&self, key: &str) -> f64 {
        self.keys.iter().position(|k| k == key).map(|at| self.values[at]).unwrap_or(0.0)
    }

    /// Python `sum(values)`.
    fn sum(&self) -> f64 {
        py_sum(self.values.iter().copied())
    }
}

/// `_pop_stat_by_pop(location, field)`.
fn pop_stat_by_pop(tape: &Tape, location: NodeId, field: &[u8]) -> OrderedAmounts {
    let mut amounts = OrderedAmounts::default();
    let population = tape.first_block(Some(location), b"population");
    let Some(pop_stats) = tape.first_block(population, b"pop_stats") else {
        return amounts;
    };
    for entry in tape.entries(pop_stats) {
        if tape.is_block(entry.value) {
            let value = or_zero(tape.to_float(Some(entry.value), field));
            amounts.set(&tape.text(entry.key), value);
        }
    }
    amounts
}

/// `_unemployed_by_pop(location)`.
fn unemployed_by_pop(tape: &Tape, location: NodeId) -> OrderedAmounts {
    let mut amounts = pop_stat_by_pop(tape, location, b"unemployed");
    let population = tape.first_block(Some(location), b"population");
    let pop_stats = tape.first_block(population, b"pop_stats");
    let peasants = tape.first_block(pop_stats, b"peasants");
    if peasants.is_some() {
        let changes = tape.first_block(peasants, b"changes");
        let changed = py_sum([&b"Assimilation"[..], b"LeviesOut"].iter().map(|key| or_zero(tape.to_float(changes, key))));
        let candidate = amounts.get("peasants") + changed;
        // Python max(0.0, x): x only when strictly greater (NaN -> 0.0)
        let value = if candidate > 0.0 { candidate } else { 0.0 };
        amounts.set("peasants", value);
    }
    amounts
}

fn pops_block(tape: &Tape, location: NodeId) -> Option<NodeId> {
    let population = tape.first_block(Some(location), b"population");
    tape.first_block(population, b"pops")
}

/// `_location_population(location, population_sizes)`.
fn location_population(tape: &Tape, location: NodeId, pops: &HashMap<i64, Pop>, any_sized: bool) -> Option<f64> {
    if let Some(direct) = tape.first(location, b"population").and_then(|v| tape.scalar(v)) {
        if let Some(value) = direct.to_float() {
            return Some(value);
        }
    }
    let pops_block = pops_block(tape, location)?;
    let values: Vec<_> = tape.list_scalars(pops_block).collect();
    if values.is_empty() || !any_sized {
        return None;
    }
    let mut total = 0.0f64;
    let mut found = false;
    for value in values {
        if let Some(pop_id) = value.to_int() {
            if let Some(size) = pops.get(&pop_id).and_then(|p| p.size) {
                total += size;
                found = true;
            }
        }
    }
    found.then_some(total)
}

/// `_location_population_by_type(location, population)` -> population_<type>..., population_unknown.
fn location_population_by_type(tape: &Tape, location: NodeId, pops: &HashMap<i64, Pop>) -> [f64; 9] {
    let mut amounts = [0.0f64; 9];
    if let Some(direct) = tape.first(location, b"population").and_then(|v| tape.scalar(v)) {
        if let Some(value) = direct.to_float() {
            amounts[8] = value;
            return amounts;
        }
    }
    let Some(pops_block) = pops_block(tape, location) else {
        return amounts;
    };
    if pops.is_empty() {
        return amounts;
    }
    for value in tape.list_scalars(pops_block) {
        let pop_id = match value.to_int() {
            Some(id) if id != 0 => id,
            _ => -1, // `pop_id or -1`
        };
        let Some(pop) = pops.get(&pop_id) else { continue };
        let Some(size) = pop.size else { continue };
        let column = pop
            .pop_type
            .as_deref()
            .and_then(|t| POP_TYPES.iter().position(|p| *p == t))
            .unwrap_or(8);
        amounts[column] += size;
    }
    amounts
}

fn key_int(tape: &Tape, entry_key: crate::tape::Span) -> Option<i64> {
    py_int(&tape.text(entry_key))
}

fn int_or_minus_one(value: Option<i64>) -> i64 {
    match value {
        Some(v) if v != 0 => v,
        _ => -1,
    }
}

struct LocationsOut {
    table: Table,
    market_by_location: HashMap<i64, i64>,
}

/// Script variables with a `pp_` flag in a location's `variables` block: (flag, identity / 1e5).
/// The save writes values as unsigned 64-bit fixed point, so negatives wrap around. A flag variable
/// (`set_variable = name`, `data.type = boolean`) keeps `identity = 1` unscaled and reads as 1.0.
/// A variable without `identity` (a value of 0) is not listed.
fn collect_pp_variables(tape: &Tape, node: NodeId, out: &mut Vec<(String, f64)>) {
    if !tape.is_block(node) {
        return;
    }
    let block = Some(node);
    if let Some(flag) = tape.scalar_string(block, b"flag") {
        if flag.starts_with("pp_") {
            let data = tape.first_block(block, b"data");
            let boolean = tape.scalar_string(data, b"type").as_deref() == Some("boolean");
            let identity = data
                .and_then(|d| tape.first(d, b"identity"))
                .and_then(|id| match tape.nodes[id as usize] {
                    crate::tape::Node::Scalar(span) => tape.text(span).parse::<u64>().ok(),
                    _ => None,
                });
            if let Some(v) = identity {
                let value = if boolean { (v as i64) as f64 } else { (v as i64) as f64 / 100000.0 };
                out.push((flag, value));
            }
        }
        return;
    }
    for entry in tape.entries(node) {
        collect_pp_variables(tape, entry.value, out);
    }
    for item in tape.items(node) {
        collect_pp_variables(tape, *item, out);
    }
}

fn location_variables_table(tape: &Tape) -> Table {
    let mut loc = Vec::new();
    let mut name = Vec::new();
    let mut value = Vec::new();
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let Some(vars) = tape.first_block(Some(entry.value), b"variables") else { continue };
            let mut out = Vec::new();
            collect_pp_variables(tape, vars, &mut out);
            for (flag, v) in out {
                loc.push(Some(location_id));
                name.push(Some(flag));
                value.push(Some(v));
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("name", Column::Str(name));
    table.push("value", Column::Float(value));
    table
}

/// Per-location tax by estate: estate_tax.<estate> (collected) and estate_possible_tax.<estate> (at full control).
/// The split shows each estate's wealth share after peasant enfranchisement moved part of the peasants' to the nobles.
fn location_estate_tax_table(tape: &Tape) -> Table {
    let (mut loc, mut estate, mut tax, mut possible) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let collected = tape.first_block(d, b"estate_tax");
            let Some(possible_block) = tape.first_block(d, b"estate_possible_tax") else { continue };
            for item in tape.entries(possible_block) {
                let name = tape.text(item.key).into_owned();
                loc.push(Some(location_id));
                tax.push(tape.to_float(collected, name.as_bytes()));
                possible.push(tape.to_float(Some(possible_block), name.as_bytes()));
                estate.push(Some(name));
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("estate", Column::Str(estate));
    table.push("tax", Column::Float(tax));
    table.push("possible_tax", Column::Float(possible));
    table
}

/// Institution spread per location (institutions.<institution>, 0..100; 100 = the institution is present).
/// Only institutions that reached the location are saved, so a missing row means 0.
fn location_institutions_table(tape: &Tape) -> Table {
    let (mut loc, mut institution, mut progress) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let Some(block) = tape.first_block(Some(entry.value), b"institutions") else { continue };
            for item in tape.entries(block) {
                let name = tape.text(item.key).into_owned();
                loc.push(Some(location_id));
                progress.push(tape.to_float(Some(block), name.as_bytes()));
                institution.push(Some(name));
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("institution", Column::Str(institution));
    table.push("progress", Column::Float(progress));
    table
}

/// Per-location war state: last controller change (date), previous controller (country id), last looted (date).
fn location_war_table(tape: &Tape) -> Table {
    let (mut loc, mut changed, mut previous, mut looted) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            loc.push(Some(location_id));
            changed.push(tape.scalar_string(d, b"last_controller_change"));
            previous.push(tape.to_int(d, b"previous_controller"));
            looted.push(tape.scalar_string(d, b"looted"));
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("last_controller_change", Column::Str(changed));
    table.push("previous_controller", Column::Int(previous));
    table.push("looted", Column::Str(looted));
    table
}

/// Per-location state of the owner's hold on it: proximity (0..100) and how far it propagates, road to the capital,
/// prosperity, cultural/religious unity, the location's culture/religion, the owner's integration status (core,
/// integrated, conquered, ...), every core holder (space-joined country ids), last owner change, previous owner and
/// the current winter level (`winter`: mild / normal / severe, null without one).
fn location_state_table(tape: &Tape) -> Table {
    let mut loc = Vec::new();
    let (mut proximity, mut propagation, mut prosperity) = (Vec::new(), Vec::new(), Vec::new());
    let (mut cultural_unity, mut religious_unity) = (Vec::new(), Vec::new());
    let (mut road, mut cap_control) = (Vec::new(), Vec::new());
    let (mut culture, mut religion, mut integration, mut cores) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut owner_change, mut previous_owner) = (Vec::new(), Vec::new());
    let mut winter = Vec::new();
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let owner = tape.to_int(d, b"owner");
            loc.push(Some(location_id));
            proximity.push(tape.to_float(d, b"proximity"));
            propagation.push(tape.to_float(d, b"local_proximity_propagation"));
            prosperity.push(tape.to_float(d, b"prosperity"));
            cultural_unity.push(tape.to_float(d, b"cultural_unity"));
            religious_unity.push(tape.to_float(d, b"religious_unity"));
            road.push(Some(tape.to_bool(d, b"road_to_capital").unwrap_or(false)));
            cap_control.push(Some(tape.to_bool(d, b"cap_control").unwrap_or(false)));
            culture.push(tape.to_int(d, b"culture"));
            religion.push(tape.to_int(d, b"religion"));
            let mut status = None;
            if let Some(block) = tape.first_block(d, b"integration_data") {
                for item in tape.items(block) {
                    if tape.to_int(Some(*item), b"integration_owner") == owner && owner.is_some() {
                        status = tape.scalar_string(Some(*item), b"integration");
                    }
                }
            }
            integration.push(status);
            let holders: Vec<String> = tape
                .first(entry.value, b"cores")
                .filter(|id| tape.is_block(*id))
                .map(|id| tape.list_scalars(id).map(|v| v.to_scalar_string()).collect())
                .unwrap_or_default();
            cores.push(if holders.is_empty() { None } else { Some(holders.join(" ")) });
            owner_change.push(tape.scalar_string(d, b"last_owner_change"));
            previous_owner.push(tape.to_int(d, b"previous_owner"));
            winter.push(tape.scalar_string(d, b"winter"));
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("proximity", Column::Float(proximity));
    table.push("proximity_propagation", Column::Float(propagation));
    table.push("road_to_capital", Column::Bool(road));
    table.push("cap_control", Column::Bool(cap_control));
    table.push("prosperity", Column::Float(prosperity));
    table.push("cultural_unity", Column::Float(cultural_unity));
    table.push("religious_unity", Column::Float(religious_unity));
    table.push("culture_id", Column::Int(culture));
    table.push("religion_id", Column::Int(religion));
    table.push("integration", Column::Str(integration));
    table.push("cores", Column::Str(cores));
    table.push("last_owner_change", Column::Str(owner_change));
    table.push("previous_owner", Column::Int(previous_owner));
    table.push("winter", Column::Str(winter));
    table
}

/// Last month's population change per location, pop type and cause
/// (`population.pop_stats.<pop type>.changes.<cause>`, k people): Reproduction, Starvation, MigrationIn/Out,
/// PromotionIn/Out, DemotionIn/Out, Assimilation, Conversion, LeviesIn/Out, SlaveTrade, Disease, Events, ...
fn location_pop_changes_table(tape: &Tape) -> Table {
    let (mut loc, mut pop_type, mut cause, mut amount) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let population = tape.first_block(Some(entry.value), b"population");
            let Some(pop_stats) = tape.first_block(population, b"pop_stats") else { continue };
            for stat in tape.entries(pop_stats) {
                if !tape.is_block(stat.value) {
                    continue;
                }
                let Some(changes) = tape.first_block(Some(stat.value), b"changes") else { continue };
                let kind = tape.text(stat.key).into_owned();
                for change in tape.entries(changes) {
                    let Some(value) = tape.scalar(change.value).and_then(|v| v.to_float()) else { continue };
                    loc.push(Some(location_id));
                    pop_type.push(Some(kind.clone()));
                    cause.push(Some(tape.text(change.key).into_owned()));
                    amount.push(Some(value));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("pop_type", Column::Str(pop_type));
    table.push("cause", Column::Str(cause));
    table.push("amount", Column::Float(amount));
    table
}

/// Levies per location and pop type (`population.pop_stats.<pop type>.levies`, k men): one row per location and pop
/// type with levies above 0.
fn location_levies_table(tape: &Tape) -> Table {
    let (mut loc, mut pop_type, mut amount) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let population = tape.first_block(Some(entry.value), b"population");
            let Some(pop_stats) = tape.first_block(population, b"pop_stats") else { continue };
            for stat in tape.entries(pop_stats) {
                if !tape.is_block(stat.value) {
                    continue;
                }
                let Some(value) = tape.to_float(Some(stat.value), b"levies") else { continue };
                if value > 0.0 {
                    loc.push(Some(location_id));
                    pop_type.push(Some(tape.text(stat.key).into_owned()));
                    amount.push(Some(value));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("pop_type", Column::Str(pop_type));
    table.push("levies", Column::Float(amount));
    table
}

/// Last month's market migrations (`locations.*.population.last_months_migrations[]`): one row per migrating pop.
/// location_id (the source location), destination (location id), from_pop, pop_type, culture_id, religion_id,
/// amount (k people), allow (the room check let it move), keep_nationality.
fn migrations_table(tape: &Tape) -> Table {
    let (mut loc, mut dest, mut from_pop, mut pop_type) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut culture, mut religion, mut amount, mut allow, mut keep) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let population = tape.first_block(Some(entry.value), b"population");
            let Some(list) = tape.first_block(population, b"last_months_migrations") else { continue };
            for &item in tape.items(list) {
                if !tape.is_block(item) {
                    continue;
                }
                let m = Some(item);
                loc.push(Some(location_id));
                dest.push(tape.to_int(m, b"destination"));
                from_pop.push(tape.to_int(m, b"from_pop"));
                pop_type.push(tape.scalar_string(m, b"pop_type"));
                culture.push(tape.to_int(m, b"pop_culture"));
                religion.push(tape.to_int(m, b"pop_religion"));
                amount.push(tape.to_float(m, b"amount"));
                allow.push(Some(tape.to_bool(m, b"allow").unwrap_or(false)));
                keep.push(Some(tape.to_bool(m, b"keep_nationality").unwrap_or(false)));
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(loc));
    table.push("destination", Column::Int(dest));
    table.push("from_pop", Column::Int(from_pop));
    table.push("pop_type", Column::Str(pop_type));
    table.push("culture_id", Column::Int(culture));
    table.push("religion_id", Column::Int(religion));
    table.push("amount", Column::Float(amount));
    table.push("allow", Column::Bool(allow));
    table.push("keep_nationality", Column::Bool(keep));
    table
}

/// The market migration receivers (`market_manager.database.*.migration = { location ids }`): locations whose
/// migration attraction is above their market's average at the last monthly tick. market_id, location_id.
fn market_migration_receivers_table(tape: &Tape) -> Table {
    let (mut market, mut loc) = (Vec::new(), Vec::new());
    if let Some(database) = tape.first_block(Some(tape.root), b"database") {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(id) = key_int(tape, entry.key) else { continue };
            let Some(list) = tape.first_block(Some(entry.value), b"migration") else { continue };
            for value in tape.list_scalars(list) {
                if let Some(location) = value.to_int() {
                    market.push(Some(id));
                    loc.push(Some(location));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("market_id", Column::Int(market));
    table.push("location_id", Column::Int(loc));
    table
}

/// Disease outbreaks (`disease_outbreak_manager`). `disease_outbreaks`: one row per outbreak in `database`
/// (outbreak_id, disease, origin location, outbreak_date, died_out_date, locations_now, locations_ever,
/// max_sub_units). `disease_deaths`: `data[].countries[].deaths[]`, one row per disease, country and outbreak
/// (disease, country_id, outbreak_id, deaths; deaths in k people as the save keeps them). `disease_outbreak_locations`:
/// every location an outbreak ever reached (`database.*.locations_ever_affected`), outbreak_id and location_id.
/// `disease_location_state`: `data[].locations[]`, one row per disease and location the disease has a state in
/// (disease, location_id, date, origin, percent, resistance, stagnated_counter; the fixed-point numbers raw).
fn disease_tables(tape: Option<&Tape>) -> (Table, Table, Table, Table) {
    let (mut o_id, mut o_disease, mut o_origin, mut o_date) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut o_died, mut o_now, mut o_ever, mut o_max) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut d_disease, mut d_country, mut d_outbreak, mut d_deaths) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut l_outbreak, mut l_location) = (Vec::new(), Vec::new());
    let (mut s_disease, mut s_location, mut s_date, mut s_origin) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut s_percent, mut s_resistance, mut s_stagnated) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(tape) = tape {
        let count = |node: Option<NodeId>| -> Option<i64> {
            let node = node?;
            if tape.is_block(node) {
                Some(tape.list_scalars(node).count() as i64)
            } else {
                Some(1)
            }
        };
        if let Some(database) = tape.first_block(Some(tape.root), b"database") {
            for entry in tape.entries(database) {
                if !tape.is_block(entry.value) {
                    continue;
                }
                let Some(id) = key_int(tape, entry.key) else { continue };
                let d = Some(entry.value);
                let parameter = tape.first_block(d, b"parameter");
                o_id.push(Some(id));
                o_disease.push(tape.scalar_string(parameter, b"type"));
                o_origin.push(tape.to_int(parameter, b"origin"));
                o_date.push(tape.scalar_string(d, b"outbreak_date"));
                o_died.push(tape.scalar_string(d, b"died_out_date"));
                o_now.push(count(tape.first(entry.value, b"locations")).or(Some(0)));
                let ever = tape.first(entry.value, b"locations_ever_affected");
                o_ever.push(count(ever).or(Some(0)));
                if let Some(node) = ever {
                    if tape.is_block(node) {
                        for value in tape.list_scalars(node) {
                            if let Some(location) = value.to_int() {
                                l_outbreak.push(Some(id));
                                l_location.push(Some(location));
                            }
                        }
                    } else if let Some(location) = tape.scalar(node).and_then(|v| v.to_int()) {
                        l_outbreak.push(Some(id));
                        l_location.push(Some(location));
                    }
                }
                o_max.push(tape.to_int(d, b"max_sub_units"));
            }
        }
        if let Some(data) = tape.first_block(Some(tape.root), b"data") {
            for item in tape.items(data) {
                let block = Some(*item);
                let disease = tape.scalar_string(block, b"type");
                if let Some(states) = tape.first_block(block, b"locations") {
                    for state in tape.items(states) {
                        let x = Some(*state);
                        s_disease.push(disease.clone());
                        s_location.push(tape.to_int(x, b"location"));
                        s_date.push(tape.scalar_string(x, b"date"));
                        s_origin.push(tape.to_int(x, b"origin"));
                        s_percent.push(tape.to_int(x, b"percent"));
                        s_resistance.push(tape.to_int(x, b"resistance"));
                        s_stagnated.push(tape.to_int(x, b"stagnated_counter"));
                    }
                }
                let Some(countries) = tape.first_block(block, b"countries") else { continue };
                for country in tape.items(countries) {
                    let c = Some(*country);
                    let country_id = tape.to_int(c, b"county");
                    let Some(deaths) = tape.first_block(c, b"deaths") else { continue };
                    for death in tape.items(deaths) {
                        let x = Some(*death);
                        d_disease.push(disease.clone());
                        d_country.push(country_id);
                        d_outbreak.push(tape.to_int(x, b"disease_outbreak"));
                        d_deaths.push(tape.to_float(x, b"deaths"));
                    }
                }
            }
        }
    }
    let mut outbreaks = Table::new();
    outbreaks.push("outbreak_id", Column::Int(o_id));
    outbreaks.push("disease", Column::Str(o_disease));
    outbreaks.push("origin", Column::Int(o_origin));
    outbreaks.push("outbreak_date", Column::Str(o_date));
    outbreaks.push("died_out_date", Column::Str(o_died));
    outbreaks.push("locations_now", Column::Int(o_now));
    outbreaks.push("locations_ever", Column::Int(o_ever));
    outbreaks.push("max_sub_units", Column::Int(o_max));
    let mut deaths = Table::new();
    deaths.push("disease", Column::Str(d_disease));
    deaths.push("country_id", Column::Int(d_country));
    deaths.push("outbreak_id", Column::Int(d_outbreak));
    deaths.push("deaths", Column::Float(d_deaths));
    let mut locations = Table::new();
    locations.push("outbreak_id", Column::Int(l_outbreak));
    locations.push("location_id", Column::Int(l_location));
    let mut states = Table::new();
    states.push("disease", Column::Str(s_disease));
    states.push("location_id", Column::Int(s_location));
    states.push("date", Column::Str(s_date));
    states.push("origin", Column::Int(s_origin));
    states.push("percent", Column::Int(s_percent));
    states.push("resistance", Column::Int(s_resistance));
    states.push("stagnated_counter", Column::Int(s_stagnated));
    (outbreaks, deaths, locations, states)
}

/// Timed modifiers of every block in `database` (countries, provinces) or `locations` (locations), appended to
/// `rows`: (scope, id, modifier, start_date, end_date, size). `timed_modifiers.timed_modifiers` is a list of blocks.
fn timed_modifiers_rows(tape: &Tape, container: Option<NodeId>, scope: &str, rows: &mut TimedModifierRows) {
    let Some(container) = container else { return };
    for entry in tape.entries(container) {
        if !tape.is_block(entry.value) {
            continue;
        }
        let Some(owner_id) = key_int(tape, entry.key) else { continue };
        let outer = tape.first_block(Some(entry.value), b"timed_modifiers");
        let Some(list) = tape.first_block(outer, b"timed_modifiers") else { continue };
        for item in tape.items(list) {
            let d = Some(*item);
            rows.scope.push(Some(scope.to_string()));
            rows.id.push(Some(owner_id));
            rows.modifier.push(tape.scalar_string(d, b"modifier"));
            rows.start.push(tape.scalar_string(d, b"start_date"));
            rows.end.push(tape.scalar_string(d, b"date"));
            rows.size.push(tape.to_float(d, b"size"));
        }
    }
}

#[derive(Default)]
struct TimedModifierRows {
    scope: Vec<Option<String>>,
    id: Vec<Option<i64>>,
    modifier: Vec<Option<String>>,
    start: Vec<Option<String>>,
    end: Vec<Option<String>>,
    size: Vec<Option<f64>>,
}

impl TimedModifierRows {
    fn into_table(self) -> Table {
        let mut table = Table::new();
        table.push("scope", Column::Str(self.scope));
        table.push("id", Column::Int(self.id));
        table.push("modifier", Column::Str(self.modifier));
        table.push("start_date", Column::Str(self.start));
        table.push("end_date", Column::Str(self.end));
        table.push("size", Column::Float(self.size));
        table
    }
}

/// `disaster_manager.database`: disaster_id, type, owner (country id), start, status.
fn disasters_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut kind, mut owner, mut start, mut status) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            kind.push(tape.scalar_string(d, b"type"));
            owner.push(tape.to_int(d, b"owner"));
            start.push(tape.scalar_string(d, b"start"));
            status.push(tape.scalar_string(d, b"status"));
        }
    }
    let mut table = Table::new();
    table.push("disaster_id", Column::Int(id));
    table.push("type", Column::Str(kind));
    table.push("owner", Column::Int(owner));
    table.push("start", Column::Str(start));
    table.push("status", Column::Str(status));
    table
}

/// `cabinet_manager.database`: one row per cabinet seat and named target (a seat without targets gives one row with
/// empty target columns). cabinet_id, country_id (params.actor), character, action (implemented_government_action.object),
/// action_date, flag, target_type (prov, loc, ...), target_id (target.identity), target_location (target.location).
fn cabinet_actions_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut character, mut action, mut date) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut flag, mut ttype, mut tid, mut tloc) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            let act = tape.first_block(d, b"implemented_government_action");
            let params = tape.first_block(d, b"params");
            let mut targets: Vec<(Option<String>, Option<String>, Option<i64>, Option<i64>)> = Vec::new();
            if let Some(list) = tape.first_block(params, b"named_targets") {
                for &item in tape.items(list) {
                    if !tape.is_block(item) {
                        continue;
                    }
                    let target = tape.first_block(Some(item), b"target");
                    targets.push((tape.scalar_string(Some(item), b"flag"), tape.scalar_string(target, b"type"),
                                  tape.to_int(target, b"identity"), tape.to_int(target, b"location")));
                }
            }
            if targets.is_empty() {
                targets.push((None, None, None, None));
            }
            for (f, ty, ident, loc) in targets {
                id.push(key_int(tape, entry.key));
                country.push(tape.to_int(params, b"actor"));
                character.push(tape.to_int(d, b"character"));
                action.push(tape.scalar_string(act, b"object"));
                date.push(tape.scalar_string(act, b"date"));
                flag.push(f);
                ttype.push(ty);
                tid.push(ident);
                tloc.push(loc);
            }
        }
    }
    let mut table = Table::new();
    table.push("cabinet_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("character", Column::Int(character));
    table.push("action", Column::Str(action));
    table.push("action_date", Column::Str(date));
    table.push("flag", Column::Str(flag));
    table.push("target_type", Column::Str(ttype));
    table.push("target_id", Column::Int(tid));
    table.push("target_location", Column::Int(tloc));
    table
}

/// `work_of_art_manager.database`: one row per work of art, destroyed ones included (`destroyed_date` set).
/// `owner` (country id) is only written when it differs from the location's owner.
fn works_of_art_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut kind, mut location, mut origin, mut owner) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut quality, mut created, mut destroyed, mut key, mut artist) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            kind.push(tape.scalar_string(d, b"type"));
            location.push(tape.to_int(d, b"location"));
            origin.push(tape.to_int(d, b"origin"));
            owner.push(tape.to_int(d, b"owner"));
            quality.push(tape.to_float(d, b"quality"));
            created.push(tape.scalar_string(d, b"creation_date"));
            destroyed.push(tape.scalar_string(d, b"destroyed_date"));
            key.push(tape.scalar_string(d, b"key"));
            artist.push(tape.to_int(d, b"artist"));
        }
    }
    let mut table = Table::new();
    table.push("work_id", Column::Int(id));
    table.push("type", Column::Str(kind));
    table.push("location_id", Column::Int(location));
    table.push("origin_location_id", Column::Int(origin));
    table.push("owner", Column::Int(owner));
    table.push("quality", Column::Float(quality));
    table.push("creation_date", Column::Str(created));
    table.push("destroyed_date", Column::Str(destroyed));
    table.push("key", Column::Str(key));
    table.push("artist", Column::Int(artist));
    table
}

/// `townrights_manager.database`: town_right_id, location_id, type. Ids grow with every grant, so a right that was
/// revoked and granted again (or replaced) shows up under a new id.
fn town_rights_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut location, mut kind) = (Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            location.push(tape.to_int(d, b"location"));
            kind.push(tape.scalar_string(d, b"type"));
        }
    }
    let mut table = Table::new();
    table.push("town_right_id", Column::Int(id));
    table.push("location_id", Column::Int(location));
    table.push("type", Column::Str(kind));
    table
}

/// `industrypromotions_manager.database` (EU5 1.4 Promote Industry): industry_promotion_id, country_id, area,
/// type (industry_types key). One row per standing promotion; ids grow with every grant.
fn industry_promotions_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut area, mut kind) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            country.push(tape.to_int(d, b"country"));
            area.push(tape.scalar_string(d, b"area"));
            kind.push(tape.scalar_string(d, b"type"));
        }
    }
    let mut table = Table::new();
    table.push("industry_promotion_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("area", Column::Str(area));
    table.push("type", Column::Str(kind));
    table
}

/// `exploration_manager.database`: one row per running exploration. exploration_id, country_id, character_id (the
/// explorer), area (target area), from / to / location (location ids of the route and the explorer now), progress.
fn explorations_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut character, mut area) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut from, mut to, mut location, mut progress) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            country.push(tape.to_int(d, b"country"));
            character.push(tape.to_int(d, b"character"));
            area.push(tape.scalar_string(d, b"area"));
            from.push(tape.to_int(d, b"from"));
            to.push(tape.to_int(d, b"to"));
            location.push(tape.to_int(d, b"location"));
            progress.push(tape.to_float(d, b"progress"));
        }
    }
    let mut table = Table::new();
    table.push("exploration_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("character_id", Column::Int(character));
    table.push("area", Column::Str(area));
    table.push("from", Column::Int(from));
    table.push("to", Column::Int(to));
    table.push("location", Column::Int(location));
    table.push("progress", Column::Float(progress));
    table
}

/// Rows of the `expeditions` table: completed expeditions from the countries section, running ones from
/// `expedition_manager`. Both sections are parsed at different times, so the rows are collected here.
#[derive(Default)]
struct ExpeditionRows {
    expedition_id: Vec<Option<i64>>,
    country_id: Vec<Option<i64>>,
    expedition_type: Vec<Option<String>>,
    start: Vec<Option<String>>,
    end_date: Vec<Option<String>>,
    failed: Vec<Option<bool>>,
    location_id: Vec<Option<i64>>,
    leader: Vec<Option<i64>>,
    running: Vec<Option<bool>>,
    status: Vec<Option<String>>,
    path_length: Vec<Option<i64>>,
    path_index: Vec<Option<i64>>,
    waypoints: Vec<Option<i64>>,
    finds: Vec<Option<f64>>,
    areas: Vec<Option<f64>>,
    purse: Vec<Option<f64>>,
}

impl ExpeditionRows {
    /// `countries.database.*.completed_expeditions[]`: expedition_type, start, end_date, expedition_failed,
    /// leader, location. `failed` is false where the save omits it.
    fn completed(&mut self, tape: Option<&Tape>) {
        let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) else {
            return;
        };
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let Some(list) = tape.first_block(Some(entry.value), b"completed_expeditions") else { continue };
            for &item in tape.items(list) {
                if !tape.is_block(item) {
                    continue;
                }
                let d = Some(item);
                self.expedition_id.push(None);
                self.country_id.push(Some(country_id));
                self.expedition_type.push(tape.scalar_string(d, b"expedition_type"));
                self.start.push(tape.scalar_string(d, b"start"));
                self.end_date.push(tape.scalar_string(d, b"end_date"));
                self.failed.push(Some(tape.to_bool(d, b"expedition_failed").unwrap_or(false)));
                self.location_id.push(tape.to_int(d, b"location"));
                self.leader.push(tape.to_int(d, b"leader"));
                self.running.push(Some(false));
                self.status.push(None);
                self.path_length.push(None);
                self.path_index.push(None);
                self.waypoints.push(None);
                self.finds.push(None);
                self.areas.push(None);
                self.purse.push(None);
            }
        }
    }

    /// `expedition_manager.database.*` (entries `none` are freed slots): owner, expedition_type, start, leader,
    /// status, path (location ids; location_id = path[path_index], where the expedition is now), the count of
    /// dynamic_waypoints, and the mod's expedition variables pp_exp_finds, pp_exp_areas, pp_exp_purse.
    fn running(&mut self, tape: Option<&Tape>) {
        let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) else {
            return;
        };
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            let path: Vec<i64> = tape
                .first_block(d, b"path")
                .map(|b| tape.list_scalars(b).filter_map(|v| v.to_int()).collect())
                .unwrap_or_default();
            let path_index = tape.to_int(d, b"path_index");
            let mut vars = Vec::new();
            if let Some(block) = tape.first_block(d, b"variables") {
                collect_pp_variables(tape, block, &mut vars);
            }
            let var = |name: &str| vars.iter().rev().find(|(flag, _)| flag == name).map(|(_, v)| *v);
            self.expedition_id.push(key_int(tape, entry.key));
            self.country_id.push(tape.to_int(d, b"owner"));
            self.expedition_type.push(tape.scalar_string(d, b"expedition_type"));
            self.start.push(tape.scalar_string(d, b"start"));
            self.end_date.push(None);
            self.failed.push(None);
            self.location_id.push(
                path_index.and_then(|i| usize::try_from(i).ok()).and_then(|i| path.get(i).copied()),
            );
            self.leader.push(tape.to_int(d, b"leader"));
            self.running.push(Some(true));
            self.status.push(tape.scalar_string(d, b"status"));
            self.path_length.push(Some(path.len() as i64));
            self.path_index.push(path_index);
            self.waypoints.push(tape.first_block(d, b"dynamic_waypoints").map(|b| tape.list_scalars(b).count() as i64));
            self.finds.push(var("pp_exp_finds"));
            self.areas.push(var("pp_exp_areas"));
            self.purse.push(var("pp_exp_purse"));
        }
    }

    fn into_table(self) -> Table {
        let mut table = Table::new();
        table.push("expedition_id", Column::Int(self.expedition_id));
        table.push("country_id", Column::Int(self.country_id));
        table.push("expedition_type", Column::Str(self.expedition_type));
        table.push("start", Column::Str(self.start));
        table.push("end_date", Column::Str(self.end_date));
        table.push("failed", Column::Bool(self.failed));
        table.push("location_id", Column::Int(self.location_id));
        table.push("leader", Column::Int(self.leader));
        table.push("running", Column::Bool(self.running));
        table.push("status", Column::Str(self.status));
        table.push("path_length", Column::Int(self.path_length));
        table.push("path_index", Column::Int(self.path_index));
        table.push("waypoints", Column::Int(self.waypoints));
        table.push("finds", Column::Float(self.finds));
        table.push("areas", Column::Float(self.areas));
        table.push("purse", Column::Float(self.purse));
        table
    }
}

/// `colony_manager.database`: one row per colonial charter. colony_id, country_id, prov (target province key), target
/// (location id being settled), months, migrations (number of additional_migrations entries).
fn colonies_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut prov, mut target) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut months, mut migrations) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            country.push(tape.to_int(d, b"country"));
            prov.push(tape.scalar_string(d, b"prov"));
            target.push(tape.to_int(d, b"target"));
            months.push(tape.to_int(d, b"months"));
            migrations.push(tape.first_block(d, b"additional_migrations").map(|b| tape.entries(b).len() as i64));
        }
    }
    let mut table = Table::new();
    table.push("colony_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("prov", Column::Str(prov));
    table.push("target", Column::Int(target));
    table.push("months", Column::Int(months));
    table.push("migrations", Column::Int(migrations));
    table
}

/// `character_db.database`: living characters that are explorers (`explorer_trait`) or lead an exploration. character_id,
/// country_id, explorer_trait, exploration (exploration id), exploration_construction (construction id), adm, dip, mil,
/// birth_date.
fn explorers_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut trait_, mut exploration) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut construction, mut adm, mut dip, mut mil, mut birth) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            if tape.first_block(d, b"death_data").is_some() {
                continue;
            }
            let alive = tape.first_block(d, b"alive_data");
            let t = tape.scalar_string(d, b"explorer_trait");
            let e = tape.to_int(alive, b"exploration");
            let c = tape.to_int(alive, b"exploration_construction");
            if t.is_none() && e.is_none() && c.is_none() {
                continue;
            }
            id.push(key_int(tape, entry.key));
            country.push(tape.to_int(d, b"country"));
            trait_.push(t);
            exploration.push(e);
            construction.push(c);
            adm.push(tape.to_float(d, b"adm"));
            dip.push(tape.to_float(d, b"dip"));
            mil.push(tape.to_float(d, b"mil"));
            birth.push(tape.scalar_string(d, b"birth_date"));
        }
    }
    let mut table = Table::new();
    table.push("character_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("explorer_trait", Column::Str(trait_));
    table.push("exploration", Column::Int(exploration));
    table.push("exploration_construction", Column::Int(construction));
    table.push("adm", Column::Float(adm));
    table.push("dip", Column::Float(dip));
    table.push("mil", Column::Float(mil));
    table.push("birth_date", Column::Str(birth));
    table
}

/// `character_db.database`: living artists. character_id, country_id, artist (kind), skill, work (the type in
/// progress, null when idle), progress (0..1), quality (planned quality of the work in progress), birth_date.
fn artists_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut kind, mut skill) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut work, mut progress, mut quality, mut birth) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            if tape.first_block(d, b"death_data").is_some() {
                continue;
            }
            let a = tape.scalar_string(d, b"artist");
            if a.is_none() {
                continue;
            }
            let data = tape.first_block(d, b"artist_data");
            id.push(key_int(tape, entry.key));
            country.push(tape.to_int(d, b"country"));
            kind.push(a);
            skill.push(tape.to_float(data, b"artist_skill"));
            work.push(tape.scalar_string(data, b"work_of_art"));
            progress.push(tape.to_float(data, b"art_progress"));
            quality.push(tape.to_float(data, b"art_quality"));
            birth.push(tape.scalar_string(d, b"birth_date"));
        }
    }
    let mut table = Table::new();
    table.push("character_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("artist", Column::Str(kind));
    table.push("skill", Column::Float(skill));
    table.push("work", Column::Str(work));
    table.push("progress", Column::Float(progress));
    table.push("quality", Column::Float(quality));
    table.push("birth_date", Column::Str(birth));
    table
}

/// `subunit_manager.database`: one row per regiment or ship. subunit_id, owner, controller, unit (the army or fleet
/// it serves in), type (unit_types key), strength (0..1; the save leaves it out at full strength, so missing = 1),
/// morale, experience, home (location the subunit was raised in), levy (it lists the pops it was raised from: a
/// levy, not a regular), mercenary (the mercenary company id, else null), demand (its goods demand, e.g.
/// early_heavy_infantry_maintenance), missing_goods (sum of its missing.<good> shares).
fn subunits_table(tape: Option<&Tape>) -> Table {
    let mut id = Vec::new();
    let (mut owner, mut controller, mut unit, mut kind) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut strength, mut morale, mut experience, mut home) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut levy, mut mercenary, mut demand, mut missing_goods) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            id.push(key_int(tape, entry.key));
            owner.push(tape.to_int(d, b"owner"));
            controller.push(tape.to_int(d, b"controller"));
            unit.push(tape.to_int(d, b"unit"));
            kind.push(tape.scalar_string(d, b"type"));
            strength.push(Some(tape.to_float(d, b"strength").unwrap_or(1.0)));
            morale.push(tape.to_float(d, b"morale"));
            experience.push(tape.to_float(d, b"experience"));
            home.push(tape.to_int(d, b"home"));
            levy.push(Some(tape.first(entry.value, b"levies").is_some()));
            mercenary.push(tape.to_int(d, b"mercenary"));
            let missing = tape.first_block(d, b"missing");
            demand.push(tape.scalar_string(missing, b"demand"));
            let mut short = None;
            if let Some(block) = missing {
                for good in tape.entries(block) {
                    if let Some(value) = tape.to_float(missing, tape.raw(good.key)) {
                        short = Some(short.unwrap_or(0.0) + value);
                    }
                }
            }
            missing_goods.push(short);
        }
    }
    let mut table = Table::new();
    table.push("subunit_id", Column::Int(id));
    table.push("owner", Column::Int(owner));
    table.push("controller", Column::Int(controller));
    table.push("unit", Column::Int(unit));
    table.push("type", Column::Str(kind));
    table.push("strength", Column::Float(strength));
    table.push("morale", Column::Float(morale));
    table.push("experience", Column::Float(experience));
    table.push("home", Column::Int(home));
    table.push("levy", Column::Bool(levy));
    table.push("mercenary", Column::Int(mercenary));
    table.push("demand", Column::Str(demand));
    table.push("missing_goods", Column::Float(missing_goods));
    table
}

/// `language_manager.power` (language, power 0..1 relative to the top language) and `culture_manager.database`
/// (culture_id, culture, language: the culture's language or dialect key as saved).
fn language_tables(body: &[u8], sections: &HashMap<String, SectionValue>) -> Result<(Table, Table)> {
    let mut language = Vec::new();
    let mut power = Vec::new();
    if let Some(SectionValue::Block { start, end }) = sections.get("language_manager") {
        let tape = Tape::parse(body, *start, *end).context("parsing section language_manager")?;
        if let Some(block) = tape.first_block(Some(tape.root), b"power") {
            for entry in tape.entries(block) {
                language.push(Some(tape.text(entry.key).into_owned()));
                power.push(tape.scalar(entry.value).and_then(|v| v.to_float()));
            }
        }
    }
    let mut culture_id = Vec::new();
    let mut culture = Vec::new();
    let mut culture_language = Vec::new();
    if let Some(SectionValue::Block { start, end }) = sections.get("culture_manager") {
        let tape = Tape::parse(body, *start, *end).context("parsing section culture_manager")?;
        if let Some(database) = tape.first_block(Some(tape.root), b"database") {
            for entry in tape.entries(database) {
                if !tape.is_block(entry.value) {
                    continue;
                }
                let Some(id) = key_int(&tape, entry.key) else { continue };
                let block = Some(entry.value);
                culture_id.push(Some(id));
                culture.push(tape.scalar_string(block, b"culture_definition"));
                culture_language.push(tape.scalar_string(block, b"language"));
            }
        }
    }
    let mut languages = Table::new();
    languages.push("language", Column::Str(language));
    languages.push("power", Column::Float(power));
    let mut cultures = Table::new();
    cultures.push("culture_id", Column::Int(culture_id));
    cultures.push("culture", Column::Str(culture));
    cultures.push("language", Column::Str(culture_language));
    Ok((languages, cultures))
}

/// `road_network.roads`: one row per road (from, to: location ids; type: road type key).
fn roads_table(body: &[u8], sections: &HashMap<String, SectionValue>) -> Result<Table> {
    let mut from = Vec::new();
    let mut to = Vec::new();
    let mut kind = Vec::new();
    if let Some(SectionValue::Block { start, end }) = sections.get("road_network") {
        let tape = Tape::parse(body, *start, *end).context("parsing section road_network")?;
        if let Some(roads) = tape.first_block(Some(tape.root), b"roads") {
            for item in tape.items(roads).iter().copied().chain(tape.entries(roads).iter().map(|e| e.value)) {
                if !tape.is_block(item) {
                    continue;
                }
                let block = Some(item);
                from.push(tape.to_int(block, b"from"));
                to.push(tape.to_int(block, b"to"));
                kind.push(tape.scalar_string(block, b"type"));
            }
        }
    }
    let mut table = Table::new();
    table.push("from", Column::Int(from));
    table.push("to", Column::Int(to));
    table.push("type", Column::Str(kind));
    Ok(table)
}

/// One row per pop: the location that lists it (`population.pops`) and its fields from the population section.
fn pops_table(tape: &Tape, pops: &HashMap<i64, Pop>) -> Table {
    let mut pop_id = Vec::new();
    let mut location = Vec::new();
    let mut pop_type = Vec::new();
    let mut size = Vec::new();
    let mut culture = Vec::new();
    let mut religion = Vec::new();
    let mut estate = Vec::new();
    let mut status = Vec::new();
    let mut satisfaction = Vec::new();
    let mut literacy = Vec::new();
    if let Some(locations) = tape.first_block(Some(tape.root), b"locations") {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let Some(list) = pops_block(tape, entry.value) else { continue };
            for value in tape.list_scalars(list) {
                let Some(id) = value.to_int() else { continue };
                let pop = pops.get(&id);
                pop_id.push(Some(id));
                location.push(Some(location_id));
                pop_type.push(pop.and_then(|p| p.pop_type.clone()));
                size.push(pop.and_then(|p| p.size));
                culture.push(pop.and_then(|p| p.culture));
                religion.push(pop.and_then(|p| p.religion));
                estate.push(pop.and_then(|p| p.estate.clone()));
                status.push(pop.and_then(|p| p.status.clone()));
                satisfaction.push(pop.and_then(|p| p.satisfaction));
                literacy.push(pop.and_then(|p| p.literacy));
            }
        }
    }
    let mut table = Table::new();
    table.push("pop_id", Column::Int(pop_id));
    table.push("location_id", Column::Int(location));
    table.push("pop_type", Column::Str(pop_type));
    table.push("size", Column::Float(size));
    table.push("culture_id", Column::Int(culture));
    table.push("religion_id", Column::Int(religion));
    table.push("estate", Column::Str(estate));
    table.push("status", Column::Str(status));
    table.push("satisfaction", Column::Float(satisfaction));
    table.push("literacy", Column::Float(literacy));
    table
}

/// `religion_manager.database`: religion_id, religion (definition key), group.
fn religions_table(body: &[u8], sections: &HashMap<String, SectionValue>) -> Result<Table> {
    let mut id = Vec::new();
    let mut religion = Vec::new();
    let mut group = Vec::new();
    if let Some(SectionValue::Block { start, end }) = sections.get("religion_manager") {
        let tape = Tape::parse(body, *start, *end).context("parsing section religion_manager")?;
        if let Some(database) = tape.first_block(Some(tape.root), b"database") {
            for entry in tape.entries(database) {
                if !tape.is_block(entry.value) {
                    continue;
                }
                let Some(key) = key_int(&tape, entry.key) else { continue };
                let block = Some(entry.value);
                id.push(Some(key));
                religion.push(tape.scalar_string(block, b"definition"));
                group.push(tape.scalar_string(block, b"group"));
            }
        }
    }
    let mut table = Table::new();
    table.push("religion_id", Column::Int(id));
    table.push("religion", Column::Str(religion));
    table.push("group", Column::Str(group));
    Ok(table)
}

fn locations_table(
    tape: &Tape,
    slugs: &HashMap<i64, String>,
    pops: &HashMap<i64, Pop>,
) -> LocationsOut {
    let root = Some(tape.root);
    let locations = tape.first_block(root, b"locations");
    let any_sized = pops.values().any(|p| p.size.is_some());
    let mut id = Vec::new();
    let mut slug = Vec::new();
    let mut owner = Vec::new();
    let mut controller = Vec::new();
    let mut market = Vec::new();
    let mut second_market = Vec::new();
    let mut market_access = Vec::new();
    let mut market_attraction = Vec::new();
    let mut second_market_access = Vec::new();
    let mut language = Vec::new();
    let mut market_parent = Vec::new();
    let mut province = Vec::new();
    let mut development = Vec::new();
    let mut control = Vec::new();
    let mut tax = Vec::new();
    let mut possible_tax = Vec::new();
    let mut total_population = Vec::new();
    let mut rank = Vec::new();
    let mut raw_material = Vec::new();
    let mut max_workers = Vec::new();
    let mut rgo_employed = Vec::new();
    let mut unemployed_total = Vec::new();
    let mut population: Vec<Vec<Option<f64>>> = vec![Vec::new(); 9];
    let mut employed: Vec<Vec<Option<f64>>> = vec![Vec::new(); 8];
    let mut unemployed: Vec<Vec<Option<f64>>> = vec![Vec::new(); 8];
    let mut market_by_location = HashMap::new();
    if let Some(locations) = locations {
        for entry in tape.entries(locations) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(location_id) = key_int(tape, entry.key) else { continue };
            let data = Some(entry.value);
            let rgo = pop_stat_by_pop(tape, entry.value, b"employed_in_rgo");
            let jobless = unemployed_by_pop(tape, entry.value);
            let by_type = location_population_by_type(tape, entry.value, pops);
            let market_id = tape.to_int(data, b"market");
            if let Some(m) = market_id {
                market_by_location.insert(location_id, m);
            }
            id.push(Some(location_id));
            slug.push(slugs.get(&location_id).cloned());
            owner.push(tape.to_int(data, b"owner"));
            controller.push(tape.to_int(data, b"controller"));
            market.push(market_id);
            second_market.push(tape.to_int(data, b"second_best_market"));
            market_access.push(tape.to_float(data, b"market_access"));
            market_attraction.push(tape.to_float(data, b"market_attraction"));
            second_market_access.push(tape.to_float(data, b"second_best_market_access"));
            language.push(tape.scalar_string(data, b"language"));
            market_parent.push(tape.to_int(data, b"market_parent"));
            province.push(tape.to_int(data, b"province"));
            development.push(tape.to_float(data, b"development"));
            control.push(tape.to_float(data, b"control"));
            tax.push(tape.to_float(data, b"tax"));
            possible_tax.push(tape.to_float(data, b"possible_tax"));
            total_population.push(location_population(tape, entry.value, pops, any_sized));
            rank.push(tape.scalar_string(data, b"rank"));
            raw_material.push(tape.scalar_string(data, b"raw_material"));
            max_workers.push(tape.to_float(data, b"max_raw_material_workers"));
            rgo_employed.push(Some(rgo.sum()));
            unemployed_total.push(Some(jobless.sum()));
            for (column, value) in population.iter_mut().zip(by_type) {
                column.push(Some(value));
            }
            for (index, pop_type) in POP_TYPES.iter().enumerate() {
                employed[index].push(Some(rgo.get(pop_type)));
                unemployed[index].push(Some(jobless.get(pop_type)));
            }
        }
    }
    let mut table = Table::new();
    table.push("location_id", Column::Int(id));
    table.push("slug", Column::Str(slug));
    table.push("owner", Column::Int(owner));
    table.push("controller", Column::Int(controller));
    table.push("market_id", Column::Int(market));
    table.push("second_best_market_id", Column::Int(second_market));
    table.push("market_access", Column::Float(market_access));
    table.push("market_attraction", Column::Float(market_attraction));
    table.push("second_best_market_access", Column::Float(second_market_access));
    table.push("language", Column::Str(language));
    table.push("market_parent", Column::Int(market_parent));
    table.push("province", Column::Int(province));
    table.push("development", Column::Float(development));
    table.push("control", Column::Float(control));
    table.push("tax", Column::Float(tax));
    table.push("possible_tax", Column::Float(possible_tax));
    table.push("total_population", Column::Float(total_population));
    table.push("rank", Column::Str(rank));
    table.push("raw_material", Column::Str(raw_material));
    table.push("max_raw_material_workers", Column::Float(max_workers));
    table.push("rgo_employed", Column::Float(rgo_employed));
    table.push("unemployed_total", Column::Float(unemployed_total));
    let mut population = population.into_iter();
    for pop_type in POP_TYPES {
        table.push(&format!("population_{pop_type}"), Column::Float(population.next().unwrap()));
    }
    table.push("population_unknown", Column::Float(population.next().unwrap()));
    for (index, pop_type) in POP_TYPES.iter().enumerate() {
        table.push(&format!("employed_{pop_type}"), Column::Float(std::mem::take(&mut employed[index])));
    }
    for (index, pop_type) in POP_TYPES.iter().enumerate() {
        table.push(&format!("unemployed_{pop_type}"), Column::Float(std::mem::take(&mut unemployed[index])));
    }
    LocationsOut { table, market_by_location }
}

/// One row per (market, country) merchant block (market_manager.database.*.merchant): trade capacity the country has
/// in that market, how much of it its trades use, and its trade power.
fn merchants_table(tape: &Tape) -> Table {
    let (mut market, mut country, mut capacity, mut used) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut power, mut original_capacity, mut original_power) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(database) = tape.first_block(Some(tape.root), b"database") {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(id) = key_int(tape, entry.key) else { continue };
            for m in tape.values(entry.value, b"merchant") {
                if !tape.is_block(m) {
                    continue;
                }
                let b = Some(m);
                market.push(Some(id));
                country.push(tape.to_int(b, b"country"));
                capacity.push(tape.to_float(b, b"capacity"));
                used.push(tape.to_float(b, b"used"));
                power.push(tape.to_float(b, b"power"));
                original_capacity.push(tape.to_float(b, b"original_capacity"));
                original_power.push(tape.to_float(b, b"original_power"));
            }
        }
    }
    let mut table = Table::new();
    table.push("market_id", Column::Int(market));
    table.push("country_id", Column::Int(country));
    table.push("capacity", Column::Float(capacity));
    table.push("used", Column::Float(used));
    table.push("power", Column::Float(power));
    table.push("original_capacity", Column::Float(original_capacity));
    table.push("original_power", Column::Float(original_power));
    table
}

fn markets_tables(tape: &Tape, slugs: &HashMap<i64, String>) -> (Table, Table) {
    let database = tape.first_block(Some(tape.root), b"database");
    let float_fields: [(&str, &[u8]); 10] = [
        ("food", b"food"),
        ("food_max", b"max"),
        ("price", b"price"),
        ("food_consumption", b"food_consumption"),
        ("food_supply", b"food_supply"),
        ("food_not_traded", b"food_not_traded"),
        ("missing", b"missing"),
        ("population", b"population"),
        ("capacity", b"capacity"),
        ("average_migration_attraction", b"average_migration_attraction"),
    ];
    let good_fields: [&str; 11] = [
        "price", "supply", "demand", "stockpile", "total_taken", "possible", "impact", "priority",
        "allowed_export_amount", "last_month", "locations_with_this_as_raw_material",
    ];
    let mut market_id = Vec::new();
    let mut center = Vec::new();
    let mut center_slug = Vec::new();
    let mut market_language = Vec::new();
    let mut market_floats: Vec<Vec<Option<f64>>> = vec![Vec::new(); float_fields.len()];
    let mut g_market = Vec::new();
    let mut g_slug = Vec::new();
    let mut g_good = Vec::new();
    let mut g_fields: Vec<Vec<Option<f64>>> = vec![Vec::new(); good_fields.len()];
    let mut g_net = Vec::new();
    let mut buckets: HashMap<String, Vec<Option<f64>>> = HashMap::new();
    let mut good_rows = 0usize;
    if let Some(database) = database {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(id) = key_int(tape, entry.key) else { continue };
            let market = Some(entry.value);
            let center_id = tape.to_int(market, b"center");
            let slug = slugs.get(&int_or_minus_one(center_id)).cloned();
            market_id.push(Some(id));
            center.push(center_id);
            center_slug.push(slug.clone());
            market_language.push(tape.scalar_string(market, b"language"));
            for (column, (_, key)) in market_floats.iter_mut().zip(float_fields.iter()) {
                column.push(tape.to_float(market, key));
            }
            let Some(goods) = tape.first_block(market, b"goods") else { continue };
            for good in tape.entries(goods) {
                if !tape.is_block(good.value) {
                    continue;
                }
                let data = Some(good.value);
                g_market.push(Some(id));
                g_slug.push(slug.clone());
                g_good.push(Some(tape.text(good.key).into_owned()));
                let mut values = Vec::with_capacity(good_fields.len());
                for (column, key) in g_fields.iter_mut().zip(good_fields.iter()) {
                    let value = tape.to_float(data, key.as_bytes());
                    values.push(value);
                    column.push(value);
                }
                let (supply, demand) = (values[1], values[2]);
                g_net.push(match (supply, demand) {
                    (Some(s), Some(d)) => Some(s - d),
                    _ => None,
                });
                for prefix in ["supplied", "demanded", "taken"] {
                    let Some(bucket) = tape.first_block(data, prefix.as_bytes()) else { continue };
                    for category in tape.entries(bucket) {
                        let column = format!("{prefix}_{}", tape.text(category.key));
                        let value = tape.scalar(category.value).and_then(|s| s.to_float());
                        let cells = buckets.entry(column).or_insert_with(|| vec![None; good_rows]);
                        if cells.len() == good_rows + 1 {
                            cells[good_rows] = value; // duplicate key in one row: last wins
                        } else {
                            cells.push(value);
                        }
                    }
                }
                good_rows += 1;
                for cells in buckets.values_mut() {
                    if cells.len() < good_rows {
                        cells.push(None);
                    }
                }
            }
        }
    }
    let mut markets = Table::new();
    markets.push("market_id", Column::Int(market_id));
    markets.push("center_location_id", Column::Int(center));
    markets.push("market_center_slug", Column::Str(center_slug));
    markets.push("language", Column::Str(market_language));
    for ((name, _), column) in float_fields.iter().zip(market_floats) {
        markets.push(name, Column::Float(column));
    }
    let mut goods = Table::new();
    goods.push("market_id", Column::Int(g_market));
    goods.push("market_center_slug", Column::Str(g_slug));
    goods.push("good_id", Column::Str(g_good));
    let mut g_fields = g_fields.into_iter();
    let price = g_fields.next().unwrap();
    let supply = g_fields.next().unwrap();
    let demand = g_fields.next().unwrap();
    goods.push("price", Column::Float(price));
    goods.push("supply", Column::Float(supply));
    goods.push("demand", Column::Float(demand));
    goods.push("net", Column::Float(g_net));
    for (name, column) in good_fields[3..].iter().zip(g_fields) {
        goods.push(name, Column::Float(column));
    }
    let names: BTreeSet<String> = buckets.keys().cloned().collect();
    for name in names {
        let cells = buckets.remove(&name).unwrap();
        goods.push(&name, Column::Float(cells));
    }
    (markets, goods)
}

fn buildings_table(tape: &Tape, slugs: &HashMap<i64, String>, market_by_location: &HashMap<i64, i64>) -> Table {
    let database = tape.first_block(Some(tape.root), b"database");
    let mut id = Vec::new();
    let mut building_type = Vec::new();
    let mut location = Vec::new();
    let mut location_slug = Vec::new();
    let mut market = Vec::new();
    let mut owner = Vec::new();
    let mut level = Vec::new();
    let mut max_level = Vec::new();
    let mut employed = Vec::new();
    let mut employment = Vec::new();
    let mut open = Vec::new();
    let mut subsidized = Vec::new();
    let mut upkeep = Vec::new();
    let mut profit = Vec::new();
    let mut establishment = Vec::new();
    let mut candidates = Vec::new();
    if let Some(database) = database {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(building_id) = key_int(tape, entry.key) else { continue };
            let data = Some(entry.value);
            let location_id = tape.to_int(data, b"location");
            // `_scalar_string(type) or _scalar_string(building)`: the second operand as-is
            let kind = match tape.scalar_string(data, b"type") {
                Some(s) if !s.is_empty() => Some(s),
                _ => tape.scalar_string(data, b"building"),
            };
            let key = int_or_minus_one(location_id);
            id.push(Some(building_id));
            building_type.push(kind);
            location.push(location_id);
            location_slug.push(slugs.get(&key).cloned());
            market.push(market_by_location.get(&key).copied());
            owner.push(tape.to_int(data, b"owner"));
            level.push(Some(or_zero(tape.to_float(data, b"level"))));
            max_level.push(tape.to_float(data, b"max_level"));
            employed.push(tape.to_float(data, b"employed"));
            employment.push(tape.to_float(data, b"employment"));
            open.push(tape.to_bool(data, b"open"));
            subsidized.push(tape.to_bool(data, b"subsidized"));
            upkeep.push(tape.to_float(data, b"upkeep"));
            profit.push(tape.to_float(data, b"last_months_profit"));
            establishment.push(tape.to_float(data, b"establishment_progress"));
            candidates.push(
                tape.entries(entry.value)
                    .iter()
                    .filter(|e| !RESERVED_BUILDING_KEYS.iter().any(|k| tape.key_is(e.key, k)))
                    .map(|e| tape.text(e.key).into_owned())
                    .collect(),
            );
        }
    }
    let mut table = Table::new();
    table.push("building_id", Column::Int(id));
    table.push("building_type", Column::Str(building_type));
    table.push("location_id", Column::Int(location));
    table.push("location_slug", Column::Str(location_slug));
    table.push("market_id", Column::Int(market));
    table.push("owner", Column::Int(owner));
    table.push("level", Column::Float(level));
    table.push("max_level", Column::Float(max_level));
    table.push("employed", Column::Float(employed));
    table.push("employment", Column::Float(employment));
    table.push("open", Column::Bool(open));
    table.push("subsidized", Column::Bool(subsidized));
    table.push("upkeep", Column::Float(upkeep));
    table.push("last_months_profit", Column::Float(profit));
    table.push("establishment_progress", Column::Float(establishment));
    table.push("method_candidates", Column::StrList(candidates));
    table
}

/// One row per production method entry of a building with its saved `input` (the method's access to input goods,
/// "Access to Input Goods" in the Amount Produced tooltip).
fn building_method_inputs_table(tape: &Tape) -> Table {
    let database = tape.first_block(Some(tape.root), b"database");
    let (mut id, mut method, mut input) = (Vec::new(), Vec::new(), Vec::new());
    if let Some(database) = database {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(building_id) = key_int(tape, entry.key) else { continue };
            for e in tape.entries(entry.value) {
                if RESERVED_BUILDING_KEYS.iter().any(|k| tape.key_is(e.key, k)) || !tape.is_block(e.value) {
                    continue;
                }
                id.push(Some(building_id));
                method.push(Some(tape.text(e.key).into_owned()));
                input.push(tape.to_float(Some(e.value), b"input"));
            }
        }
    }
    let mut table = Table::new();
    table.push("building_id", Column::Int(id));
    table.push("method", Column::Str(method));
    table.push("input", Column::Float(input));
    table
}

/// One row per entry of a country's AI building queue, in queue order (`position`). `utility` is the raw save
/// value (an integer; its scale is not known yet).
fn building_candidates_table(tape: Option<&Tape>) -> Table {
    let (mut country, mut kind, mut location, mut location_to) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut utility, mut iteration, mut rank, mut road, mut position) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let memory = tape.first_block(Some(entry.value), b"ai_memory");
            let Some(candidates) = tape.first_block(memory, b"building_candidates") else { continue };
            for (i, item) in tape.items(candidates).iter().enumerate() {
                if !tape.is_block(*item) {
                    continue;
                }
                let d = Some(*item);
                country.push(Some(country_id));
                kind.push(tape.scalar_string(d, b"building_type"));
                location.push(tape.to_int(d, b"location"));
                location_to.push(tape.to_int(d, b"location_to"));
                utility.push(tape.to_int(d, b"utility"));
                iteration.push(tape.to_int(d, b"iteration"));
                rank.push(tape.scalar_string(d, b"rank"));
                road.push(tape.scalar_string(d, b"road_type"));
                position.push(Some(i as i64));
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(country));
    table.push("building_type", Column::Str(kind));
    table.push("location_id", Column::Int(location));
    table.push("location_to", Column::Int(location_to));
    table.push("utility", Column::Int(utility));
    table.push("iteration", Column::Int(iteration));
    table.push("rank", Column::Str(rank));
    table.push("road_type", Column::Str(road));
    table.push("position", Column::Int(position));
    table
}

/// Per country: treasury, economy and the AI building queue timers (ai_memory.building_ai_next_update/clear).
/// `countries.database.*.variables`: every `pp_*` script variable of a country (value as saved / 100000).
fn country_variables_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut name, mut value) = (Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let Some(vars) = tape.first_block(Some(entry.value), b"variables") else { continue };
            let mut out = Vec::new();
            collect_pp_variables(tape, vars, &mut out);
            for (flag, v) in out {
                id.push(Some(country_id));
                name.push(Some(flag));
                value.push(Some(v));
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("name", Column::Str(name));
    table.push("value", Column::Float(value));
    table
}

/// `provinces.database.*.variables`: every `pp_*` script variable of a province as (province id, flag, value as saved
/// / 100000; a variable at 0 has no value in the save and is not listed). The Tavern keeps the province's food balance
/// averaged over 36 months in `pp_tav_bal_avg` (also the `pp_tav_bal_avg` column of `province_food`).
fn province_variable_rows(tape: Option<&Tape>) -> Vec<(i64, String, f64)> {
    let mut out = Vec::new();
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(province_id) = key_int(tape, entry.key) else { continue };
            let Some(vars) = tape.first_block(Some(entry.value), b"variables") else { continue };
            let mut found = Vec::new();
            collect_pp_variables(tape, vars, &mut found);
            for (flag, v) in found {
                out.push((province_id, flag, v));
            }
        }
    }
    out
}

fn province_variables_table(rows: &[(i64, String, f64)]) -> Table {
    let mut table = Table::new();
    table.push("province_id", Column::Int(rows.iter().map(|r| Some(r.0)).collect()));
    table.push("name", Column::Str(rows.iter().map(|r| Some(r.1.clone())).collect()));
    table.push("value", Column::Float(rows.iter().map(|r| Some(r.2)).collect()));
    table
}

/// `countries.database.*.government`: one row per implemented privilege (`implemented_privileges[]`, slot null) and
/// per implemented law (`implemented_laws.<law>`, slot = law key): object (privilege / policy) and the date it was
/// set. Kept in the final tables since 2026-12-04 (the start food model reads the privileges and law policies).
fn country_government_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut kind, mut slot, mut object, mut date) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let government = tape.first_block(Some(entry.value), b"government");
            if let Some(block) = tape.first_block(government, b"implemented_privileges") {
                for item in tape.items(block) {
                    if !tape.is_block(*item) {
                        continue;
                    }
                    id.push(Some(country_id));
                    kind.push(Some("privilege".to_string()));
                    slot.push(None);
                    object.push(tape.scalar_string(Some(*item), b"object"));
                    date.push(tape.scalar_string(Some(*item), b"date"));
                }
            }
            if let Some(block) = tape.first_block(government, b"implemented_laws") {
                for law in tape.entries(block) {
                    if !tape.is_block(law.value) {
                        continue;
                    }
                    id.push(Some(country_id));
                    kind.push(Some("law".to_string()));
                    slot.push(Some(tape.text(law.key).into_owned()));
                    object.push(tape.scalar_string(Some(law.value), b"object"));
                    date.push(tape.scalar_string(Some(law.value), b"date"));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("kind", Column::Str(kind));
    table.push("slot", Column::Str(slot));
    table.push("object", Column::Str(object));
    table.push("date", Column::Str(date));
    table
}

/// `countries.database.*.researched_advances`: one row per (country, researched advance).
fn country_advances_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut advance) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let Some(block) = tape.first_block(Some(entry.value), b"researched_advances") else { continue };
            for item in tape.entries(block) {
                id.push(Some(country_id));
                advance.push(Some(tape.text(item.key).into_owned()));
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("advance", Column::Str(advance));
    table
}

/// `countries.database.*.area_preferences`: one row per (country, area preference name) (AI conquest/exploration
/// preferences, definitions in common/area_preferences).
fn country_area_preferences_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut preference) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let Some(block) = tape.first_block(Some(entry.value), b"area_preferences") else { continue };
            for value in tape.list_scalars(block) {
                id.push(Some(country_id));
                preference.push(Some(value.to_scalar_string()));
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("preference", Column::Str(preference));
    table
}

/// `countries.database.*.ai_memory.ai_conquer_desires` and `.potential_expansion_targets` (the AI's conquer desire
/// map; raw extract only, not in the derived tables). `loc` holds `desire=location` entries and
/// `desire={start extra start extra ...}` runs (locations start..=start+extra); an odd-length list is read as plain
/// ids. Tables: `country_conquer_desire_locations` (country_id, location_id, desire),
/// `country_conquer_desire_targets` (country_id, target_id, score, locations) and `country_expansion_targets`
/// (country_id, target_id, position in the saved list).
fn country_conquer_desire_tables(tape: Option<&Tape>) -> (Table, Table, Table) {
    let (mut l_country, mut l_location, mut l_desire) = (Vec::new(), Vec::new(), Vec::new());
    let (mut c_country, mut c_target, mut c_score, mut c_locations) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut e_country, mut e_target, mut e_position) = (Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let memory = tape.first_block(Some(entry.value), b"ai_memory");
            if let Some(targets) = tape.first_block(memory, b"potential_expansion_targets") {
                for (position, value) in tape.list_scalars(targets).enumerate() {
                    if let Some(target) = value.to_int() {
                        e_country.push(Some(country_id));
                        e_target.push(Some(target));
                        e_position.push(Some(position as i64));
                    }
                }
            }
            let Some(desires) = tape.first_block(memory, b"ai_conquer_desires") else { continue };
            if let Some(loc) = tape.first_block(Some(desires), b"loc") {
                for item in tape.entries(loc) {
                    let Some(desire) = crate::pyscalar::py_float(&tape.text(item.key)) else { continue };
                    let mut push = |location: i64| {
                        l_country.push(Some(country_id));
                        l_location.push(Some(location));
                        l_desire.push(Some(desire));
                    };
                    if tape.is_block(item.value) {
                        let ids: Vec<i64> = tape.list_scalars(item.value).filter_map(|s| s.to_int()).collect();
                        if ids.len() % 2 == 1 {
                            ids.iter().for_each(|&id| push(id));
                        } else {
                            for pair in ids.chunks(2) {
                                (0..=pair[1].max(0)).for_each(|k| push(pair[0] + k));
                            }
                        }
                    } else if let Some(id) = tape.scalar(item.value).and_then(|s| s.to_int()) {
                        push(id);
                    }
                }
            }
            if let Some(country) = tape.first_block(Some(desires), b"country") {
                for item in tape.entries(country) {
                    let Some(target) = key_int(tape, item.key) else { continue };
                    if !tape.is_block(item.value) {
                        continue;
                    }
                    c_country.push(Some(country_id));
                    c_target.push(Some(target));
                    c_score.push(tape.to_float(Some(item.value), b"score"));
                    c_locations.push(tape.to_int(Some(item.value), b"locations"));
                }
            }
        }
    }
    let mut locations = Table::new();
    locations.push("country_id", Column::Int(l_country));
    locations.push("location_id", Column::Int(l_location));
    locations.push("desire", Column::Float(l_desire));
    let mut targets = Table::new();
    targets.push("country_id", Column::Int(c_country));
    targets.push("target_id", Column::Int(c_target));
    targets.push("score", Column::Float(c_score));
    targets.push("locations", Column::Int(c_locations));
    let mut expansion = Table::new();
    expansion.push("country_id", Column::Int(e_country));
    expansion.push("target_id", Column::Int(e_target));
    expansion.push("position", Column::Int(e_position));
    (locations, targets, expansion)
}

/// Trade policies (EU5 1.4): countries.database.*.goods_import_tariffs / goods_export_tariffs, one row per
/// (country, direction, good). Positive rate = tariff, negative = subvention; the game clamps it to max_tariff /
/// max_trade_subventions where it is used.
fn country_tariffs_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut direction, mut good, mut rate) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            for (key, label) in [(&b"goods_import_tariffs"[..], "import"), (&b"goods_export_tariffs"[..], "export")] {
                let Some(block) = tape.first_block(Some(entry.value), key) else { continue };
                for item in tape.entries(block) {
                    id.push(Some(country_id));
                    direction.push(Some(label.to_string()));
                    good.push(Some(tape.text(item.key).into_owned()));
                    rate.push(tape.scalar(item.value).and_then(|s| s.to_float()));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("direction", Column::Str(direction));
    table.push("good", Column::Str(good));
    table.push("rate", Column::Float(rate));
    table
}

fn country_ai_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut gold, mut income, mut expense, mut debt) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    // EU5 1.4 trade policies: automation strategy (Mercantilist / Balanced / FreeTrade) and last month's tariff income.
    let (mut trade_policy_strategy, mut tariff_income) = (Vec::new(), Vec::new());
    let (mut next_update, mut next_clear, mut queue_len) = (Vec::new(), Vec::new(), Vec::new());
    let (mut personality, mut loan_capacity, mut stability) = (Vec::new(), Vec::new(), Vec::new());
    // EU5 1.4 currencies: currency_data.political_influence (MAXIMUM_POLITICAL_INFLUENCE 100) and religious_influence,
    // with balance_history_2.<Currency> (the engine's per-currency balance entry) for both and for gold.
    let (mut political_influence, mut religious_influence) = (Vec::new(), Vec::new());
    let (mut pi_balance, mut ri_balance, mut gold_balance) = (Vec::new(), Vec::new(), Vec::new());
    // counters.TownRights and the number of implemented privileges (government.implemented_privileges).
    let (mut town_rights_counter, mut privileges_count) = (Vec::new(), Vec::new());
    // Budget sliders (economy.maintenances.<Name>Maintenance, 0..1) and the AI's saving mode.
    const SLIDERS: [&str; 10] = ["Court", "Army", "Navy", "Fort", "Cultural", "Colonial", "Diplomatic", "Exploration", "Food", "Upkeep"];
    let mut sliders: Vec<Vec<Option<f64>>> = vec![Vec::new(); SLIDERS.len()];
    let mut saving_mode = Vec::new();
    let mut bankrupt = Vec::new();
    let mut war_exhaustion = Vec::new();
    // Estate tax rates (economy.tax_rates.<estate>, 0..1).
    const ESTATES: [&str; 8] = ["crown", "nobles", "clergy", "burghers", "peasants", "tribes", "dhimmi", "cossacks"];
    let mut tax_rates: Vec<Vec<Option<f64>>> = vec![Vec::new(); ESTATES.len()];
    // Current country rank = last entry of country_rank_history (rank_county, rank_duchy, rank_kingdom, rank_empire).
    let mut country_rank = Vec::new();
    // Societal values (government.societal_values.<left>_vs_<right>, -100 left .. +100 right; absent = 0 or not unlocked).
    const SOCIETAL: [&str; 17] = [
        "absolutism_vs_liberalism", "aristocracy_vs_plutocracy", "belligerent_vs_conciliatory",
        "capital_economy_vs_traditional_economy", "centralization_vs_decentralization", "individualism_vs_communalism",
        "land_vs_naval", "latinization_vs_hellenization", "mercantilism_vs_free_trade", "mysticism_vs_jurisprudence",
        "offensive_vs_defensive", "outward_vs_inward", "quality_vs_quantity", "serfdom_vs_free_subjects",
        "sinicized_vs_unsinicized", "spiritualist_vs_humanist", "traditionalist_vs_innovative",
    ];
    let mut societal: Vec<Vec<Option<f64>>> = vec![Vec::new(); SOCIETAL.len()];
    let mut tax_income = Vec::new();
    // Last month's building / fort maintenance (the AI closes non-producing buildings when building maintenance
    // exceeds a share of income), subject tax and foreign building income.
    let (mut building_maintenance, mut fort_maintenance) = (Vec::new(), Vec::new());
    let (mut subject_tax, mut foreign_building_income) = (Vec::new(), Vec::new());
    // monthly_trade_balance: the AI's building maintenance budget is a share of max(trade balance, 0) + tax.
    let (mut trade_balance, mut trade_value, mut gold_income) = (Vec::new(), Vec::new(), Vec::new());
    // economy.monthly_gold: the last 12 months of gold, oldest first, comma-joined.
    let mut monthly_gold = Vec::new();
    // ai_memory.cooldowns.town_rights: date of the AI's last town right change (AI_TOWN_RIGHTS_COOLDOWN runs from it).
    let mut town_rights_cooldown = Vec::new();
    // ai_memory.cooldowns.industry_promotion (same clock as town_rights) and counters.IndustryPromotions.
    let (mut industry_promotion_cooldown, mut industry_promotions_count) = (Vec::new(), Vec::new());
    // Reach and maritime capacity (1.4): effective colonial/naval range, the engine's expected navy size, sailors,
    // great power rank, and the last entry of historical_tax_base (the AI's colonial charter gate reads tax base).
    let (mut colonial_range, mut naval_range, mut expected_navy) = (Vec::new(), Vec::new(), Vec::new());
    let (mut max_sailors, mut monthly_sailors, mut gp_rank, mut tax_base) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    // Manpower (2026-11-29): the engine's expected army size, the pool, its cap and last month's flows.
    let (mut expected_army, mut manpower, mut max_manpower) = (Vec::new(), Vec::new(), Vec::new());
    let (mut monthly_manpower, mut manpower_income, mut manpower_expense) = (Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let values = tape.first_block(tape.first_block(d, b"government"), b"societal_values");
            for (k, name) in SOCIETAL.iter().enumerate() {
                societal[k].push(tape.to_float(values, name.as_bytes()));
            }
            tax_income.push(tape.to_float(d, b"last_months_tax_income"));
            building_maintenance.push(tape.to_float(d, b"last_months_building_maintenance"));
            fort_maintenance.push(tape.to_float(d, b"last_months_fort_maintenance"));
            subject_tax.push(tape.to_float(d, b"last_months_subject_tax"));
            foreign_building_income.push(tape.to_float(d, b"last_months_foreign_building_income"));
            trade_balance.push(tape.to_float(d, b"monthly_trade_balance"));
            trade_value.push(tape.to_float(d, b"monthly_trade_value"));
            gold_income.push(tape.to_float(d, b"last_month_gold_income"));
            let economy = tape.first_block(d, b"economy");
            let currency = tape.first_block(d, b"currency_data");
            let memory = tape.first_block(d, b"ai_memory");
            let maintenances = tape.first_block(economy, b"maintenances");
            monthly_gold.push(tape.first_block(economy, b"monthly_gold").map(|list| {
                tape.list_scalars(list).filter_map(|v| v.to_float()).map(|v| v.to_string()).collect::<Vec<_>>().join(",")
            }));
            for (k, name) in SLIDERS.iter().enumerate() {
                sliders[k].push(tape.to_float(maintenances, format!("{name}Maintenance").as_bytes()));
            }
            saving_mode.push(tape.scalar_string(memory, b"saving_mode"));
            let history = tape.first_block(d, b"country_rank_history");
            let last_rank = history.and_then(|h| tape.items(h).last().copied());
            country_rank.push(tape.scalar_string(last_rank, b"country_rank"));
            let rates = tape.first_block(economy, b"tax_rates");
            for (k, name) in ESTATES.iter().enumerate() {
                tax_rates[k].push(tape.to_float(rates, format!("{name}_estate").as_bytes()));
            }
            id.push(Some(country_id));
            gold.push(tape.to_float(currency, b"gold"));
            income.push(tape.to_float(economy, b"income"));
            expense.push(tape.to_float(economy, b"expense"));
            debt.push(tape.to_float(economy, b"total_debt"));
            next_update.push(tape.to_int(memory, b"building_ai_next_update"));
            personality.push(tape.scalar_string(d, b"ai_personality"));
            loan_capacity.push(tape.to_float(economy, b"loan_capacity"));
            stability.push(tape.to_float(d, b"stability"));
            next_clear.push(tape.to_int(memory, b"building_ai_next_clear"));
            queue_len.push(Some(
                tape.first_block(memory, b"building_candidates").map(|c| tape.items(c).len() as i64).unwrap_or(0),
            ));
            bankrupt.push(tape.scalar_string(economy, b"bankrupt"));
            war_exhaustion.push(tape.to_float(currency, b"war_exhaustion"));
            political_influence.push(tape.to_float(currency, b"political_influence"));
            religious_influence.push(tape.to_float(currency, b"religious_influence"));
            let balance = tape.first_block(d, b"balance_history_2");
            pi_balance.push(tape.to_float(balance, b"PoliticalInfluence"));
            ri_balance.push(tape.to_float(balance, b"ReligiousInfluence"));
            gold_balance.push(tape.to_float(balance, b"Gold"));
            town_rights_counter.push(tape.to_int(tape.first_block(d, b"counters"), b"TownRights"));
            privileges_count.push(Some(
                tape.first_block(tape.first_block(d, b"government"), b"implemented_privileges")
                    .map(|c| tape.items(c).len() as i64)
                    .unwrap_or(0),
            ));
            town_rights_cooldown.push(tape.scalar_string(tape.first_block(memory, b"cooldowns"), b"town_rights"));
            industry_promotion_cooldown
                .push(tape.scalar_string(tape.first_block(memory, b"cooldowns"), b"industry_promotion"));
            industry_promotions_count.push(tape.to_int(tape.first_block(d, b"counters"), b"IndustryPromotions"));
            trade_policy_strategy.push(tape.scalar_string(d, b"automated_trade_policy_strategy"));
            tariff_income.push(tape.to_float(d, b"last_months_tariff_income"));
            colonial_range.push(tape.to_float(d, b"colonial_range"));
            naval_range.push(tape.to_float(d, b"naval_range"));
            expected_navy.push(tape.to_float(d, b"expected_navy_size"));
            max_sailors.push(tape.to_float(d, b"max_sailors"));
            monthly_sailors.push(tape.to_float(d, b"monthly_sailors"));
            expected_army.push(tape.to_float(d, b"expected_army_size"));
            manpower.push(tape.to_float(tape.first_block(d, b"currency_data"), b"manpower"));
            max_manpower.push(tape.to_float(d, b"max_manpower"));
            monthly_manpower.push(tape.to_float(d, b"monthly_manpower"));
            manpower_income.push(tape.to_float(d, b"last_month_manpower_income"));
            manpower_expense.push(tape.to_float(d, b"last_months_manpower_expense"));
            gp_rank.push(tape.to_int(d, b"great_power_rank"));
            tax_base.push(
                tape.first_block(d, b"historical_tax_base")
                    .and_then(|list| tape.list_scalars(list).filter_map(|v| v.to_float()).last()),
            );
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    table.push("gold", Column::Float(gold));
    table.push("income", Column::Float(income));
    table.push("expense", Column::Float(expense));
    table.push("total_debt", Column::Float(debt));
    table.push("building_ai_next_update", Column::Int(next_update));
    table.push("building_ai_next_clear", Column::Int(next_clear));
    table.push("queue_len", Column::Int(queue_len));
    table.push("ai_personality", Column::Str(personality));
    table.push("loan_capacity", Column::Float(loan_capacity));
    table.push("stability", Column::Float(stability));
    table.push("saving_mode", Column::Str(saving_mode));
    // economy.bankrupt: date the current/last bankruptcy started (absent when never bankrupt).
    table.push("bankrupt", Column::Str(bankrupt));
    // currency_data.war_exhaustion (0..20; vanilla war_exhaustion_impact: -0.05 %/yr population growth per point).
    table.push("war_exhaustion", Column::Float(war_exhaustion));
    for (name, values) in SLIDERS.iter().zip(sliders) {
        table.push(&format!("slider_{}", name.to_lowercase()), Column::Float(values));
    }
    table.push("country_rank", Column::Str(country_rank));
    for (name, values) in ESTATES.iter().zip(tax_rates) {
        table.push(&format!("tax_{name}"), Column::Float(values));
    }
    table.push("trade_policy_strategy", Column::Str(trade_policy_strategy));
    table.push("last_months_tariff_income", Column::Float(tariff_income));
    table.push("last_months_tax_income", Column::Float(tax_income));
    table.push("last_months_building_maintenance", Column::Float(building_maintenance));
    table.push("last_months_fort_maintenance", Column::Float(fort_maintenance));
    table.push("last_months_subject_tax", Column::Float(subject_tax));
    table.push("last_months_foreign_building_income", Column::Float(foreign_building_income));
    table.push("monthly_trade_balance", Column::Float(trade_balance));
    table.push("monthly_trade_value", Column::Float(trade_value));
    table.push("last_month_gold_income", Column::Float(gold_income));
    table.push("monthly_gold", Column::Str(monthly_gold));
    table.push("town_rights_cooldown", Column::Str(town_rights_cooldown));
    table.push("industry_promotion_cooldown", Column::Str(industry_promotion_cooldown));
    table.push("industry_promotions_count", Column::Int(industry_promotions_count));
    table.push("colonial_range", Column::Float(colonial_range));
    table.push("naval_range", Column::Float(naval_range));
    table.push("expected_navy_size", Column::Float(expected_navy));
    table.push("max_sailors", Column::Float(max_sailors));
    table.push("monthly_sailors", Column::Float(monthly_sailors));
    table.push("expected_army_size", Column::Float(expected_army));
    table.push("manpower", Column::Float(manpower));
    table.push("max_manpower", Column::Float(max_manpower));
    table.push("monthly_manpower", Column::Float(monthly_manpower));
    table.push("last_month_manpower_income", Column::Float(manpower_income));
    table.push("last_months_manpower_expense", Column::Float(manpower_expense));
    table.push("great_power_rank", Column::Int(gp_rank));
    table.push("tax_base", Column::Float(tax_base));
    table.push("political_influence", Column::Float(political_influence));
    table.push("religious_influence", Column::Float(religious_influence));
    table.push("pi_balance", Column::Float(pi_balance));
    table.push("ri_balance", Column::Float(ri_balance));
    table.push("gold_balance", Column::Float(gold_balance));
    table.push("town_rights_counter", Column::Int(town_rights_counter));
    table.push("privileges_count", Column::Int(privileges_count));
    for (name, values) in SOCIETAL.iter().zip(societal) {
        table.push(&format!("sv_{name}"), Column::Float(values));
    }
    table
}

/// One row per entry of construction_manager.database: buildings, roads, rank upgrades, units in progress.
fn constructions_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut kind, mut building, mut country, mut estate) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut location, mut progress, mut total, mut count, mut price) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut road_type, mut road_target, mut rank, mut upgrade_rgo, mut gold_spent) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut demand = Vec::new();
    // actual_currency_spent.religious_influence / political_influence (buildings priced in influence, EU5 1.4).
    let (mut ri_spent, mut pi_spent) = (Vec::new(), Vec::new());
    let (mut exploration_area, mut explorer) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(cid) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            id.push(Some(cid));
            kind.push(tape.scalar_string(d, b"type"));
            building.push(tape.to_int(d, b"building"));
            country.push(tape.to_int(d, b"country"));
            estate.push(tape.scalar_string(d, b"estate"));
            location.push(tape.to_int(d, b"location"));
            progress.push(tape.to_float(d, b"progress"));
            total.push(tape.to_float(d, b"total"));
            count.push(tape.to_int(d, b"count"));
            price.push(tape.scalar_string(d, b"price"));
            road_type.push(tape.scalar_string(d, b"road_type"));
            road_target.push(tape.to_int(d, b"road_target"));
            rank.push(tape.scalar_string(d, b"rank"));
            upgrade_rgo.push(tape.to_bool(d, b"upgrade_rgo"));
            gold_spent.push(tape.to_float(tape.first_block(d, b"actual_currency_spent"), b"gold"));
            ri_spent.push(tape.to_float(tape.first_block(d, b"actual_currency_spent"), b"religious_influence"));
            pi_spent.push(tape.to_float(tape.first_block(d, b"actual_currency_spent"), b"political_influence"));
            demand.push(tape.scalar_string(d, b"demand"));
            exploration_area.push(tape.scalar_string(d, b"exploration_area"));
            explorer.push(tape.to_int(d, b"explorer"));
        }
    }
    let mut table = Table::new();
    table.push("construction_id", Column::Int(id));
    table.push("type", Column::Str(kind));
    table.push("building_id", Column::Int(building));
    table.push("country_id", Column::Int(country));
    table.push("estate", Column::Str(estate));
    table.push("location_id", Column::Int(location));
    table.push("progress", Column::Float(progress));
    table.push("total", Column::Float(total));
    table.push("count", Column::Int(count));
    table.push("price", Column::Str(price));
    table.push("road_type", Column::Str(road_type));
    table.push("road_target", Column::Int(road_target));
    table.push("rank", Column::Str(rank));
    table.push("upgrade_rgo", Column::Bool(upgrade_rgo));
    table.push("gold_spent", Column::Float(gold_spent));
    table.push("ri_spent", Column::Float(ri_spent));
    table.push("pi_spent", Column::Float(pi_spent));
    table.push("demand", Column::Str(demand));
    table.push("exploration_area", Column::Str(exploration_area));
    table.push("explorer", Column::Int(explorer));
    table
}

/// One row per trade (trade_manager.database), joined with its path (trade_path_manager.database): good, size,
/// merchant capacity, power, cached profit per trade capacity, owning country, from/to market and path cost.
/// EU5 1.4: `capacity` is the MARKET id whose merchant capacity the trade uses (16777216 = none) and `size` the
/// capacity used; the owner is `trade_owner` (1.3: the path's `country`); path costs moved to
/// `trade_path_manager.market_pair_costs[]` (from, to market): `cost` = TRADE_PATH_TRAVEL_COST_MULT x the summed raw
/// components trade_port/sea/land/mixed_cost (the components feed the trade range check, without the multiplier).
fn trades_table(trades: Option<&Tape>, paths: Option<&Tape>) -> Table {
    use std::collections::HashMap;
    // (from market, to market) -> (cost, port, sea, land, mixed), EU5 1.4
    let mut pair_cost: HashMap<(i64, i64), [Option<f64>; 5]> = HashMap::new();
    if let Some(tape) = paths {
        if let Some(pairs) = tape.first_block(Some(tape.root), b"market_pair_costs") {
            for item in tape.items(pairs) {
                if !tape.is_block(*item) {
                    continue;
                }
                let p = Some(*item);
                let (Some(from), Some(to)) = (tape.to_int(p, b"from"), tape.to_int(p, b"to")) else { continue };
                pair_cost.insert(
                    (from, to),
                    [
                        tape.to_float(p, b"cost"),
                        tape.to_float(p, b"trade_port_cost"),
                        tape.to_float(p, b"trade_sea_cost"),
                        tape.to_float(p, b"trade_land_cost"),
                        tape.to_float(p, b"trade_mixed_cost"),
                    ],
                );
            }
        }
    }
    // path id -> (country, from market, to market, from location, to location, cost)
    let mut path_info: HashMap<i64, (Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<f64>)> = HashMap::new();
    if let Some((tape, database)) = paths.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(pid) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            path_info.insert(
                pid,
                (
                    tape.to_int(d, b"country"),
                    tape.to_int(d, b"from"),
                    tape.to_int(d, b"to"),
                    tape.to_int(d, b"from_location"),
                    tape.to_int(d, b"to_location"),
                    tape.to_float(d, b"cost"),
                ),
            );
        }
    }
    let (mut id, mut good, mut size, mut capacity, mut power) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut profit_tc, mut cached, mut effect, mut happened, mut path) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut country, mut from_m, mut to_m, mut from_l, mut to_l, mut cost) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut port_c, mut sea_c, mut land_c, mut mixed_c) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = trades.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(tid) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let p = tape.to_int(d, b"trade_path");
            let info = p.and_then(|p| path_info.get(&p)).cloned().unwrap_or((None, None, None, None, None, None));
            id.push(Some(tid));
            good.push(tape.scalar_string(d, b"which"));
            size.push(tape.to_float(d, b"size"));
            capacity.push(tape.to_float(d, b"capacity"));
            power.push(tape.to_float(d, b"power"));
            profit_tc.push(tape.to_float(d, b"cached_profit_tc"));
            cached.push(tape.to_float(d, b"cached"));
            effect.push(tape.to_float(d, b"effect"));
            happened.push(tape.scalar_string(d, b"happened"));
            path.push(p);
            country.push(info.0.or_else(|| tape.to_int(d, b"trade_owner")));
            from_m.push(info.1);
            to_m.push(info.2);
            from_l.push(info.3);
            to_l.push(info.4);
            let pair = match (info.1, info.2) {
                (Some(f), Some(t)) => pair_cost.get(&(f, t)).copied(),
                _ => None,
            };
            let pair = pair.unwrap_or([None; 5]);
            cost.push(info.5.or(pair[0]));
            port_c.push(pair[1]);
            sea_c.push(pair[2]);
            land_c.push(pair[3]);
            mixed_c.push(pair[4]);
        }
    }
    let mut table = Table::new();
    table.push("trade_id", Column::Int(id));
    table.push("good_id", Column::Str(good));
    table.push("size", Column::Float(size));
    table.push("capacity", Column::Float(capacity));
    table.push("power", Column::Float(power));
    table.push("cached_profit_tc", Column::Float(profit_tc));
    table.push("cached", Column::Float(cached));
    table.push("effect", Column::Float(effect));
    table.push("happened", Column::Str(happened));
    table.push("trade_path", Column::Int(path));
    table.push("country_id", Column::Int(country));
    table.push("from_market", Column::Int(from_m));
    table.push("to_market", Column::Int(to_m));
    table.push("from_location", Column::Int(from_l));
    table.push("to_location", Column::Int(to_l));
    table.push("path_cost", Column::Float(cost));
    table.push("trade_port_cost", Column::Float(port_c));
    table.push("trade_sea_cost", Column::Float(sea_c));
    table.push("trade_land_cost", Column::Float(land_c));
    table.push("trade_mixed_cost", Column::Float(mixed_c));
    table
}

/// One row per (war, participant) from war_manager.database.*.all[]: status Active/Left/..., original attacker.
fn war_participants_table(tape: Option<&Tape>) -> Table {
    let (mut war, mut country, mut status, mut attacker, mut start) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(war_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let original_attacker = tape.to_int(d, b"original_attacker");
            let start_date = tape.scalar_string(d, b"start_date");
            let Some(all) = tape.first_block(d, b"all") else { continue };
            for item in tape.items(all) {
                if !tape.is_block(*item) {
                    continue;
                }
                let p = Some(*item);
                war.push(Some(war_id));
                country.push(tape.to_int(p, b"country"));
                status.push(tape.scalar_string(p, b"status"));
                attacker.push(original_attacker);
                start.push(start_date.clone());
            }
        }
    }
    let mut table = Table::new();
    table.push("war_id", Column::Int(war));
    table.push("country_id", Column::Int(country));
    table.push("status", Column::Str(status));
    table.push("original_attacker", Column::Int(attacker));
    table.push("start_date", Column::Str(start));
    table
}

/// Compact text of a block (scalar entries and items, nested blocks in braces), for treaty items.
fn block_text(tape: &Tape, id: crate::tape::NodeId, depth: usize) -> String {
    if !tape.is_block(id) {
        return tape.scalar(id).map(|s| s.to_scalar_string()).unwrap_or_default();
    }
    if depth > 3 {
        return "{..}".to_string();
    }
    let mut parts = Vec::new();
    for e in tape.entries(id) {
        parts.push(format!("{}={}", tape.text(e.key), block_text(tape, e.value, depth + 1)));
    }
    for item in tape.items(id) {
        parts.push(block_text(tape, *item, depth + 1));
    }
    format!("{{{}}}", parts.join(" "))
}

/// One row per treaty item of every AI's preferred peace offer (countries.database.*.ai_memory.preffered_peace_offers):
/// the AI (`country_id`), the enemy it is about (`target`), takers/givers (first id), the item key and its text.
fn peace_offers_table(tape: Option<&Tape>) -> Table {
    let (mut country, mut target, mut offer, mut takers, mut givers) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut kind, mut text, mut taker_lead, mut giver_lead) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let memory = tape.first_block(Some(entry.value), b"ai_memory");
            let Some(offers) = tape.first_block(memory, b"preffered_peace_offers") else { continue };
            for (i, item) in tape.items(offers).iter().enumerate() {
                if !tape.is_block(*item) {
                    continue;
                }
                let d = Some(*item);
                let tgt = tape.to_int(d, b"country");
                let Some(po) = tape.first_block(d, b"peace_offer") else { continue };
                let first_id = |key: &[u8]| -> Option<String> {
                    let n = tape.first(po, key)?;
                    Some(if tape.is_block(n) {
                        tape.list_scalars(n).map(|s| s.to_scalar_string()).collect::<Vec<_>>().join(" ")
                    } else {
                        tape.scalar(n)?.to_scalar_string()
                    })
                };
                let (tk, gv) = (first_id(b"takers"), first_id(b"givers"));
                let (tl, gl) = (tape.to_bool(Some(po), b"taker_warleader"), tape.to_bool(Some(po), b"giver_warleader"));
                for e in tape.entries(po) {
                    let k = tape.text(e.key);
                    if matches!(k.as_ref(), "takers" | "givers" | "taker_warleader" | "giver_warleader" | "counters") {
                        continue;
                    }
                    country.push(Some(country_id));
                    target.push(tgt);
                    offer.push(Some(i as i64));
                    takers.push(tk.clone());
                    givers.push(gv.clone());
                    taker_lead.push(tl);
                    giver_lead.push(gl);
                    kind.push(Some(k.to_string()));
                    text.push(Some(block_text(tape, e.value, 0)));
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(country));
    table.push("target", Column::Int(target));
    table.push("offer", Column::Int(offer));
    table.push("takers", Column::Str(takers));
    table.push("givers", Column::Str(givers));
    table.push("taker_warleader", Column::Bool(taker_lead));
    table.push("giver_warleader", Column::Bool(giver_lead));
    table.push("kind", Column::Str(kind));
    table.push("text", Column::Str(text));
    table
}

/// One row per (international organization, special status or "member", country): international_organization_manager.database.*.
/// countries_with_special_status_v2 (e.g. japanese_emperor, elector, free_city).
fn io_special_status_table(tape: Option<&Tape>) -> Table {
    let (mut io, mut status, mut country) = (Vec::new(), Vec::new(), Vec::new());
    let (mut io_type, mut leader) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(io_id) = key_int(tape, entry.key) else { continue };
            let (kind, lead) = (tape.scalar_string(Some(entry.value), b"type"), tape.to_int(Some(entry.value), b"leader"));
            if let Some(members) = tape.first_block(Some(entry.value), b"all_members") {
                for sc in tape.list_scalars(members) {
                    io.push(Some(io_id));
                    status.push(Some("member".to_string()));
                    country.push(py_int(&sc.to_scalar_string()));
                    io_type.push(kind.clone());
                    leader.push(lead);
                }
            }
            let Some(sp) = tape.first_block(Some(entry.value), b"countries_with_special_status_v2") else { continue };
            for e in tape.entries(sp) {
                if !tape.is_block(e.value) {
                    continue;
                }
                let name = tape.text(e.key).to_string();
                for sc in tape.list_scalars(e.value) {
                    io.push(Some(io_id));
                    status.push(Some(name.clone()));
                    country.push(py_int(&sc.to_scalar_string()));
                    io_type.push(kind.clone());
                    leader.push(lead);
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("io_id", Column::Int(io));
    table.push("status", Column::Str(status));
    table.push("country_id", Column::Int(country));
    table.push("io_type", Column::Str(io_type));
    table.push("leader", Column::Int(leader));
    table
}

/// One row per situation (situation_manager.<name>): status (before/active/after), start and end dates.
fn situations_table(tape: Option<&Tape>) -> Table {
    let (mut name, mut status, mut start, mut end) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some(tape) = tape {
        for entry in tape.entries(tape.root) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            name.push(Some(tape.text(entry.key).to_string()));
            status.push(tape.scalar_string(d, b"status"));
            start.push(tape.scalar_string(d, b"start"));
            end.push(tape.scalar_string(d, b"end"));
        }
    }
    let mut table = Table::new();
    table.push("situation", Column::Str(name));
    table.push("status", Column::Str(status));
    table.push("start", Column::Str(start));
    table.push("end", Column::Str(end));
    table
}

/// `game_rules.setting`: one row per active game rule setting (e.g. historical_ai_choices).
fn game_rules_table(tape: Option<&Tape>) -> Table {
    let mut setting = Vec::new();
    if let Some(tape) = tape {
        if let Some(list) = tape.first_block(Some(tape.root), b"setting") {
            for value in tape.list_scalars(list) {
                setting.push(Some(value.to_scalar_string()));
            }
        }
    }
    let mut table = Table::new();
    table.push("setting", Column::Str(setting));
    table
}

/// One row per rebel movement (rebel_manager.database): owner country, identity (category, culture, religion,
/// estate), supporting population (k), progress towards an uprising, last month's change, demand and name.
/// `rebel_pops`: one row per supporting pop (rebel_id, pop_id); join pops.location_id for where they live.
fn rebels_tables(tape: Option<&Tape>) -> (Table, Table) {
    let mut id = Vec::new();
    let (mut country, mut category, mut culture, mut religion, mut estate) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut population, mut progress, mut last, mut demand, mut name) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut pop_rebel, mut pop_id) = (Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(rebel_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let identity = tape.first_block(d, b"identity");
            id.push(Some(rebel_id));
            country.push(tape.to_int(d, b"country"));
            category.push(tape.scalar_string(identity, b"category"));
            culture.push(tape.to_int(identity, b"culture"));
            religion.push(tape.to_int(identity, b"religion"));
            estate.push(tape.scalar_string(identity, b"estate"));
            population.push(tape.to_float(d, b"population"));
            progress.push(tape.to_float(d, b"progress"));
            last.push(tape.to_float(d, b"last"));
            demand.push(tape.scalar_string(d, b"rebel_demand"));
            name.push(tape.scalar_string(d, b"name"));
            if let Some(list) = tape.first(entry.value, b"pops").filter(|n| tape.is_block(*n)) {
                for v in tape.list_scalars(list) {
                    if let Some(p) = v.to_int() {
                        pop_rebel.push(Some(rebel_id));
                        pop_id.push(Some(p));
                    }
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("rebel_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("category", Column::Str(category));
    table.push("culture_id", Column::Int(culture));
    table.push("religion_id", Column::Int(religion));
    table.push("estate", Column::Str(estate));
    table.push("population", Column::Float(population));
    table.push("progress", Column::Float(progress));
    table.push("last", Column::Float(last));
    table.push("rebel_demand", Column::Str(demand));
    table.push("name", Column::Str(name));
    let mut pops = Table::new();
    pops.push("rebel_id", Column::Int(pop_rebel));
    pops.push("pop_id", Column::Int(pop_id));
    (table, pops)
}

/// One row per war (war_manager.database): attacker, target, start, war goal kind and its targets; `previous` (the war
/// has ended and the save still keeps it) and its `end_date`; per side the losses so far: army men lost in battle, to
/// attrition and captured (summed over the army unit categories), ships lost (sunk or captured), people of levy pops
/// lost (`*_levy_pop_losses`, k) and civilians killed in sieges (`*_siege_pop_losses`, k).
fn war_side_losses(tape: &Tape, war: NodeId, side: &str) -> [Option<f64>; 6] {
    let losses = tape.first_block(Some(war), format!("{side}_losses").as_bytes()).and_then(|b| tape.first_block(Some(b), b"losses"));
    let (mut battle, mut attrition, mut capture, mut ships) = (0.0, 0.0, 0.0, 0.0);
    if let Some(losses) = losses {
        for entry in tape.entries(losses) {
            let key = tape.text(entry.key);
            let d = Some(entry.value);
            let (b, a, c) = (tape.to_float(d, b"Battle").unwrap_or(0.0), tape.to_float(d, b"Attrition").unwrap_or(0.0),
                             tape.to_float(d, b"Capture").unwrap_or(0.0));
            if key.starts_with("army_") {
                battle += b;
                attrition += a;
                capture += c;
            } else if key.starts_with("navy_") {
                ships += b + a + c;
            }
        }
    }
    let d = Some(war);
    [Some(battle), Some(attrition), Some(capture), Some(ships),
     Some(tape.to_float(d, format!("{side}_levy_pop_losses").as_bytes()).unwrap_or(0.0)),
     Some(tape.to_float(d, format!("{side}_siege_pop_losses").as_bytes()).unwrap_or(0.0))]
}

fn wars_table(tape: Option<&Tape>) -> Table {
    let (mut war, mut attacker, mut target, mut start, mut goal, mut goal_text) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut previous, mut end) = (Vec::new(), Vec::new());
    let mut losses: Vec<Vec<Option<f64>>> = vec![Vec::new(); 12];
    // The war goal is the block named by its kind that carries `type` (the war goal) and `casus_belli`. Other blocks in a
    // war entry (opinion_improvement, dependency, scripted_*) are diplomatic relations, not war goals.
    const GOALS: [&str; 10] = ["take_province", "take_capital", "take_border", "take_country", "superiority",
        "naval_superiority", "independence", "destroy_army", "defend_capital", "enforce_military_access"];
    let (mut goal_type, mut cb, mut revolt, mut civil) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(war_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let (mut g, mut gt, mut ty, mut c) = (None, None, None, None);
            for name in GOALS {
                if let Some(n) = tape.first(entry.value, name.as_bytes()).filter(|n| tape.is_block(*n)) {
                    g = Some(name.to_string());
                    gt = Some(block_text(tape, n, 0));
                    ty = tape.scalar_string(Some(n), b"type");
                    c = tape.scalar_string(Some(n), b"casus_belli");
                    break;
                }
            }
            goal_type.push(ty);
            cb.push(c);
            revolt.push(Some(tape.to_bool(d, b"revolt").unwrap_or(false)));
            civil.push(Some(tape.to_bool(d, b"has_civil_war").unwrap_or(false)));
            war.push(Some(war_id));
            attacker.push(tape.to_int(d, b"original_attacker"));
            target.push(tape.to_int(d, b"original_attacker_target"));
            start.push(tape.scalar_string(d, b"start_date"));
            goal.push(g);
            goal_text.push(gt);
            previous.push(Some(tape.to_bool(d, b"previous").unwrap_or(false)));
            end.push(tape.scalar_string(d, b"end_date"));
            for (k, side) in ["attacker", "defender"].iter().enumerate() {
                for (j, value) in war_side_losses(tape, entry.value, side).into_iter().enumerate() {
                    losses[6 * k + j].push(value);
                }
            }
        }
    }
    let mut table = Table::new();
    table.push("war_id", Column::Int(war));
    table.push("original_attacker", Column::Int(attacker));
    table.push("original_attacker_target", Column::Int(target));
    table.push("start_date", Column::Str(start));
    table.push("goal", Column::Str(goal));
    table.push("goal_text", Column::Str(goal_text));
    table.push("goal_type", Column::Str(goal_type));
    table.push("casus_belli", Column::Str(cb));
    table.push("revolt", Column::Bool(revolt));
    table.push("civil_war", Column::Bool(civil));
    table.push("previous", Column::Bool(previous));
    table.push("end_date", Column::Str(end));
    const LOSS: [&str; 6] = ["battle", "attrition", "captured", "ships_lost", "levy_pop_losses", "siege_pop_losses"];
    for (k, values) in losses.into_iter().enumerate() {
        let side = if k < 6 { "attacker" } else { "defender" };
        table.push(&format!("{side}_{}", LOSS[k % 6]), Column::Float(values));
    }
    table
}

/// One row per estate (estate_manager.database): treasury, balance, satisfaction and the planned building/road.
// The country's budget as the game booked it: last month's spending per budget line (last_month_maintenance, the
// sliders' real cost), mercenaries, the coin law and debts.
fn country_budget_table(tape: Option<&Tape>) -> Table {
    const SPENT: [&str; 10] = ["Court", "Army", "Navy", "Fort", "Cultural", "Colonial", "Diplomatic", "Exploration", "Food", "Upkeep"];
    const LAST_MONTH: [&str; 3] = ["last_months_mercenary_maintenance", "last_months_remaining_mercenary_cost", "last_months_burgher_tariff_revenue"];
    const ECONOMY: [&str; 4] = ["coin_minting", "bond_debt", "estate_debt", "foreign_debt"];
    let mut id = Vec::new();
    let mut spent: Vec<Vec<Option<f64>>> = vec![Vec::new(); SPENT.len()];
    let mut last_month: Vec<Vec<Option<f64>>> = vec![Vec::new(); LAST_MONTH.len()];
    let mut economy_values: Vec<Vec<Option<f64>>> = vec![Vec::new(); ECONOMY.len()];
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(country_id) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let economy = tape.first_block(d, b"economy");
            let booked = tape.first_block(d, b"last_month_maintenance");
            id.push(Some(country_id));
            for (k, name) in SPENT.iter().enumerate() {
                spent[k].push(tape.to_float(booked, format!("{name}Maintenance").as_bytes()));
            }
            for (k, name) in LAST_MONTH.iter().enumerate() {
                last_month[k].push(tape.to_float(d, name.as_bytes()));
            }
            for (k, name) in ECONOMY.iter().enumerate() {
                economy_values[k].push(tape.to_float(economy, name.as_bytes()));
            }
        }
    }
    let mut table = Table::new();
    table.push("country_id", Column::Int(id));
    for (name, values) in SPENT.iter().zip(spent) {
        table.push(&format!("spent_{}", name.to_lowercase()), Column::Float(values));
    }
    for (name, values) in LAST_MONTH.iter().zip(last_month) {
        table.push(name, Column::Float(values));
    }
    for (name, values) in ECONOMY.iter().zip(economy_values) {
        table.push(name, Column::Float(values));
    }
    table
}

fn estates_table(tape: Option<&Tape>) -> Table {
    let (mut id, mut country, mut kind, mut gold, mut balance) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    // wealth_impact: the estate's Wealth Impact (income / expense of its ledger), which the goods' wealth_impact_threshold gates read
    let mut wealth_impact = Vec::new();
    let (mut satisfaction, mut building, mut location, mut road) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut building_expense, mut invest_expense, mut taxable_income) = (Vec::new(), Vec::new(), Vec::new());
    // The rest of last month's ledger (last_month.<field>): income by source, taxes paid, pop upkeep.
    const LEDGER: [&str; 13] = [
        "uncontrolled_income", "city_income", "trade_income", "interest_income", "paid_taxes", "pop_expense", "infra_expense",
        "io_expense", "rebel_expense", "food_expense", "private_army_expense", "tariff_income", "other",
    ];
    let mut ledger: Vec<Vec<Option<f64>>> = vec![Vec::new(); LEDGER.len()];
    if let Some((tape, database)) = tape.and_then(|t| t.first_block(Some(t.root), b"database").map(|d| (t, d))) {
        for entry in tape.entries(database) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let Some(eid) = key_int(tape, entry.key) else { continue };
            let d = Some(entry.value);
            let last = tape.first_block(d, b"last_month");
            for (k, name) in LEDGER.iter().enumerate() {
                ledger[k].push(tape.to_float(last, name.as_bytes()));
            }
            id.push(Some(eid));
            country.push(tape.to_int(d, b"country"));
            kind.push(tape.scalar_string(d, b"estate_type"));
            gold.push(tape.to_float(d, b"gold"));
            balance.push(tape.to_float(d, b"balance"));
            wealth_impact.push(tape.to_float(d, b"wealth_impact"));
            satisfaction.push(tape.to_float(d, b"satisfaction"));
            building.push(tape.scalar_string(d, b"building"));
            location.push(tape.to_int(d, b"location"));
            road.push(tape.scalar_string(d, b"road_type"));
            building_expense.push(tape.to_float(last, b"building_expense"));
            invest_expense.push(tape.to_float(last, b"invest_expense"));
            taxable_income.push(tape.to_float(last, b"taxable_income"));
        }
    }
    let mut table = Table::new();
    table.push("estate_id", Column::Int(id));
    table.push("country_id", Column::Int(country));
    table.push("estate_type", Column::Str(kind));
    table.push("gold", Column::Float(gold));
    table.push("balance", Column::Float(balance));
    table.push("wealth_impact", Column::Float(wealth_impact));
    table.push("satisfaction", Column::Float(satisfaction));
    table.push("planned_building", Column::Str(building));
    table.push("planned_location", Column::Int(location));
    table.push("planned_road", Column::Str(road));
    table.push("building_expense", Column::Float(building_expense));
    table.push("invest_expense", Column::Float(invest_expense));
    table.push("taxable_income", Column::Float(taxable_income));
    for (name, values) in LEDGER.iter().zip(ledger) {
        table.push(name, Column::Float(values));
    }
    table
}

/// A save date `Y.M.D[.H]` as (year, month, day).
fn parse_save_date(text: &str) -> Option<(i64, i64, i64)> {
    let mut parts = text.split('.');
    let y = parts.next()?.parse().ok()?;
    let m = parts.next()?.parse().ok()?;
    let d = parts.next()?.parse().ok()?;
    Some((y, m, d))
}

/// Day of a 365-day year without leap days (the game's calendar) for (year, month, day), and back.
const MONTH_DAYS: [i64; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

fn date_to_days((y, m, d): (i64, i64, i64)) -> i64 {
    y * 365 + MONTH_DAYS[..(m.clamp(1, 12) - 1) as usize].iter().sum::<i64>() + d - 1
}

fn days_to_date(days: i64) -> String {
    let (y, mut rest) = (days.div_euclid(365), days.rem_euclid(365));
    let mut m = 0;
    while rest >= MONTH_DAYS[m] {
        rest -= MONTH_DAYS[m];
        m += 1;
    }
    format!("{}.{}.{}", y, m + 1, rest + 1)
}

/// Truce end after the peace of `last_war` with war score share `war_score` (0..100): the game's truce lasts
/// 12 x (TRUCE_YEARS + SCALED_TRUCE_YEARS x n / 100) months = 5 years at a white peace, 15 years at 100 %
/// (engine decompile, private peaceai/notes_warscore.md section 7; vanilla defines 5 and 10). Whole months are
/// added on the calendar, the fraction as 30-day months.
fn truce_end(last_war: &str, war_score: i64) -> Option<String> {
    let (y, m, d) = parse_save_date(last_war)?;
    let months = 12.0 * (5.0 + 10.0 * war_score.unsigned_abs() as f64 / 100.0);
    let whole = months.floor() as i64;
    let total = (m - 1) + whole;
    let (y2, m2) = (y + total.div_euclid(12), total.rem_euclid(12) + 1);
    let days = date_to_days((y2, m2, d.min(MONTH_DAYS[(m2 - 1) as usize]))) + ((months - whole as f64) * 30.0).round() as i64;
    Some(days_to_date(days))
}

/// Diplomacy (diplomacy_manager). `diplomacy`: one row per pair relation, kind = the block key
/// (dependency, scripted_mutual, scripted_oneway, royal_marriage, annex, annul_treaties, war_reparations,
/// casus_belli, opinion_improvement, ...), object = named_targets[].target.object (subject type, alliance,
/// guarantee, casus belli); plus `rival` and `enemy` rows from the country blocks (rivals_2, enemies) and `truce`
/// rows for truces still running at the save date (computed, see `truce_end`). `country_relations`: one row per
/// country block relation that carries last_war, war or war_score (directed: country_id's view of other_id).
fn diplomacy_tables(tape: Option<&Tape>, save_date: Option<&str>) -> (Table, Table) {
    let (mut kind, mut first, mut second, mut object) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut start, mut expiration, mut progress, mut monthly) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut r_country, mut r_other, mut r_last_war, mut r_war) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut r_score, mut r_trust, mut r_disposition, mut r_truce) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let today = save_date.and_then(parse_save_date).map(date_to_days);
    if let Some(tape) = tape {
        for entry in tape.entries(tape.root) {
            if !tape.is_block(entry.value) {
                continue;
            }
            let d = Some(entry.value);
            if let Some(country_id) = key_int(tape, entry.key) {
                if let Some(rivals) = tape.first_block(tape.first_block(d, b"rivals_2"), b"list") {
                    for item in tape.items(rivals) {
                        let p = Some(*item);
                        kind.push(Some("rival".to_string()));
                        first.push(Some(country_id));
                        second.push(tape.to_int(p, b"country"));
                        object.push(None);
                        start.push(tape.scalar_string(p, b"date"));
                        expiration.push(None);
                        progress.push(None);
                        monthly.push(None);
                    }
                }
                if let Some(enemies) = tape.first_block(d, b"enemies") {
                    for sc in tape.list_scalars(enemies) {
                        kind.push(Some("enemy".to_string()));
                        first.push(Some(country_id));
                        second.push(sc.to_int());
                        object.push(None);
                        start.push(None);
                        expiration.push(None);
                        progress.push(None);
                        monthly.push(None);
                    }
                }
                let Some(relations) = tape.first_block(d, b"relations") else { continue };
                for rel in tape.entries(relations) {
                    if !tape.is_block(rel.value) {
                        continue;
                    }
                    let r = Some(rel.value);
                    let (last_war, war, score) = (tape.scalar_string(r, b"last_war"), tape.to_int(r, b"war"), tape.to_int(r, b"war_score"));
                    if last_war.is_none() && war.is_none() && score.is_none() {
                        continue;
                    }
                    let other = key_int(tape, rel.key);
                    let truce = match (&last_war, war) {
                        (Some(lw), None) => truce_end(lw, score.unwrap_or(0)),
                        _ => None,
                    };
                    if let (Some(end), Some(today)) = (&truce, today) {
                        if parse_save_date(end).map(date_to_days).is_some_and(|e| e > today) {
                            kind.push(Some("truce".to_string()));
                            first.push(Some(country_id));
                            second.push(other);
                            object.push(None);
                            start.push(last_war.clone());
                            expiration.push(Some(end.clone()));
                            progress.push(score.map(|s| s as f64));
                            monthly.push(None);
                        }
                    }
                    r_country.push(Some(country_id));
                    r_other.push(other);
                    r_last_war.push(last_war);
                    r_war.push(war);
                    r_score.push(score);
                    r_trust.push(tape.to_float(r, b"trust"));
                    r_disposition.push(tape.scalar_string(r, b"disposition"));
                    r_truce.push(truce);
                }
                continue;
            }
            let targets = tape.first_block(d, b"named_targets");
            let obj = targets.and_then(|t| {
                tape.items(t).iter().find_map(|item| tape.scalar_string(tape.first_block(Some(*item), b"target"), b"object"))
            });
            kind.push(Some(tape.text(entry.key).to_string()));
            first.push(tape.to_int(d, b"first"));
            second.push(tape.to_int(d, b"second"));
            object.push(obj);
            start.push(tape.scalar_string(d, b"start_date"));
            expiration.push(tape.scalar_string(d, b"expiration_date"));
            progress.push(tape.to_float(d, b"progress"));
            monthly.push(tape.to_float(d, b"monthly"));
        }
    }
    let mut table = Table::new();
    table.push("kind", Column::Str(kind));
    table.push("first", Column::Int(first));
    table.push("second", Column::Int(second));
    table.push("object", Column::Str(object));
    table.push("start_date", Column::Str(start));
    table.push("expiration_date", Column::Str(expiration));
    table.push("progress", Column::Float(progress));
    table.push("monthly", Column::Float(monthly));
    let mut relations = Table::new();
    relations.push("country_id", Column::Int(r_country));
    relations.push("other_id", Column::Int(r_other));
    relations.push("last_war", Column::Str(r_last_war));
    relations.push("war", Column::Int(r_war));
    relations.push("war_score", Column::Int(r_score));
    relations.push("trust", Column::Float(r_trust));
    relations.push("disposition", Column::Str(r_disposition));
    relations.push("truce_end", Column::Str(r_truce));
    (table, relations)
}

fn section_block<'a>(sections: &HashMap<String, SectionValue>, key: &str) -> Result<(usize, usize)> {
    match sections.get(key) {
        Some(SectionValue::Block { start, end }) => Ok((*start, *end)),
        Some(SectionValue::Atom(_)) => bail!("Section {key:?} is not a block."),
        None => bail!("save is missing required section {key:?}"),
    }
}

fn raw_section<'a>(body: &'a [u8], sections: &HashMap<String, SectionValue>, key: &str) -> Option<&'a [u8]> {
    match sections.get(key)? {
        SectionValue::Block { start, end } => Some(&body[*start..*end]),
        SectionValue::Atom(_) => None,
    }
}

/// Extract every raw table from a save body.
pub fn extract(body: &[u8], patterns: &Patterns) -> Result<Extracted> {
    let mut timings = Vec::new();
    let clock = std::time::Instant::now();
    let keys: Vec<&str> = TARGET_SECTIONS
        .iter()
        .chain(REFERENCE_SECTIONS.iter())
        .chain(LANGUAGE_SECTIONS.iter())
        .chain(AI_SECTIONS.iter())
        .copied()
        .collect();
    let sections = extract_top_level_sections(body, &keys)?;
    timings.push(("sections", clock.elapsed().as_secs_f64()));

    let parse = |key: &str| -> Result<Tape> {
        let (start, end) = section_block(&sections, key)?;
        Tape::parse(body, start, end).with_context(|| format!("parsing section {key}"))
    };
    let clock = std::time::Instant::now();
    let ((metadata, locations), ((markets, buildings), (pops, (countries, ((provinces, province_food), subjects))))) = rayon::join(
        || rayon::join(|| parse("metadata"), || parse("locations")),
        || {
            rayon::join(
                || rayon::join(|| parse("market_manager"), || parse("building_manager")),
                || {
                    rayon::join(
                        || references::population(patterns, raw_section(body, &sections, "population")),
                        || {
                            rayon::join(
                                || references::countries(patterns, raw_section(body, &sections, "countries")),
                                || {
                                    rayon::join(
                                        || {
                                            let section = raw_section(body, &sections, "provinces");
                                            (references::provinces(patterns, section), references::province_food(patterns, section))
                                        },
                                        || references::subjects(patterns, raw_section(body, &sections, "diplomacy_manager")),
                                    )
                                },
                            )
                        },
                    )
                },
            )
        },
    );
    let (metadata, locations, markets, buildings) = (metadata?, locations?, markets?, buildings?);
    timings.push(("parse", clock.elapsed().as_secs_f64()));

    // AI building candidates (countries.database.*.ai_memory.building_candidates), parsed on their own tape
    let clock = std::time::Instant::now();
    // optional: small test saves have no countries or construction_manager section
    let countries_tape = match sections.contains_key("countries") {
        true => Some(parse("countries")?),
        false => None,
    };
    let building_candidates = building_candidates_table(countries_tape.as_ref());
    let country_ai = country_ai_table(countries_tape.as_ref());
    let country_budget = country_budget_table(countries_tape.as_ref());
    let country_tariffs = country_tariffs_table(countries_tape.as_ref());
    let country_variables = country_variables_table(countries_tape.as_ref());
    let country_advances = country_advances_table(countries_tape.as_ref());
    let country_government = country_government_table(countries_tape.as_ref());
    let country_area_preferences = country_area_preferences_table(countries_tape.as_ref());
    let (country_conquer_desire_locations, country_conquer_desire_targets, country_expansion_targets) =
        country_conquer_desire_tables(countries_tape.as_ref());
    let peace_offers = peace_offers_table(countries_tape.as_ref());
    let mut expedition_rows = ExpeditionRows::default();
    expedition_rows.completed(countries_tape.as_ref());
    let mut timed = TimedModifierRows::default();
    if let Some(t) = countries_tape.as_ref() {
        timed_modifiers_rows(t, t.first_block(Some(t.root), b"database"), "country", &mut timed);
    }
    drop(countries_tape);
    let province_vars = if sections.contains_key("provinces") {
        let t = parse("provinces")?;
        timed_modifiers_rows(&t, t.first_block(Some(t.root), b"database"), "province", &mut timed);
        province_variable_rows(Some(&t))
    } else {
        Vec::new()
    };
    let disasters = match sections.contains_key("disaster_manager") {
        true => disasters_table(Some(&parse("disaster_manager")?)),
        false => disasters_table(None),
    };
    let cabinet_actions = match sections.contains_key("cabinet_manager") {
        true => cabinet_actions_table(Some(&parse("cabinet_manager")?)),
        false => cabinet_actions_table(None),
    };
    let works_of_art = match sections.contains_key("work_of_art_manager") {
        true => works_of_art_table(Some(&parse("work_of_art_manager")?)),
        false => works_of_art_table(None),
    };
    let (disease_outbreaks, disease_deaths, disease_outbreak_locations, disease_location_state) = match sections.contains_key("disease_outbreak_manager") {
        true => disease_tables(Some(&parse("disease_outbreak_manager")?)),
        false => disease_tables(None),
    };
    let estates = match sections.contains_key("estate_manager") {
        true => estates_table(Some(&parse("estate_manager")?)),
        false => estates_table(None),
    };
    let town_rights = match sections.contains_key("townrights_manager") {
        true => town_rights_table(Some(&parse("townrights_manager")?)),
        false => town_rights_table(None),
    };
    let industry_promotions = match sections.contains_key("industrypromotions_manager") {
        true => industry_promotions_table(Some(&parse("industrypromotions_manager")?)),
        false => industry_promotions_table(None),
    };
    let subunits = match sections.contains_key("subunit_manager") {
        true => subunits_table(Some(&parse("subunit_manager")?)),
        false => subunits_table(None),
    };
    let explorations = match sections.contains_key("exploration_manager") {
        true => explorations_table(Some(&parse("exploration_manager")?)),
        false => explorations_table(None),
    };
    if sections.contains_key("expedition_manager") {
        expedition_rows.running(Some(&parse("expedition_manager")?));
    }
    let expeditions = expedition_rows.into_table();
    let colonies = match sections.contains_key("colony_manager") {
        true => colonies_table(Some(&parse("colony_manager")?)),
        false => colonies_table(None),
    };
    let character_tape = match sections.contains_key("character_db") {
        true => Some(parse("character_db")?),
        false => None,
    };
    let explorers = explorers_table(character_tape.as_ref());
    let artists = artists_table(character_tape.as_ref());
    drop(character_tape);
    let io_special_status = match sections.contains_key("international_organization_manager") {
        true => io_special_status_table(Some(&parse("international_organization_manager")?)),
        false => io_special_status_table(None),
    };
    let situations = match sections.contains_key("situation_manager") {
        true => situations_table(Some(&parse("situation_manager")?)),
        false => situations_table(None),
    };
    let game_rules = match sections.contains_key("game_rules") {
        true => game_rules_table(Some(&parse("game_rules")?)),
        false => game_rules_table(None),
    };
    let (rebels, rebel_pops) = match sections.contains_key("rebel_manager") {
        true => rebels_tables(Some(&parse("rebel_manager")?)),
        false => rebels_tables(None),
    };
    let (war_participants, wars) = match sections.contains_key("war_manager") {
        true => {
            let t = parse("war_manager")?;
            (war_participants_table(Some(&t)), wars_table(Some(&t)))
        }
        false => (war_participants_table(None), wars_table(None)),
    };
    let trades = {
        let trade_tape = match sections.contains_key("trade_manager") {
            true => Some(parse("trade_manager")?),
            false => None,
        };
        let path_tape = match sections.contains_key("trade_path_manager") {
            true => Some(parse("trade_path_manager")?),
            false => None,
        };
        trades_table(trade_tape.as_ref(), path_tape.as_ref())
    };
    let constructions = match sections.contains_key("construction_manager") {
        true => constructions_table(Some(&parse("construction_manager")?)),
        false => constructions_table(None),
    };
    timings.push(("building_candidates", clock.elapsed().as_secs_f64()));

    let clock = std::time::Instant::now();
    // metadata and the location slugs (compatibility.locations, 1-based)
    let meta_root = Some(metadata.root);
    let date = metadata.scalar_string(meta_root, b"date");
    let playthrough_id = metadata.scalar_string(meta_root, b"playthrough_id");
    let mut meta = Table::new();
    meta.push("date", Column::Str(vec![date.clone()]));
    meta.push("playthrough_name", Column::Str(vec![metadata.scalar_string(meta_root, b"playthrough_name")]));
    meta.push("save_label", Column::Str(vec![metadata.scalar_string(meta_root, b"save_label")]));
    meta.push("playthrough_id", Column::Str(vec![playthrough_id.clone()]));
    let compatibility = metadata.first_block(meta_root, b"compatibility");
    let mut slugs: HashMap<i64, String> = HashMap::new();
    let mut slug_ids = Vec::new();
    let mut slug_values = Vec::new();
    if let Some(list) = metadata.first_block(compatibility, b"locations") {
        for (index, value) in metadata.list_scalars(list).enumerate() {
            let slug = value.to_py_str();
            slugs.insert(index as i64 + 1, slug.clone());
            slug_ids.push(Some(index as i64 + 1));
            slug_values.push(Some(slug));
        }
    }
    let mut slug_table = Table::new();
    slug_table.push("location_id", Column::Int(slug_ids));
    slug_table.push("slug", Column::Str(slug_values));

    let (diplomacy, country_relations) = match sections.contains_key("diplomacy_manager") {
        true => diplomacy_tables(Some(&parse("diplomacy_manager")?), date.as_deref()),
        false => diplomacy_tables(None, None),
    };
    let located = locations_table(&locations, &slugs, &pops);
    let location_variables = location_variables_table(&locations);
    let location_estate_tax = location_estate_tax_table(&locations);
    let location_institutions = location_institutions_table(&locations);
    let location_war = location_war_table(&locations);
    let location_state = location_state_table(&locations);
    let location_pop_changes = location_pop_changes_table(&locations);
    let location_levies = location_levies_table(&locations);
    let migrations = migrations_table(&locations);
    timed_modifiers_rows(&locations, locations.first_block(Some(locations.root), b"locations"), "location", &mut timed);
    let timed_modifiers = timed.into_table();
    let pops_rows = pops_table(&locations, &pops);
    let (languages, cultures) = language_tables(body, &sections)?;
    let roads = roads_table(body, &sections)?;
    let religions = religions_table(body, &sections)?;
    let (markets_table, goods_table) = markets_tables(&markets, &slugs);
    let market_migration_receivers = market_migration_receivers_table(&markets);
    let merchants = merchants_table(&markets);
    let buildings_table = buildings_table(&buildings, &slugs, &located.market_by_location);
    let building_method_inputs = building_method_inputs_table(&buildings);

    let mut countries_table = Table::new();
    {
        let c = &countries;
        let ints = |f: fn(&references::Country) -> Option<i64>| Column::Int(c.iter().map(f).collect());
        let floats = |f: fn(&references::Country) -> Option<f64>| Column::Float(c.iter().map(f).collect());
        let strs = |f: fn(&references::Country) -> Option<String>| Column::Str(c.iter().map(f).collect());
        countries_table.push("country_id", Column::Int(c.iter().map(|r| Some(r.id)).collect()));
        countries_table.push("tag", strs(|r| r.tag.clone()));
        countries_table.push("name", strs(|r| r.name.clone()));
        countries_table.push("country_type", strs(|r| r.country_type.clone()));
        countries_table.push("rank", strs(|r| r.rank.clone()));
        countries_table.push("capital", ints(|r| r.capital));
        countries_table.push("primary_culture", ints(|r| r.primary_culture));
        countries_table.push("primary_religion", ints(|r| r.primary_religion));
        countries_table.push("population", floats(|r| r.population));
        countries_table.push("gold", floats(|r| r.gold));
        countries_table.push("stability", floats(|r| r.stability));
        countries_table.push("prestige", floats(|r| r.prestige));
        countries_table.push("government_power", floats(|r| r.government_power));
        countries_table.push("purity", floats(|r| r.purity));
        countries_table.push("righteousness", floats(|r| r.righteousness));
        countries_table.push("expense", floats(|r| r.expense));
        countries_table.push("loan_capacity", floats(|r| r.loan_capacity));
        countries_table.push("coin_minting", floats(|r| r.coin_minting));
        countries_table.push("score_ADM", floats(|r| r.score_adm));
        countries_table.push("score_MIL", floats(|r| r.score_mil));
        countries_table.push("owned_locations_count", ints(|r| Some(r.owned_locations_count)));
        countries_table.push("controlled_locations_count", ints(|r| Some(r.controlled_locations_count)));
        countries_table.push("core_locations_count", ints(|r| Some(r.core_locations_count)));
        countries_table.push("map_color", strs(|r| r.map_color.clone()));
    }
    let mut subjects_table = Table::new();
    subjects_table.push("subject_id", Column::Int(subjects.iter().map(|s| Some(s.0)).collect()));
    subjects_table.push("overlord_country_id", Column::Int(subjects.iter().map(|s| Some(s.1)).collect()));
    subjects_table.push("subject_type", Column::Str(subjects.iter().map(|s| Some(s.2.clone())).collect()));
    let mut provinces_table = Table::new();
    provinces_table.push("province_id", Column::Int(provinces.iter().map(|p| Some(p.0)).collect()));
    provinces_table.push("province_definition", Column::Str(provinces.iter().map(|p| p.1.clone()).collect()));
    provinces_table.push("capital_location_id", Column::Int(provinces.iter().map(|p| p.2).collect()));
    provinces_table.push("owner_country_id", Column::Int(provinces.iter().map(|p| p.3).collect()));
    let mut province_food_table = Table::new();
    province_food_table.push("province_id", Column::Int(province_food.iter().map(|p| Some(p.id)).collect()));
    province_food_table.push("max_food_value", Column::Float(province_food.iter().map(|p| p.max_food_value).collect()));
    province_food_table.push("food_current", Column::Float(province_food.iter().map(|p| p.food_current).collect()));
    province_food_table.push("cached_food_change", Column::Float(province_food.iter().map(|p| p.cached_food_change).collect()));
    province_food_table.push(
        "cached_structural_food_change",
        Column::Float(province_food.iter().map(|p| p.cached_structural_food_change).collect()),
    );
    province_food_table.push("base_food_consumption", Column::Float(province_food.iter().map(|p| p.base_food_consumption).collect()));
    province_food_table.push("food_growth_modifier", Column::Float(province_food.iter().map(|p| p.food_growth_modifier).collect()));
    province_food_table.push("food_storage_growth_term", Column::Float(province_food.iter().map(|p| p.food_storage_growth_term).collect()));
    province_food_table.push("food_surplus_growth_term", Column::Float(province_food.iter().map(|p| p.food_surplus_growth_term).collect()));
    // the Tavern's 36-month running average of the province's food balance (province variable; null without it, so
    // saves from before it and provinces it has not reached yet read null)
    let tav_bal_avg: HashMap<i64, f64> = province_vars.iter().filter(|r| r.1 == "pp_tav_bal_avg").map(|r| (r.0, r.2)).collect();
    province_food_table.push("pp_tav_bal_avg", Column::Float(province_food.iter().map(|p| tav_bal_avg.get(&p.id).copied()).collect()));
    let province_variables = province_variables_table(&province_vars);
    timings.push(("tables", clock.elapsed().as_secs_f64()));

    Ok(Extracted {
        tables: vec![
            ("metadata", meta),
            ("location_slugs", slug_table),
            ("countries_raw", countries_table),
            ("subjects_raw", subjects_table),
            ("provinces_raw", provinces_table),
            ("province_food", province_food_table),
            ("province_variables", province_variables),
            ("building_candidates", building_candidates),
            ("country_ai", country_ai),
            ("country_budget", country_budget),
            ("country_tariffs", country_tariffs),
            ("country_variables", country_variables),
            ("country_advances", country_advances),
            ("country_government", country_government),
            ("country_area_preferences", country_area_preferences),
            ("country_conquer_desire_locations", country_conquer_desire_locations),
            ("country_conquer_desire_targets", country_conquer_desire_targets),
            ("country_expansion_targets", country_expansion_targets),
            ("game_rules", game_rules),
            ("constructions", constructions),
            ("war_participants", war_participants),
            ("wars", wars),
            ("rebels", rebels),
            ("rebel_pops", rebel_pops),
            ("peace_offers", peace_offers),
            ("situations", situations),
            ("io_special_status", io_special_status),
            ("diplomacy", diplomacy),
            ("country_relations", country_relations),
            ("trades", trades),
            ("merchants", merchants),
            ("estates", estates),
            ("town_rights", town_rights),
            ("industry_promotions", industry_promotions),
            ("subunits", subunits),
            ("explorations", explorations),
            ("colonies", colonies),
            ("expeditions", expeditions),
            ("explorers", explorers),
            ("artists", artists),
            ("locations_raw", located.table),
            ("markets_raw", markets_table),
            ("market_goods_raw", goods_table),
            ("buildings_raw", buildings_table),
            ("building_method_inputs", building_method_inputs),
            ("location_variables", location_variables),
            ("location_estate_tax", location_estate_tax),
            ("location_institutions", location_institutions),
            ("location_war", location_war),
            ("location_state", location_state),
            ("location_pop_changes", location_pop_changes),
            ("location_levies", location_levies),
            ("migrations", migrations),
            ("market_migration_receivers", market_migration_receivers),
            ("timed_modifiers", timed_modifiers),
            ("disasters", disasters),
            ("works_of_art", works_of_art),
            ("cabinet_actions", cabinet_actions),
            ("disease_outbreaks", disease_outbreaks),
            ("disease_deaths", disease_deaths),
            ("disease_outbreak_locations", disease_outbreak_locations),
            ("disease_location_state", disease_location_state),
            ("languages", languages),
            ("cultures", cultures),
            ("roads", roads),
            ("pops", pops_rows),
            ("religions", religions),
        ],
        countries,
        provinces,
        date,
        playthrough_id,
        timings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn location_state_reads_winter() {
        let text = b"{ locations = { 1 = { owner = 5 winter = normal prosperity = 0.5 } 2 = { owner = 5 } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = location_state_table(&tape);
        assert_eq!(table.rows(), 2);
        let winter = table.columns.iter().find(|(name, _)| *name == "winter").map(|(_, c)| c).unwrap();
        match winter {
            Column::Str(values) => assert_eq!(values, &vec![Some("normal".to_string()), None]),
            _ => panic!("winter is not a string column"),
        }
    }

    #[test]
    fn country_government_rows_read_privileges_and_laws() {
        let text = b"{ database = { 7 = { government = { implemented_privileges = { { object = partial_yield date = 1337.4.1 } } implemented_laws = { distribution_of_power_law = { object = dop_favor_the_nobles date = 1337.4.1 } } } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = country_government_table(Some(&tape));
        assert_eq!(table.rows(), 2);
        let object = table.columns.iter().find(|(name, _)| *name == "object").map(|(_, c)| c).unwrap();
        match object {
            Column::Str(values) => assert_eq!(values, &vec![Some("partial_yield".to_string()), Some("dop_favor_the_nobles".to_string())]),
            _ => panic!("object is not a string column"),
        }
    }

    #[test]
    fn timed_modifiers_rows_read_list_items() {
        let text = b"{ database = { 5 = { timed_modifiers = { timed_modifiers = { { modifier = looted date = 1400.1.1 start_date = 1390.1.1 size = 1 } { modifier = x date = 9999.1.1 start_date = 1337.4.1 size = 0.5 } } } } 6 = { gold = 1 } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let mut rows = TimedModifierRows::default();
        timed_modifiers_rows(&tape, tape.first_block(Some(tape.root), b"database"), "country", &mut rows);
        assert_eq!(rows.modifier, vec![Some("looted".to_string()), Some("x".to_string())]);
        assert_eq!(rows.size, vec![Some(1.0), Some(0.5)]);
        assert_eq!(rows.into_table().rows(), 2);
    }

    #[test]
    fn diplomacy_rows_per_relation_and_running_truce() {
        let text = b"{ 7 = { last_war = 1560.1.1 enemies = { 9 } rivals_2 = { list = { { country = 9 date = 1500.2.3 } } } relations = { 9 = { trust = 40 disposition = hostile last_war = 1570.3.1 war_score = 50 } 10 = { trust = 1 } 11 = { last_war = 1500.1.1 } } } dependency = { first = 7 second = 12 named_targets = { { flag = subject_type target = { type = subject_type object = union } } } start_date = 1400.1.1 } scripted_mutual = { first = 7 second = 13 named_targets = { { flag = scripted_relation_type target = { type = relation_type object = alliance } } } start_date = 1450.1.1 } annex = { first = 7 second = 12 progress = 20.5 monthly = 0.5 start_date = 1570.1.1 } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let (diplomacy, relations) = diplomacy_tables(Some(&tape), Some("1575.1.1"));
        // rival, enemy, truce (7-9 only: 7-11 ended in 1505), dependency, scripted_mutual, annex
        assert_eq!(diplomacy.rows(), 6);
        assert_eq!(relations.rows(), 2);
        // 50 % war score: 5 + 10 x 0.5 = 10 years
        assert_eq!(truce_end("1570.3.1", 50).as_deref(), Some("1580.3.1"));
        assert_eq!(truce_end("1500.1.1", 0).as_deref(), Some("1505.1.1"));
        assert_eq!(truce_end("1500.1.1", 5).as_deref(), Some("1505.7.1"));
        assert_eq!(diplomacy_tables(None, None).0.rows(), 0);
    }

    #[test]
    fn town_rights_rows_per_granted_right() {
        let text = b"{ database = { 38 = { location = 1066 type = magdeburg_rights_town_rights } 41 = { location = 7 type = tooling_charter } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = town_rights_table(Some(&tape));
        assert_eq!(table.rows(), 2);
        assert_eq!(town_rights_table(None).rows(), 0);
    }

    #[test]
    fn industry_promotions_rows_per_promotion() {
        let text = b"{ database = { 3 = { country = 1839 area = upper_saxony_area type = crafts } 4 = none 9 = { country = 7 area = x_area type = textiles } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = industry_promotions_table(Some(&tape));
        assert_eq!(table.rows(), 2);
        assert_eq!(industry_promotions_table(None).rows(), 0);
    }

    #[test]
    fn subunits_rows_flag_levies_and_default_full_strength() {
        let text = b"{ database = { 5 = { owner = 7 unit = 2 type = a_footmen home = 30 levies = { 17272 17273 } missing = { demand = levy_maintenance cloth = 0.25 salt = 0.5 } } 6 = none 9 = { owner = 8 unit = 3 type = a_pikemen strength = 0.5 home = 31 mercenary = 234881033 missing = { demand = pikemen_maintenance } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = subunits_table(Some(&tape));
        assert_eq!(table.rows(), 2);
        assert_eq!(subunits_table(None).rows(), 0);
    }

    #[test]
    fn disease_rows_per_outbreak_and_country_deaths() {
        let text = b"{ data = { { type = smallpox countries = { { county = 5 deaths = { { deaths = 1.5 disease_outbreak = 9 } { deaths = 0.25 disease_outbreak = 11 } } } } } } database = { 9 = { outbreak_date = 1337.8.1 died_out_date = 1340.1.1 locations_ever_affected = { 1 2 3 } locations = 4 parameter = { origin = 4 type = smallpox } } 11 = { outbreak_date = 1341.1.1 locations_ever_affected = 7 parameter = { origin = 7 type = smallpox } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let (outbreaks, deaths, locations, _) = disease_tables(Some(&tape));
        assert_eq!(outbreaks.rows(), 2);
        assert_eq!(deaths.rows(), 2);
        assert_eq!(locations.rows(), 4); // 1 2 3 of outbreak 9, 7 of outbreak 11
        assert_eq!(disease_tables(None).1.rows(), 0);
    }

    #[test]
    fn expedition_rows_completed_and_running() {
        // field values as in SAVE_SCHEMA.tsv (1.4.9): completed_expeditions per country, expedition_manager.database
        let countries = b"{ database = { 7 = { completed_expeditions = { { expedition_type = mining_survey_expedition start = 1482.4.4 end_date = 1482.9.20 leader = 114037 location = 1 } { expedition_type = pp_prospecting_expedition start = 1500.1.1 end_date = 1501.2.3 expedition_failed = yes leader = 5 location = 2984 } } } 8 = { gold = 1 } 9 = none } }";
        let tape = Tape::parse(countries, 0, countries.len()).unwrap();
        let mut rows = ExpeditionRows::default();
        rows.completed(Some(&tape));
        let running = b"{ database = { 3 = none 4 = { expedition_type = pp_coastal_survey_expedition owner = 1825 leader = 83933331 start = 1535.7.28 path = { 1068 1069 1070 } path_index = 1 dynamic_waypoints = { 2984 2985 } days_at_waypoint = 1 status = InPort variables = { data = { { flag = pp_exp_finds data = { type = value identity = 200000 } } { flag = pp_exp_areas data = { type = value identity = 300000 } } { flag = pp_exp_homeward data = { type = boolean identity = 1 } } { flag = clues data = { type = value identity = 400000 } } } } } } }";
        let tape = Tape::parse(running, 0, running.len()).unwrap();
        rows.running(Some(&tape));
        assert_eq!(rows.country_id, vec![Some(7), Some(7), Some(1825)]);
        assert_eq!(rows.failed, vec![Some(false), Some(true), None]);
        assert_eq!(rows.running, vec![Some(false), Some(false), Some(true)]);
        assert_eq!(rows.location_id, vec![Some(1), Some(2984), Some(1069)]);
        assert_eq!(rows.expedition_id, vec![None, None, Some(4)]);
        assert_eq!(rows.waypoints[2], Some(2));
        assert_eq!(rows.finds[2], Some(2.0));
        assert_eq!(rows.areas[2], Some(3.0));
        assert_eq!(rows.purse[2], None);
        assert_eq!(rows.into_table().rows(), 3);
        let mut empty = ExpeditionRows::default();
        empty.completed(None);
        empty.running(None);
        assert_eq!(empty.into_table().rows(), 0);
    }

    #[test]
    fn pp_variables_read_values_and_flags() {
        let text = b"{ locations = { 5 = { variables = { data = { { flag = pp_site_gems data = { type = value identity = 300000 } } { flag = pp_surveyed_minerals data = { type = boolean identity = 1 } } { flag = pp_site_hidden_land data = { type = value } } { flag = other data = { type = value identity = 100000 } } { flag = pp_neg data = { type = value identity = 18446744073709451616 } } } } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = location_variables_table(&tape);
        assert_eq!(table.rows(), 3); // value 0 (no identity) and non-pp_ flags are not listed
        let mut out = Vec::new();
        let vars = tape.first_block(tape.first_block(tape.first_block(Some(tape.root), b"locations"), b"5"), b"variables").unwrap();
        collect_pp_variables(&tape, vars, &mut out);
        assert_eq!(
            out,
            vec![("pp_site_gems".to_string(), 3.0), ("pp_surveyed_minerals".to_string(), 1.0), ("pp_neg".to_string(), -1.0)]
        );
    }

    #[test]
    fn province_variables_read_per_province() {
        let text = b"{ database = { 3 = { variables = { data = { { flag = pp_tav_bal_avg data = { type = value identity = 18446744073708551616 } } { flag = pp_stored_food_months data = { type = value identity = 11826236 } } { flag = other data = { type = value identity = 100000 } } } } } 4 = { owner = 1 } 5 = none } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let rows = province_variable_rows(Some(&tape));
        assert_eq!(rows, vec![(3, "pp_tav_bal_avg".to_string(), -10.0), (3, "pp_stored_food_months".to_string(), 118.26236)]);
        assert_eq!(province_variables_table(&rows).rows(), 2);
        assert!(province_variable_rows(None).is_empty());
    }

    #[test]
    fn migrations_rows_per_migrating_pop() {
        let text = b"{ locations = { 7 = { population = { last_months_migrations = { { from_pop = 11 destination = 36 pop_type = nobles pop_culture = 5 pop_religion = 15 amount = 0.001 allow = yes } { from_pop = 12 destination = 36 pop_type = peasants pop_culture = 5 pop_religion = 15 amount = 0.25 } } } } 8 = { owner = 3 } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = migrations_table(&tape);
        assert_eq!(table.rows(), 2);
        let text = b"{ database = { 4 = { center = 9 migration = { 845 846 } } 5 = { center = 1 } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        assert_eq!(market_migration_receivers_table(&tape).rows(), 2);
    }

    #[test]
    fn location_pop_changes_rows_per_pop_type_and_cause() {
        let text = b"{ locations = { 7 = { population = { pop_stats = { peasants = { unemployed = 1.0 changes = { Starvation = -0.5 Reproduction = 0.25 } } laborers = { last = 0.1 } } } } 8 = { owner = 3 } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let table = location_pop_changes_table(&tape);
        assert_eq!(table.rows(), 2);
    }

    #[test]
    fn unemployed_peasants_include_assimilation_and_levies() {
        let text = b"{ population = { pop_stats = { peasants = { unemployed = 12.0 changes = { Starvation = -1.0 Assimilation = -4.0 LeviesOut = -3.0 } } laborers = { unemployed = 7.0 changes = { Assimilation = 4.0 } } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let unemployed = unemployed_by_pop(&tape, tape.root);
        assert_eq!(unemployed.get("peasants"), 5.0);
        assert_eq!(unemployed.get("laborers"), 7.0);
        assert_eq!(unemployed.sum(), 12.0);

        let text = b"{ population = { pop_stats = { peasants = { unemployed = 2.0 changes = { Assimilation = -4.0 } } } } }";
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        assert_eq!(unemployed_by_pop(&tape, tape.root).get("peasants"), 0.0);
    }

    #[test]
    fn python_sum_is_compensated() {
        // CPython >= 3.12 sum(): Neumaier-compensated
        assert_eq!(py_sum([0.1, 0.2, 0.3]), 0.6);
        assert_eq!(py_sum([1e100, 1.0, -1e100]), 1.0);
        assert_eq!(py_sum(std::iter::empty()), 0.0);
    }
}
