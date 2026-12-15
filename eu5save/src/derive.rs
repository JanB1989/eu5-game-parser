//! Final tables from the raw extraction plus game data, mirroring the exporter's derived tables exactly:
//! `_locations_table` (labels, hierarchy), `_market_tables` (goods metadata), `_building_tables`,
//! `_market_food_table`, `_market_good_bucket_flows`, `_population_flow_table`, `_flow_tables`
//! (method/RGO allocation, unattributed rows) and `_accounting_check_rows`.
//!
//! Float operations keep Python's order: `sum()` is Neumaier (`py_sum`), running totals are plain `+=`,
//! `max(a, b)` keeps `a` unless `b > a`.

use std::collections::{BTreeSet, HashMap};

use crate::extract::{Extracted, POP_TYPES};
use crate::gamedata::{GameData, HierarchyRow, MethodRow};
use crate::pyscalar::{or_zero, py_sum};
use crate::references::Country;
use crate::table::{Column, Table};

const FLOAT_TOLERANCE: f64 = 1e-6;

/// Final tables (plus the raw country/subject tables the Python assembler turns into `countries`).
pub fn finish(mut extracted: Extracted, game: &GameData) -> Vec<(&'static str, Table)> {
    let mut take = |name: &str| -> Table {
        let at = extracted.tables.iter().position(|(n, _)| *n == name).unwrap_or_else(|| panic!("no table {name}"));
        extracted.tables.remove(at).1
    };
    let metadata = take("metadata");
    let location_variables = take("location_variables");
    let location_estate_tax = take("location_estate_tax");
    let location_institutions = take("location_institutions");
    let location_war = take("location_war");
    let location_state = take("location_state");
    let location_pop_changes = take("location_pop_changes");
    let location_levies = take("location_levies");
    let migrations = take("migrations");
    let market_migration_receivers = take("market_migration_receivers");
    let timed_modifiers = take("timed_modifiers");
    let disasters = take("disasters");
    let works_of_art = take("works_of_art");
    let cabinet_actions = take("cabinet_actions");
    let disease_outbreaks = take("disease_outbreaks");
    let disease_deaths = take("disease_deaths");
    let disease_outbreak_locations = take("disease_outbreak_locations");
    let disease_location_state = take("disease_location_state");
    let languages = take("languages");
    let cultures = take("cultures");
    let roads = take("roads");
    let pops = take("pops");
    let religions = take("religions");
    let province_food = take("province_food");
    let province_variables = take("province_variables");
    let building_candidates = take("building_candidates");
    let country_ai = take("country_ai");
    let country_budget = take("country_budget");
    let country_tariffs = take("country_tariffs");
    let country_variables = take("country_variables");
    let country_advances = take("country_advances");
    let country_government = take("country_government");
    let country_area_preferences = take("country_area_preferences");
    let game_rules = take("game_rules");
    let constructions = take("constructions");
    let war_participants = take("war_participants");
    let wars = take("wars");
    let rebels = take("rebels");
    let rebel_pops = take("rebel_pops");
    let peace_offers = take("peace_offers");
    let situations = take("situations");
    let io_special_status = take("io_special_status");
    let diplomacy = take("diplomacy");
    let country_relations = take("country_relations");
    let trades = take("trades");
    let merchants = take("merchants");
    let estates = take("estates");
    let town_rights = take("town_rights");
    let industry_promotions = take("industry_promotions");
    let subunits = take("subunits");
    let explorations = take("explorations");
    let colonies = take("colonies");
    let expeditions = take("expeditions");
    let explorers = take("explorers");
    let artists = take("artists");
    let building_method_inputs = take("building_method_inputs");
    let countries_raw = take("countries_raw");
    let subjects_raw = take("subjects_raw");
    let provinces_raw = take("provinces_raw");
    let locations = finish_locations(take("locations_raw"), &extracted.countries, &extracted.provinces, &game.hierarchy);
    let markets = take("markets_raw");
    let goods = finish_market_goods(take("market_goods_raw"), game);
    let (buildings, methods) = finish_buildings(take("buildings_raw"), game);
    let food = market_food(&markets);
    let buckets = bucket_flows(&goods);
    let (population, (flows, rgo, accounting)) = rayon::join(
        || population_flows(game, &locations, &buildings, &methods, &goods),
        || flow_tables(game, &locations, &buildings, &methods, &goods, &buckets),
    );
    vec![
        ("metadata", metadata),
        ("countries_raw", countries_raw),
        ("subjects_raw", subjects_raw),
        ("provinces_raw", provinces_raw),
        ("locations", locations),
        ("markets", markets),
        ("market_food", food),
        ("market_goods", goods),
        ("market_good_bucket_flows", bucket_flow_table(&buckets)),
        ("buildings", buildings),
        ("building_methods", methods),
        ("rgo_flows", rgo),
        ("production_method_good_flows", flows),
        ("production_method_population_flows", population),
        ("accounting_checks", accounting),
        ("location_variables", location_variables),
        ("location_estate_tax", location_estate_tax),
        ("location_institutions", location_institutions),
        ("town_rights", town_rights),
        ("industry_promotions", industry_promotions),
        ("subunits", subunits),
        ("explorations", explorations),
        ("colonies", colonies),
        ("expeditions", expeditions),
        ("explorers", explorers),
        ("artists", artists),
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
        ("pops", pops),
        ("religions", religions),
        ("province_food", province_food),
        ("province_variables", province_variables),
        ("building_candidates", building_candidates),
        ("country_ai", country_ai),
        ("country_budget", country_budget),
        ("country_tariffs", country_tariffs),
        ("country_variables", country_variables),
        ("country_advances", country_advances),
        ("country_government", country_government),
        ("country_area_preferences", country_area_preferences),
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
        ("building_method_inputs", building_method_inputs),
    ]
}

/// Python `max(a, b)`.
#[inline]
fn py_max(a: f64, b: f64) -> f64 {
    if b > a {
        b
    } else {
        a
    }
}

/// Python `min(a, b)`.
#[inline]
fn py_min(a: f64, b: f64) -> f64 {
    if b < a {
        b
    } else {
        a
    }
}

fn truthy(s: &Option<String>) -> bool {
    s.as_deref().is_some_and(|v| !v.is_empty())
}

fn minus_one(id: Option<i64>) -> i64 {
    match id {
        Some(v) if v != 0 => v,
        _ => -1,
    }
}

/// `_locations_table` columns that need the countries, provinces and the location hierarchy.
pub fn finish_locations(
    mut raw: Table,
    countries: &[Country],
    provinces: &[crate::references::Province],
    hierarchy: &HashMap<String, HierarchyRow>,
) -> Table {
    let country_by_id: HashMap<i64, &Country> = countries.iter().map(|c| (c.id, c)).collect();
    let province_by_id: HashMap<i64, &Option<String>> = provinces.iter().map(|(id, d, _, _)| (*id, d)).collect();
    let label = |id: Option<i64>, pick: fn(&Country) -> &Option<String>| -> Option<String> {
        match country_by_id.get(&minus_one(id)).map(|c| pick(c)) {
            Some(Some(value)) if !value.is_empty() => Some(value.clone()),
            _ => id.map(|v| format!("Country #{v}")),
        }
    };
    let n = raw.rows();
    let owners = raw.ints("owner").to_vec();
    let controllers = raw.ints("controller").to_vec();
    let slugs = raw.strs("slug").to_vec();
    let province_ids = raw.ints("province").to_vec();
    let mut country_tag = Vec::with_capacity(n);
    let mut owner_name = Vec::with_capacity(n);
    let mut controller_tag = Vec::with_capacity(n);
    let mut province_slug = Vec::with_capacity(n);
    let mut hierarchy_columns: [Vec<Option<String>>; 4] = Default::default();
    let empty = HierarchyRow::default();
    for i in 0..n {
        country_tag.push(label(owners[i], |c| &c.tag));
        owner_name.push(label(owners[i], |c| &c.name));
        controller_tag.push(label(controllers[i], |c| &c.tag));
        let h = hierarchy.get(slugs[i].as_deref().unwrap_or("")).unwrap_or(&empty);
        province_slug.push(if truthy(&h.province_slug) {
            h.province_slug.clone()
        } else {
            province_by_id.get(&minus_one(province_ids[i])).and_then(|d| (*d).clone())
        });
        hierarchy_columns[0].push(h.area.clone());
        hierarchy_columns[1].push(h.region.clone());
        hierarchy_columns[2].push(h.macro_region.clone());
        hierarchy_columns[3].push(h.super_region.clone());
    }
    let mut table = Table::new();
    for name in ["location_id", "slug", "owner", "controller"] {
        table.push(name, raw.remove(name).unwrap());
    }
    table.push("owner_country_id", Column::Int(owners));
    table.push("country_tag", Column::Str(country_tag));
    table.push("owner_name", Column::Str(owner_name));
    table.push("controller_country_id", Column::Int(controllers));
    table.push("controller_tag", Column::Str(controller_tag));
    for name in ["market_id", "second_best_market_id", "province"] {
        table.push(name, raw.remove(name).unwrap());
    }
    table.push("province_slug", Column::Str(province_slug));
    let [area, region, macro_region, super_region] = hierarchy_columns;
    table.push("area", Column::Str(area));
    table.push("region", Column::Str(region));
    table.push("macro_region", Column::Str(macro_region));
    table.push("super_region", Column::Str(super_region));
    for (name, column) in raw.columns.drain(..) {
        table.columns.push((name, column));
    }
    table
}

/// `_market_tables` goods columns: category/designation after good_id, default_price after price.
pub fn finish_market_goods(mut raw: Table, game: &GameData) -> Table {
    let goods = raw.strs("good_id").to_vec();
    let meta = |g: &Option<String>| g.as_deref().and_then(|g| game.goods_meta.get(g));
    let category = goods.iter().map(|g| meta(g).and_then(|m| m.0.clone())).collect();
    let designation = goods.iter().map(|g| meta(g).and_then(|m| m.1.clone())).collect();
    let default_price = goods
        .iter()
        .map(|g| g.as_deref().and_then(|g| game.default_prices.get(g).copied()))
        .collect();
    raw.insert_before("price", "goods_category", Column::Str(category));
    raw.insert_before("price", "goods_designation", Column::Str(designation));
    raw.insert_before("supply", "default_price", Column::Float(default_price));
    raw
}

/// `_building_tables`: active methods (known, sorted, unique) and the building_methods rows. Each row also
/// carries `saved_position`, the method's place among the building's active methods in the save (the order the
/// game keeps them in; `active_method_ids` is sorted by name).
pub fn finish_buildings(mut raw: Table, game: &GameData) -> (Table, Table) {
    let candidates = match raw.remove("method_candidates") {
        Some(Column::StrList(v)) => v,
        _ => Vec::new(),
    };
    let saved: Vec<Vec<String>> = candidates
        .into_iter()
        .map(|c| {
            let mut seen = BTreeSet::new();
            c.into_iter()
                .filter(|m| game.known_methods.contains(m) && seen.insert(m.clone()))
                .collect()
        })
        .collect();
    let active: Vec<Vec<String>> = saved
        .iter()
        .map(|c| c.iter().cloned().collect::<BTreeSet<String>>().into_iter().collect())
        .collect();
    let (ids, types, locations, location_slugs, markets) = (
        raw.ints("building_id"),
        raw.strs("building_type"),
        raw.ints("location_id"),
        raw.strs("location_slug"),
        raw.ints("market_id"),
    );
    let mut methods = MethodRows::default();
    for (i, list) in active.iter().enumerate() {
        for method in list {
            methods.building_id.push(ids[i]);
            methods.building_type.push(types[i].clone());
            methods.location_id.push(locations[i]);
            methods.location_slug.push(location_slugs[i].clone());
            methods.market_id.push(markets[i]);
            methods.production_method.push(Some(method.clone()));
            methods.saved_position.push(saved[i].iter().position(|m| m == method).map(|p| p as i64));
        }
    }
    raw.push("active_method_ids", Column::StrList(active));
    let mut table = Table::new();
    table.push("building_id", Column::Int(methods.building_id));
    table.push("building_type", Column::Str(methods.building_type));
    table.push("location_id", Column::Int(methods.location_id));
    table.push("location_slug", Column::Str(methods.location_slug));
    table.push("market_id", Column::Int(methods.market_id));
    table.push("production_method", Column::Str(methods.production_method));
    table.push("saved_position", Column::Int(methods.saved_position));
    (raw, table)
}

#[derive(Default)]
struct MethodRows {
    building_id: Vec<Option<i64>>,
    building_type: Vec<Option<String>>,
    location_id: Vec<Option<i64>>,
    location_slug: Vec<Option<String>>,
    market_id: Vec<Option<i64>>,
    production_method: Vec<Option<String>>,
    saved_position: Vec<Option<i64>>,
}

/// `_safe_ratio` (a NaN denominator is not "<= tolerance", so it divides).
fn safe_ratio(num: Option<f64>, den: Option<f64>) -> Option<f64> {
    match (num, den) {
        (Some(n), Some(d)) if !(d.abs() <= FLOAT_TOLERANCE) => Some(n / d),
        _ => None,
    }
}

/// `_market_food_table`.
pub fn market_food(markets: &Table) -> Table {
    let food = markets.floats("food");
    let food_max = markets.floats("food_max");
    let supply = markets.floats("food_supply");
    let consumption = markets.floats("food_consumption");
    let population = markets.floats("population");
    let mut fill = Vec::new();
    let mut food_supply = Vec::new();
    let mut food_consumption = Vec::new();
    let mut balance = Vec::new();
    let mut per_population = Vec::new();
    let mut months = Vec::new();
    for i in 0..markets.rows() {
        let s = supply[i].map(|raw| {
            let mut value = raw;
            if let Some(c) = consumption[i] {
                if c < 0.0 {
                    value -= c;
                }
            }
            py_max(value, 0.0)
        });
        let c = consumption[i].map(f64::abs);
        fill.push(safe_ratio(food[i], food_max[i]).map(|r| r * 100.0));
        food_supply.push(s);
        food_consumption.push(c);
        balance.push(match (s, c) {
            (Some(s), Some(c)) => Some(s - c),
            _ => None,
        });
        per_population.push(safe_ratio(food[i], population[i]));
        months.push(match (food[i], c) {
            (Some(f), Some(c)) if !(c <= 0.0) => Some(f / c),
            _ => None,
        });
    }
    let copy_float = |name: &str| Column::Float(markets.floats(name).to_vec());
    let mut table = Table::new();
    table.push("market_id", Column::Int(markets.ints("market_id").to_vec()));
    table.push("market_center_slug", Column::Str(markets.strs("market_center_slug").to_vec()));
    table.push("center_location_id", Column::Int(markets.ints("center_location_id").to_vec()));
    table.push("food", copy_float("food"));
    table.push("food_max", copy_float("food_max"));
    table.push("food_fill_percent", Column::Float(fill));
    table.push("food_price", copy_float("price"));
    table.push("food_supply", Column::Float(food_supply));
    table.push("food_consumption", Column::Float(food_consumption));
    table.push("food_balance", Column::Float(balance));
    table.push("food_not_traded", copy_float("food_not_traded"));
    table.push("missing", copy_float("missing"));
    table.push("population", copy_float("population"));
    table.push("capacity", copy_float("capacity"));
    table.push("food_per_population", Column::Float(per_population));
    table.push("months_of_food", Column::Float(months));
    table
}

/// One market-good bucket flow row.
pub struct BucketFlow {
    pub market_id: Option<i64>,
    pub slug: Option<String>,
    pub good: String,
    pub supply: bool,
    pub bucket: String,
    pub column: String,
    pub amount: f64,
}

/// `_market_good_bucket_flows`.
pub fn bucket_flows(goods: &Table) -> Vec<BucketFlow> {
    let columns: Vec<&str> = goods
        .names()
        .filter(|n| n.starts_with("supplied_") || n.starts_with("demanded_"))
        .collect();
    let values: Vec<&[Option<f64>]> = columns.iter().map(|c| goods.floats(c)).collect();
    let (markets, slugs, good_ids) = (goods.ints("market_id"), goods.strs("market_center_slug"), goods.strs("good_id"));
    let mut rows = Vec::new();
    for i in 0..goods.rows() {
        for (c, name) in columns.iter().enumerate() {
            let amount = or_zero(values[c][i]);
            if amount.abs() <= FLOAT_TOLERANCE {
                continue;
            }
            let (prefix, bucket) = name.split_once('_').expect("prefixed column");
            rows.push(BucketFlow {
                market_id: markets[i],
                slug: slugs[i].clone(),
                good: good_ids[i].clone().unwrap_or_default(),
                supply: prefix == "supplied",
                bucket: bucket.to_string(),
                column: name.to_string(),
                amount,
            });
        }
    }
    rows
}

pub fn bucket_flow_table(rows: &[BucketFlow]) -> Table {
    let mut table = Table::new();
    table.push("market_id", Column::Int(rows.iter().map(|r| r.market_id).collect()));
    table.push("market_center_slug", Column::Str(rows.iter().map(|r| r.slug.clone()).collect()));
    table.push("good_id", Column::Str(rows.iter().map(|r| Some(r.good.clone())).collect()));
    table.push(
        "direction",
        Column::Str(rows.iter().map(|r| Some(if r.supply { "supply" } else { "demand" }.to_string())).collect()),
    );
    table.push("bucket", Column::Str(rows.iter().map(|r| Some(r.bucket.clone())).collect()));
    table.push("save_column", Column::Str(rows.iter().map(|r| Some(r.column.clone())).collect()));
    table.push("amount", Column::Float(rows.iter().map(|r| Some(r.amount)).collect()));
    table
}

/// Buildings indexed like `building_by_id` (a later duplicate id wins).
struct BuildingIndex<'t> {
    by_id: HashMap<i64, usize>,
    types: &'t [Option<String>],
    markets: &'t [Option<i64>],
    level: &'t [Option<f64>],
    employed: &'t [Option<f64>],
    employment: &'t [Option<f64>],
}

impl<'t> BuildingIndex<'t> {
    fn new(buildings: &'t Table) -> BuildingIndex<'t> {
        let mut by_id = HashMap::new();
        for (i, id) in buildings.ints("building_id").iter().enumerate() {
            if let Some(id) = id {
                by_id.insert(*id, i);
            }
        }
        BuildingIndex {
            by_id,
            types: buildings.strs("building_type"),
            markets: buildings.ints("market_id"),
            level: buildings.floats("level"),
            employed: buildings.floats("employed"),
            employment: buildings.floats("employment"),
        }
    }

    fn get(&self, id: Option<i64>) -> Option<usize> {
        id.and_then(|id| self.by_id.get(&id).copied())
    }

    /// `_building_flow_basis`.
    fn flow_basis(&self, i: usize) -> f64 {
        match self.employed[i].or(self.employment[i]) {
            Some(value) => value,
            None => or_zero(self.level[i]),
        }
    }

    /// `_building_population_basis`.
    fn population_basis(&self, i: usize) -> f64 {
        self.employed[i].or(self.employment[i]).unwrap_or(0.0)
    }
}

/// `_method_population_weight`.
fn method_weight(
    method: &MethodRow,
    market_id: i64,
    market_price: &HashMap<(i64, &str), f64>,
    default_price: &HashMap<&str, f64>,
) -> f64 {
    let (Some(produced), Some(output)) = (method.produced.as_deref(), method.output) else {
        return 0.0;
    };
    let mut price = market_price
        .get(&(market_id, produced))
        .copied()
        .or_else(|| default_price.get(produced).copied());
    if price.is_none() {
        price = method.output_value;
        if output != 0.0 {
            price = Some(or_zero(price) / output);
        }
    }
    match price {
        None => 0.0,
        Some(price) => py_max(output * price, 0.0),
    }
}

/// `_population_flow_table`.
pub fn population_flows(
    game: &GameData,
    locations: &Table,
    buildings: &Table,
    methods: &Table,
    goods: &Table,
) -> Table {
    let mut out = PopulationRows::default();
    let index = BuildingIndex::new(buildings);
    // `_market_price_maps`
    let mut market_price: HashMap<(i64, &str), f64> = HashMap::new();
    let mut default_price: HashMap<&str, f64> = HashMap::new();
    {
        let (m, g, p, d) = (goods.ints("market_id"), goods.strs("good_id"), goods.floats("price"), goods.floats("default_price"));
        for i in 0..goods.rows() {
            let (Some(market), Some(good)) = (m[i], g[i].as_deref()) else { continue };
            if let Some(price) = p[i] {
                market_price.insert((market, good), price);
            }
            if let Some(price) = d[i] {
                default_price.insert(good, price);
            }
        }
    }
    // methods_by_building, insertion ordered
    let (method_building, method_names) = (methods.ints("building_id"), methods.strs("production_method"));
    let (method_types, method_locations, method_slugs) =
        (methods.strs("building_type"), methods.ints("location_id"), methods.strs("location_slug"));
    let mut order: Vec<i64> = Vec::new();
    let mut by_building: HashMap<i64, Vec<usize>> = HashMap::new();
    for (row, id) in method_building.iter().enumerate() {
        let Some(id) = id else { continue };
        by_building.entry(*id).or_insert_with(|| {
            order.push(*id);
            Vec::new()
        });
        by_building.get_mut(id).unwrap().push(row);
    }
    if buildings.rows() > 0 && methods.rows() > 0 {
        for id in order {
            let Some(b) = index.get(Some(id)) else { continue };
            let Some(market_id) = index.markets[b] else { continue };
            let active: Vec<(usize, &MethodRow)> = by_building[&id]
                .iter()
                .filter_map(|&row| {
                    method_names[row].as_deref().and_then(|n| game.methods.get(n)).map(|m| (row, m))
                })
                .collect();
            if active.is_empty() {
                continue;
            }
            let employed_total = index.population_basis(b);
            if employed_total.abs() <= FLOAT_TOLERANCE {
                continue;
            }
            let weights: Vec<f64> = active
                .iter()
                .map(|(_, m)| method_weight(m, market_id, &market_price, &default_price))
                .collect();
            let total_weight = py_sum(weights.iter().copied());
            let (shares, basis): (Vec<f64>, &str) = if total_weight > FLOAT_TOLERANCE {
                (weights.iter().map(|w| w / total_weight).collect(), "output_value")
            } else {
                (vec![1.0 / active.len() as f64; active.len()], "equal_fallback")
            };
            let pop_type = index.types[b].as_deref().and_then(|t| game.pop_types.get(t)).cloned().flatten();
            for (((row, method), share), weight) in active.iter().zip(&shares).zip(&weights) {
                let amount = employed_total * share;
                out.push_common(
                    Some(market_id),
                    method.produced.clone(),
                    method_names[*row].clone(),
                    method_building[*row],
                    method_types[*row].clone(),
                    method_locations[*row],
                    method_slugs[*row].clone(),
                    "building",
                    basis,
                    *weight,
                    *share,
                    amount,
                );
                let pop = pop_type.as_deref().and_then(|t| POP_TYPES.iter().position(|p| *p == t));
                for (k, column) in out.employed.iter_mut().enumerate() {
                    column.push(Some(if Some(k) == pop { amount } else { 0.0 }));
                }
            }
        }
    }
    // `_rgo_population_flow_rows`
    let (ids, slugs, markets, raw) =
        (locations.ints("location_id"), locations.strs("slug"), locations.ints("market_id"), locations.strs("raw_material"));
    let employed: Vec<&[Option<f64>]> = POP_TYPES.iter().map(|p| locations.floats(&format!("employed_{p}"))).collect();
    for i in 0..locations.rows() {
        let (Some(good), Some(market_id)) = (raw[i].as_deref().filter(|g| !g.is_empty()), markets[i]) else { continue };
        let amounts: Vec<f64> = employed.iter().map(|column| or_zero(column[i])).collect();
        let total = py_sum(amounts.iter().copied());
        if total.abs() <= FLOAT_TOLERANCE {
            continue;
        }
        out.push_common(
            Some(market_id),
            Some(good.to_string()),
            Some(format!("rgo_{good}")),
            None,
            None,
            ids[i],
            slugs[i].clone(),
            "rgo",
            "employed_in_rgo",
            total,
            1.0,
            total,
        );
        for (column, amount) in out.employed.iter_mut().zip(&amounts) {
            column.push(Some(*amount));
        }
    }
    out.into_table()
}

#[derive(Default)]
struct PopulationRows {
    market_id: Vec<Option<i64>>,
    good_id: Vec<Option<String>>,
    production_method: Vec<Option<String>>,
    building_id: Vec<Option<i64>>,
    building_type: Vec<Option<String>>,
    location_id: Vec<Option<i64>>,
    location_slug: Vec<Option<String>>,
    source_kind: Vec<Option<String>>,
    allocation_basis: Vec<Option<String>>,
    allocation_weight: Vec<Option<f64>>,
    employment_share: Vec<Option<f64>>,
    employed_total: Vec<Option<f64>>,
    employed: [Vec<Option<f64>>; 8],
}

impl PopulationRows {
    #[allow(clippy::too_many_arguments)]
    fn push_common(
        &mut self,
        market_id: Option<i64>,
        good_id: Option<String>,
        method: Option<String>,
        building_id: Option<i64>,
        building_type: Option<String>,
        location_id: Option<i64>,
        location_slug: Option<String>,
        source_kind: &str,
        basis: &str,
        weight: f64,
        share: f64,
        total: f64,
    ) {
        self.market_id.push(market_id);
        self.good_id.push(good_id);
        self.production_method.push(method);
        self.building_id.push(building_id);
        self.building_type.push(building_type);
        self.location_id.push(location_id);
        self.location_slug.push(location_slug);
        self.source_kind.push(Some(source_kind.to_string()));
        self.allocation_basis.push(Some(basis.to_string()));
        self.allocation_weight.push(Some(weight));
        self.employment_share.push(Some(share));
        self.employed_total.push(Some(total));
    }

    fn into_table(self) -> Table {
        let n = self.market_id.len();
        let mut table = Table::new();
        table.push("market_id", Column::Int(self.market_id));
        table.push("market_center_slug", Column::Str(vec![None; n]));
        table.push("good_id", Column::Str(self.good_id));
        table.push("production_method", Column::Str(self.production_method));
        table.push("building_id", Column::Int(self.building_id));
        table.push("building_type", Column::Str(self.building_type));
        table.push("location_id", Column::Int(self.location_id));
        table.push("location_slug", Column::Str(self.location_slug));
        table.push("source_kind", Column::Str(self.source_kind));
        table.push("allocation_basis", Column::Str(self.allocation_basis));
        table.push("allocation_weight", Column::Float(self.allocation_weight));
        table.push("employment_share", Column::Float(self.employment_share));
        table.push("employed_total", Column::Float(self.employed_total));
        for (pop_type, column) in POP_TYPES.iter().zip(self.employed) {
            table.push(&format!("employed_{pop_type}"), Column::Float(column));
        }
        table
    }
}

/// A nominal flow row (`_nominal_flow_rows` / `_rgo_nominal_flow_rows`).
#[derive(Clone)]
struct Nominal {
    market_id: i64,
    good: String,
    output: bool,
    method: Option<String>,
    building_id: Option<i64>,
    building_type: Option<String>,
    location_id: Option<i64>,
    location_slug: Option<String>,
    level_sum: f64,
    nominal: f64,
    // RGO rows
    max_workers: f64,
    rgo_employed: f64,
}

#[derive(Default)]
struct FlowRows {
    market_id: Vec<Option<i64>>,
    market_center_slug: Vec<Option<String>>,
    good_id: Vec<Option<String>>,
    production_method: Vec<Option<String>>,
    building_id: Vec<Option<i64>>,
    building_type: Vec<Option<String>>,
    location_id: Vec<Option<i64>>,
    location_slug: Vec<Option<String>>,
    direction: Vec<Option<String>>,
    save_side: Vec<Option<String>>,
    nominal_amount: Vec<Option<f64>>,
    allocated_amount: Vec<Option<f64>>,
    allocation_factor: Vec<Option<f64>>,
    building_count: Vec<Option<i64>>,
    level_sum: Vec<Option<f64>>,
}

#[derive(Default)]
struct RgoRows {
    market_id: Vec<Option<i64>>,
    market_center_slug: Vec<Option<String>>,
    good_id: Vec<Option<String>>,
    location_id: Vec<Option<i64>>,
    location_slug: Vec<Option<String>>,
    max_workers: Vec<Option<f64>>,
    rgo_employed: Vec<Option<f64>>,
    nominal: Vec<Option<f64>>,
    allocated: Vec<Option<f64>>,
    factor: Vec<Option<f64>>,
}

fn side(output: bool) -> (&'static str, &'static str) {
    if output {
        ("output", "supplied_Production")
    } else {
        ("input", "demanded_Building")
    }
}

impl FlowRows {
    fn push_detail(&mut self, row: &Nominal, factor: f64, allocated: f64) {
        let (direction, save_side) = side(row.output);
        self.market_id.push(Some(row.market_id));
        self.market_center_slug.push(None);
        self.good_id.push(Some(row.good.clone()));
        self.production_method.push(row.method.clone());
        self.building_id.push(row.building_id);
        self.building_type.push(row.building_type.clone());
        self.location_id.push(row.location_id);
        self.location_slug.push(row.location_slug.clone());
        self.direction.push(Some(direction.into()));
        self.save_side.push(Some(save_side.into()));
        self.nominal_amount.push(Some(row.nominal));
        self.allocated_amount.push(Some(allocated));
        self.allocation_factor.push(Some(factor));
        self.building_count.push(Some(1));
        self.level_sum.push(Some(row.level_sum));
    }

    fn push_unattributed(&mut self, market_id: i64, slug: &Option<String>, good: &str, output: bool, amount: f64) {
        let (direction, save_side) = side(output);
        self.market_id.push(Some(market_id));
        self.market_center_slug.push(slug.clone());
        self.good_id.push(Some(good.to_string()));
        self.production_method.push(Some(
            if output { "unattributed production" } else { "unattributed building demand" }.into(),
        ));
        self.building_id.push(None);
        self.building_type.push(None);
        self.location_id.push(None);
        self.location_slug.push(None);
        self.direction.push(Some(direction.into()));
        self.save_side.push(Some(save_side.into()));
        self.nominal_amount.push(Some(0.0));
        self.allocated_amount.push(Some(amount));
        self.allocation_factor.push(None);
        self.building_count.push(Some(0));
        self.level_sum.push(Some(0.0));
    }

    fn into_table(self) -> Table {
        let mut t = Table::new();
        t.push("market_id", Column::Int(self.market_id));
        t.push("market_center_slug", Column::Str(self.market_center_slug));
        t.push("good_id", Column::Str(self.good_id));
        t.push("production_method", Column::Str(self.production_method));
        t.push("building_id", Column::Int(self.building_id));
        t.push("building_type", Column::Str(self.building_type));
        t.push("location_id", Column::Int(self.location_id));
        t.push("location_slug", Column::Str(self.location_slug));
        t.push("direction", Column::Str(self.direction));
        t.push("save_side", Column::Str(self.save_side));
        t.push("nominal_amount", Column::Float(self.nominal_amount));
        t.push("allocated_amount", Column::Float(self.allocated_amount));
        t.push("allocation_factor", Column::Float(self.allocation_factor));
        t.push("building_count", Column::Int(self.building_count));
        t.push("level_sum", Column::Float(self.level_sum));
        t
    }
}

impl RgoRows {
    fn into_table(self) -> Table {
        let n = self.market_id.len();
        let mut t = Table::new();
        t.push("market_id", Column::Int(self.market_id));
        t.push("market_center_slug", Column::Str(self.market_center_slug));
        t.push("good_id", Column::Str(self.good_id.clone()));
        t.push("location_id", Column::Int(self.location_id));
        t.push("location_slug", Column::Str(self.location_slug));
        t.push("raw_material", Column::Str(self.good_id));
        t.push("max_raw_material_workers", Column::Float(self.max_workers));
        t.push("rgo_employed", Column::Float(self.rgo_employed));
        t.push("direction", Column::Str(vec![Some("output".into()); n]));
        t.push("save_side", Column::Str(vec![Some("supplied_Production".into()); n]));
        t.push("nominal_amount", Column::Float(self.nominal));
        t.push("allocated_amount", Column::Float(self.allocated));
        t.push("allocation_factor", Column::Float(self.factor));
        t
    }
}

/// `_flow_tables` + `_accounting_check_rows`: (flows, rgo_flows, accounting_checks).
pub fn flow_tables(
    game: &GameData,
    locations: &Table,
    buildings: &Table,
    methods: &Table,
    goods: &Table,
    buckets: &[BucketFlow],
) -> (Table, Table, Table) {
    // `_nominal_flow_rows`
    let index = BuildingIndex::new(buildings);
    let mut nominal: Vec<Nominal> = Vec::new();
    if buildings.rows() > 0 && methods.rows() > 0 {
        let (ids, names, types, locs, slugs) = (
            methods.ints("building_id"),
            methods.strs("production_method"),
            methods.strs("building_type"),
            methods.ints("location_id"),
            methods.strs("location_slug"),
        );
        for row in 0..methods.rows() {
            let Some(b) = index.get(ids[row]) else { continue };
            let Some(method) = names[row].as_deref().and_then(|n| game.methods.get(n)) else { continue };
            let Some(market_id) = index.markets[b] else { continue };
            let basis = index.flow_basis(b);
            let level_sum = or_zero(index.level[b]);
            let base = Nominal {
                market_id,
                good: String::new(),
                output: true,
                method: names[row].clone(),
                building_id: ids[row],
                building_type: types[row].clone(),
                location_id: locs[row],
                location_slug: slugs[row].clone(),
                level_sum,
                nominal: 0.0,
                max_workers: 0.0,
                rgo_employed: 0.0,
            };
            if truthy(&method.produced) {
                if let Some(output) = method.output {
                    nominal.push(Nominal { good: method.produced.clone().unwrap(), nominal: output * basis, ..base.clone() });
                }
            }
            let goods_in = method.input_goods.as_deref().unwrap_or(&[]);
            let amounts = method.input_amounts.as_deref().unwrap_or(&[]);
            for (good, amount) in goods_in.iter().zip(amounts) {
                nominal.push(Nominal {
                    good: good.clone().unwrap_or_default(),
                    output: false,
                    nominal: amount.unwrap_or(f64::NAN) * basis,
                    ..base.clone()
                });
            }
        }
    }
    // `_rgo_nominal_flow_rows`
    let mut rgo: Vec<Nominal> = Vec::new();
    {
        let (ids, slugs, markets, raw, employed, max_workers) = (
            locations.ints("location_id"),
            locations.strs("slug"),
            locations.ints("market_id"),
            locations.strs("raw_material"),
            locations.floats("rgo_employed"),
            locations.floats("max_raw_material_workers"),
        );
        for i in 0..locations.rows() {
            let (Some(good), Some(market_id)) = (raw[i].as_deref().filter(|g| !g.is_empty()), markets[i]) else { continue };
            let employed = or_zero(employed[i]);
            let workers = or_zero(max_workers[i]);
            let mut value = if employed > 0.0 { employed } else { workers };
            if value <= 0.0 {
                value = 1.0;
            }
            rgo.push(Nominal {
                market_id,
                good: good.to_string(),
                output: true,
                method: None,
                building_id: None,
                building_type: None,
                location_id: ids[i],
                location_slug: slugs[i].clone(),
                level_sum: 0.0,
                nominal: value,
                max_workers: workers,
                rgo_employed: employed,
            });
        }
    }
    let key = |r: &Nominal| (r.market_id, r.good.clone(), r.output);
    let mut detail: HashMap<(i64, String, bool), Vec<usize>> = HashMap::new();
    for (i, r) in nominal.iter().enumerate() {
        detail.entry(key(r)).or_default().push(i);
    }
    let mut rgo_detail: HashMap<(i64, String, bool), Vec<usize>> = HashMap::new();
    for (i, r) in rgo.iter().enumerate() {
        rgo_detail.entry(key(r)).or_default().push(i);
    }

    let mut flows = FlowRows::default();
    let mut rgo_rows = RgoRows::default();
    let mut allocated_totals: HashMap<(i64, String, bool), f64> = HashMap::new();
    let (markets, slugs, good_ids) = (goods.ints("market_id"), goods.strs("market_center_slug"), goods.strs("good_id"));
    let production = goods.floats_opt("supplied_Production");
    let building = goods.floats_opt("demanded_Building");
    let empty: Vec<usize> = Vec::new();
    for i in 0..goods.rows() {
        let market_id = markets[i].expect("market goods rows have a market");
        let good = good_ids[i].clone().unwrap_or_default();
        for output in [true, false] {
            let column = if output { production } else { building };
            let expected = or_zero(column.and_then(|c| c[i]));
            let k = (market_id, good.clone(), output);
            let rows = detail.get(&k).unwrap_or(&empty);
            let append = |flows: &mut FlowRows, factor: f64| -> f64 {
                let mut total = 0.0f64;
                for &r in rows {
                    let allocated = or_zero(Some(nominal[r].nominal)) * factor;
                    flows.push_detail(&nominal[r], factor, allocated);
                    total += allocated;
                }
                total
            };
            let allocated = if output {
                let rgo_list = rgo_detail.get(&k).unwrap_or(&empty);
                let method_nominal = py_sum(rows.iter().map(|&r| or_zero(Some(nominal[r].nominal))));
                let method_factor = if !rgo_list.is_empty() {
                    if method_nominal > 0.0 {
                        py_min(1.0, expected / method_nominal)
                    } else {
                        0.0
                    }
                } else if method_nominal == 0.0 {
                    0.0
                } else {
                    expected / method_nominal
                };
                let method_allocated = append(&mut flows, method_factor);
                let remainder = py_max(expected - method_allocated, 0.0);
                let rgo_nominal = py_sum(rgo_list.iter().map(|&r| or_zero(Some(rgo[r].nominal))));
                let rgo_factor = if rgo_nominal == 0.0 { 0.0 } else { remainder / rgo_nominal };
                let mut rgo_allocated = 0.0f64;
                for &r in rgo_list {
                    let row = &rgo[r];
                    let allocated = or_zero(Some(row.nominal)) * rgo_factor;
                    rgo_rows.market_id.push(Some(row.market_id));
                    rgo_rows.market_center_slug.push(slugs[i].clone());
                    rgo_rows.good_id.push(Some(row.good.clone()));
                    rgo_rows.location_id.push(row.location_id);
                    rgo_rows.location_slug.push(row.location_slug.clone());
                    rgo_rows.max_workers.push(Some(row.max_workers));
                    rgo_rows.rgo_employed.push(Some(row.rgo_employed));
                    rgo_rows.nominal.push(Some(row.nominal));
                    rgo_rows.allocated.push(Some(allocated));
                    rgo_rows.factor.push(Some(rgo_factor));
                    rgo_allocated += allocated;
                }
                method_allocated + rgo_allocated
            } else {
                let total_nominal = py_sum(rows.iter().map(|&r| or_zero(Some(nominal[r].nominal))));
                let factor = if total_nominal == 0.0 { 0.0 } else { expected / total_nominal };
                append(&mut flows, factor)
            };
            let mut total = allocated;
            let delta = expected - allocated;
            if delta.abs() > FLOAT_TOLERANCE {
                flows.push_unattributed(market_id, &slugs[i], &good, output, delta);
                total = allocated + delta;
            }
            allocated_totals.insert(k, total);
        }
    }

    // `_accounting_check_rows`
    let mut bucket_totals: HashMap<(i64, &str, bool), f64> = HashMap::new();
    for b in buckets {
        let Some(market_id) = b.market_id else { continue };
        let entry = bucket_totals.entry((market_id, b.good.as_str(), b.supply)).or_insert(0.0);
        *entry += b.amount;
    }
    let (supply, demand) = (goods.floats("supply"), goods.floats("demand"));
    let mut acc = AccountingRows::default();
    for i in 0..goods.rows() {
        let market_id = markets[i].expect("market goods rows have a market");
        let good = good_ids[i].clone().unwrap_or_default();
        let s = or_zero(supply[i]);
        let d = or_zero(demand[i]);
        let supply_bucket = bucket_totals.get(&(market_id, good.as_str(), true)).copied().unwrap_or(0.0);
        let demand_bucket = bucket_totals.get(&(market_id, good.as_str(), false)).copied().unwrap_or(0.0);
        let supply_delta = supply_bucket - s;
        let demand_delta = demand_bucket - d;
        let production_delta = allocated_totals.get(&(market_id, good.clone(), true)).copied().unwrap_or(0.0)
            - or_zero(production.and_then(|c| c[i]));
        let building_delta = allocated_totals.get(&(market_id, good.clone(), false)).copied().unwrap_or(0.0)
            - or_zero(building.and_then(|c| c[i]));
        let max_delta = py_max(
            py_max(py_max(supply_delta.abs(), demand_delta.abs()), production_delta.abs()),
            building_delta.abs(),
        );
        acc.market_id.push(Some(market_id));
        acc.slug.push(slugs[i].clone());
        acc.good.push(Some(good));
        acc.delta.push(Some(max_delta));
        acc.supply.push(Some(s));
        acc.supply_bucket.push(Some(supply_bucket));
        acc.supply_delta.push(Some(supply_delta));
        acc.demand.push(Some(d));
        acc.demand_bucket.push(Some(demand_bucket));
        acc.demand_delta.push(Some(demand_delta));
        acc.production_delta.push(Some(production_delta));
        acc.building_delta.push(Some(building_delta));
        acc.status.push(Some(if max_delta <= FLOAT_TOLERANCE { "ok" } else { "mismatch" }.into()));
    }
    (flows.into_table(), rgo_rows.into_table(), acc.into_table())
}

#[derive(Default)]
struct AccountingRows {
    market_id: Vec<Option<i64>>,
    slug: Vec<Option<String>>,
    good: Vec<Option<String>>,
    delta: Vec<Option<f64>>,
    supply: Vec<Option<f64>>,
    supply_bucket: Vec<Option<f64>>,
    supply_delta: Vec<Option<f64>>,
    demand: Vec<Option<f64>>,
    demand_bucket: Vec<Option<f64>>,
    demand_delta: Vec<Option<f64>>,
    production_delta: Vec<Option<f64>>,
    building_delta: Vec<Option<f64>>,
    status: Vec<Option<String>>,
}

impl AccountingRows {
    fn into_table(self) -> Table {
        let n = self.market_id.len();
        let mut t = Table::new();
        t.push("market_id", Column::Int(self.market_id));
        t.push("market_center_slug", Column::Str(self.slug));
        t.push("good_id", Column::Str(self.good));
        t.push("side", Column::Str(vec![Some("market_good".into()); n]));
        t.push("expected_total", Column::Float(vec![None; n]));
        t.push("exported_total", Column::Float(vec![None; n]));
        t.push("delta", Column::Float(self.delta));
        t.push("supply", Column::Float(self.supply));
        t.push("supply_bucket_sum", Column::Float(self.supply_bucket.clone()));
        t.push("supply_graph_total", Column::Float(self.supply_bucket));
        t.push("supply_delta", Column::Float(self.supply_delta));
        t.push("demand", Column::Float(self.demand));
        t.push("demand_bucket_sum", Column::Float(self.demand_bucket.clone()));
        t.push("demand_graph_total", Column::Float(self.demand_bucket));
        t.push("demand_delta", Column::Float(self.demand_delta));
        t.push("production_detail_delta", Column::Float(self.production_delta));
        t.push("building_detail_delta", Column::Float(self.building_delta));
        t.push("status", Column::Str(self.status));
        t
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    fn method(name: &str, output: f64) -> MethodRow {
        MethodRow {
            name: name.into(),
            produced: Some("widgets".into()),
            output: Some(output),
            output_value: None,
            input_goods: None,
            input_amounts: None,
        }
    }

    fn game(methods: Vec<MethodRow>) -> GameData {
        GameData {
            goods_meta: HashMap::new(),
            default_prices: HashMap::new(),
            known_methods: methods.iter().map(|m| m.name.clone()).collect::<HashSet<_>>(),
            methods: methods.into_iter().map(|m| (m.name.clone(), m)).collect(),
            pop_types: HashMap::from([("test_workshop".to_string(), Some("laborers".to_string()))]),
            hierarchy: HashMap::new(),
        }
    }

    fn population_for(methods: &[&str], outputs: &[f64], level: f64, employed: Option<f64>, price: f64) -> Table {
        let game = game(methods.iter().zip(outputs).map(|(m, o)| method(m, *o)).collect());
        let mut buildings = Table::new();
        buildings.push("building_id", Column::Int(vec![Some(1)]));
        buildings.push("building_type", Column::Str(vec![Some("test_workshop".into())]));
        buildings.push("market_id", Column::Int(vec![Some(7)]));
        buildings.push("level", Column::Float(vec![Some(level)]));
        buildings.push("employed", Column::Float(vec![employed]));
        buildings.push("employment", Column::Float(vec![None]));
        let n = methods.len();
        let mut active = Table::new();
        active.push("building_id", Column::Int(vec![Some(1); n]));
        active.push("building_type", Column::Str(vec![Some("test_workshop".into()); n]));
        active.push("location_id", Column::Int(vec![Some(10); n]));
        active.push("location_slug", Column::Str(vec![Some("test_location".into()); n]));
        active.push("production_method", Column::Str(methods.iter().map(|m| Some(m.to_string())).collect()));
        let mut goods = Table::new();
        goods.push("market_id", Column::Int(vec![Some(7)]));
        goods.push("good_id", Column::Str(vec![Some("widgets".into())]));
        goods.push("price", Column::Float(vec![Some(price)]));
        goods.push("default_price", Column::Float(vec![Some(1.0)]));
        let mut locations = Table::new();
        locations.push("location_id", Column::Int(vec![]));
        locations.push("slug", Column::Str(vec![]));
        locations.push("market_id", Column::Int(vec![]));
        locations.push("raw_material", Column::Str(vec![]));
        for pop_type in POP_TYPES {
            locations.push(&format!("employed_{pop_type}"), Column::Float(vec![]));
        }
        population_flows(&game, &locations, &buildings, &active, &goods)
    }

    #[test]
    fn population_flow_value_split_uses_one_third_two_thirds() {
        let population = population_for(&["low_value", "high_value"], &[1.0, 2.0], 1.0, Some(1.0), 3.0);
        let shares = population.floats("employment_share");
        let laborers = population.floats("employed_laborers");
        assert!((shares[0].unwrap() - 1.0 / 3.0).abs() < 1e-12);
        assert!((shares[1].unwrap() - 2.0 / 3.0).abs() < 1e-12);
        assert!((laborers[0].unwrap() - 1.0 / 3.0).abs() < 1e-12);
        assert!((laborers[1].unwrap() - 2.0 / 3.0).abs() < 1e-12);
    }

    #[test]
    fn building_employed_value_is_not_multiplied_by_level() {
        let population = population_for(&["test_method"], &[1.0], 3.0, Some(2.0), 1.0);
        assert_eq!(population.floats("employed_total")[0], Some(2.0));
        assert_eq!(population.floats("employed_laborers")[0], Some(2.0));
    }

    #[test]
    fn building_without_saved_employment_creates_no_population_flow() {
        let population = population_for(&["test_method"], &[1.0], 3.0, None, 1.0);
        assert_eq!(population.rows(), 0);
    }

    #[test]
    fn market_food_normalizes_signed_save_food_flows() {
        let mut markets = Table::new();
        markets.push("market_id", Column::Int(vec![Some(1)]));
        markets.push("center_location_id", Column::Int(vec![Some(1)]));
        markets.push("market_center_slug", Column::Str(vec![Some("stockholm".into())]));
        for (name, value) in [
            ("food", 100.0), ("food_max", 120.0), ("price", 0.5), ("food_consumption", -10.0),
            ("food_supply", -2.0), ("food_not_traded", -2.0), ("missing", 2.0), ("population", 42.0),
            ("capacity", 5.0),
        ] {
            markets.push(name, Column::Float(vec![Some(value)]));
        }
        let food = market_food(&markets);
        assert_eq!(food.floats("food_supply")[0], Some(8.0));
        assert_eq!(food.floats("food_consumption")[0], Some(10.0));
        assert_eq!(food.floats("food_balance")[0], Some(-2.0));
        assert_eq!(food.floats("food_not_traded")[0], Some(-2.0));
        assert!((food.floats("months_of_food")[0].unwrap() - 10.0).abs() < 1e-12);
    }
}
