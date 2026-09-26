//! Game data the derived tables need, exported by Python (`eu5gameparser.savegame.engine`) as JSON.
//! Maps follow the Python dict-comprehension semantics (a later duplicate replaces the earlier one).

use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct GoodRow {
    pub name: String,
    pub category: Option<String>,
    pub method: Option<String>,
    pub default_market_price: Option<f64>,
}

#[derive(Deserialize, Clone)]
pub struct MethodRow {
    pub name: String,
    pub produced: Option<String>,
    pub output: Option<f64>,
    pub output_value: Option<f64>,
    #[serde(default)]
    pub input_goods: Option<Vec<Option<String>>>,
    #[serde(default)]
    pub input_amounts: Option<Vec<Option<f64>>>,
}

#[derive(Deserialize)]
pub struct BuildingTypeRow {
    pub name: String,
    pub pop_type: Option<String>,
}

#[derive(Deserialize, Clone, Default)]
pub struct HierarchyRow {
    pub province_slug: Option<String>,
    pub area: Option<String>,
    pub region: Option<String>,
    pub macro_region: Option<String>,
    pub super_region: Option<String>,
}

#[derive(Deserialize)]
struct GameDataFile {
    goods: Vec<GoodRow>,
    production_methods: Vec<MethodRow>,
    buildings: Vec<BuildingTypeRow>,
    hierarchy: HashMap<String, HierarchyRow>,
}

pub struct GameData {
    /// `_goods_metadata`: good -> (category, designation)
    pub goods_meta: HashMap<String, (Option<String>, Option<String>)>,
    /// `_default_prices`: good -> default price (only goods that have one)
    pub default_prices: HashMap<String, f64>,
    /// `method_by_name`
    pub methods: HashMap<String, MethodRow>,
    /// names of all production methods (`known_methods`)
    pub known_methods: HashSet<String>,
    /// `pop_type_by_building`
    pub pop_types: HashMap<String, Option<String>>,
    pub hierarchy: HashMap<String, HierarchyRow>,
}

impl GameData {
    pub fn load(path: &Path) -> Result<GameData> {
        let text = std::fs::read(path).with_context(|| format!("reading game data {}", path.display()))?;
        let file: GameDataFile = serde_json::from_slice(&text).context("parsing game data JSON")?;
        let mut goods_meta = HashMap::new();
        let mut default_prices = HashMap::new();
        for good in file.goods {
            if let Some(price) = good.default_market_price {
                default_prices.insert(good.name.clone(), price);
            }
            goods_meta.insert(good.name, (good.category, good.method));
        }
        let known_methods = file.production_methods.iter().map(|m| m.name.clone()).collect();
        let methods = file.production_methods.into_iter().map(|m| (m.name.clone(), m)).collect();
        let pop_types = file.buildings.into_iter().map(|b| (b.name, b.pop_type)).collect();
        Ok(GameData { goods_meta, default_prices, methods, known_methods, pop_types, hierarchy: file.hierarchy })
    }
}
