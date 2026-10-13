//! Text-save reference maps, mirroring `savegame.references` (regex scans over the raw section text):
//! population (pop id -> type, size), countries, provinces and subject relationships.

use std::collections::HashMap;

use rayon::prelude::*;
use regex::bytes::Regex;

use crate::pyscalar::{py_float, py_int};
use crate::sections::matching_brace;

/// Python's `\s` (str.isspace) as a regex class body.
const PYS: &str = r"\t\n\x0B\x0C\r\x1C-\x1F \x{85}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}";

fn re(pattern: &str) -> Regex {
    Regex::new(&pattern.replace(r"\s", &format!("[{PYS}]")).replace("[^[", "[^")).expect("valid pattern")
}

pub struct Patterns {
    database: Regex,
    id_block: Regex,
    dependency: Regex,
    subject_type: Regex,
    scalars: HashMap<&'static str, Regex>,
    blocks: HashMap<&'static str, Regex>,
    item_split: Regex,
    /// The country's map color, a top-level `color=rgb { r g b }` line of its block.
    map_color: Regex,
}

const SCALAR_KEYS: &[&str] = &[
    "size", "type", "definition", "tag", "country_name", "name", "country_type", "level", "capital",
    "primary_culture", "primary_religion", "religion", "population", "gold", "stability", "prestige",
    "government_power", "purity", "righteousness", "expense", "loan_capacity", "coin_minting", "ADM", "MIL",
    "first", "second", "province_definition", "max_food_value", "current", "cached_food_change",
    "cached_structural_food_change", "base_food_consumption", "food_growth_modifier", "food_storage_growth_term", "food_surplus_growth_term", "owner", "culture", "estate", "status", "satisfaction", "literacy",
];
const BLOCK_KEYS: &[&str] = &[
    "currency_data", "economy", "score", "score_rating", "food", "owned_locations", "controlled_locations", "core_locations",
];

impl Patterns {
    pub fn new() -> Patterns {
        // `[^\s{}#=]` has to become `[^<python space>{}#=]`, so build that class by hand.
        let scalar_value = format!(r#"("[^"]*"|[^{PYS}{{}}#=]+)"#);
        let scalars = SCALAR_KEYS
            .iter()
            .map(|key| {
                let pattern = format!(r"(?m)(?:^|[{PYS}]){}[{PYS}]*=[{PYS}]*{scalar_value}", regex::escape(key));
                (*key, Regex::new(&pattern).expect("valid scalar pattern"))
            })
            .collect();
        let blocks = BLOCK_KEYS
            .iter()
            .map(|key| {
                let pattern = format!(r"(?m)(?:^|[{PYS}]){}[{PYS}]*=[{PYS}]*\{{", regex::escape(key));
                (*key, Regex::new(&pattern).expect("valid block pattern"))
            })
            .collect();
        Patterns {
            database: re(r"\bdatabase\s*=\s*\{"),
            id_block: re(r"(?m)(?:^|\s)(\d+)\s*=\s*\{"),
            dependency: re(r"(?m)(?:^|\s)dependency\s*=\s*\{"),
            subject_type: Regex::new(&format!(
                r#"(?s)flag[{PYS}]*=[{PYS}]*"subject_type".*?\bobject[{PYS}]*=[{PYS}]*{scalar_value}"#
            ))
            .expect("valid subject pattern"),
            scalars,
            blocks,
            item_split: re(r"\s+"),
            map_color: Regex::new(r"(?m)^\tcolor[ \t]*=[ \t]*rgb[ \t]*\{[ \t]*(\d+)[ \t]+(\d+)[ \t]+(\d+)[ \t]*\}")
                .expect("valid map color pattern"),
        }
    }

    /// `_first_scalar(text, key)`.
    pub fn first_scalar<'t>(&self, text: &'t [u8], key: &str) -> Option<&'t [u8]> {
        let caps = self.scalars[key].captures(text)?;
        unquote(strip(caps.get(1)?.as_bytes()))
            .into()
    }

    /// `_first_block(text, key)` - the text between the braces.
    pub fn first_block<'t>(&self, text: &'t [u8], key: &str) -> Option<&'t [u8]> {
        let m = self.blocks[key].find(text)?;
        let open = m.start() + memchr::memchr(b'{', &text[m.start()..])?;
        let close = matching_brace(text, open)?;
        Some(&text[open + 1..close])
    }

    /// `_database_body(section)`.
    pub fn database_body<'t>(&self, section: &'t [u8]) -> Option<&'t [u8]> {
        let m = self.database.find(section)?;
        let open = m.start() + memchr::memchr(b'{', &section[m.start()..])?;
        let close = matching_brace(section, open)?;
        Some(&section[open + 1..close])
    }

    /// `_iter_id_blocks(text)`.
    pub fn id_blocks<'t>(&self, text: &'t [u8]) -> Vec<(i64, &'t [u8])> {
        let mut out = Vec::new();
        let mut index = 0;
        while let Some(caps) = self.id_block.captures_at(text, index) {
            let whole = caps.get(0).expect("match");
            let open = match memchr::memchr(b'{', &text[whole.start()..]) {
                Some(rel) => whole.start() + rel,
                None => break,
            };
            match matching_brace(text, open) {
                Some(close) => {
                    let id = std::str::from_utf8(caps.get(1).expect("group").as_bytes())
                        .ok()
                        .and_then(py_int);
                    if let Some(id) = id {
                        out.push((id, &text[open + 1..close]));
                    }
                    index = close + 1;
                }
                None => index = whole.end(),
            }
        }
        out
    }

    /// `_block_item_count(text)`.
    pub fn item_count(&self, text: Option<&[u8]>) -> i64 {
        match text {
            None => 0,
            Some(t) => {
                let t = strip(t);
                if t.is_empty() {
                    return 0;
                }
                self.item_split.split(t).filter(|s| !s.is_empty()).count() as i64
            }
        }
    }
}

impl Default for Patterns {
    fn default() -> Self {
        Self::new()
    }
}

fn is_space_at(b: &[u8], i: usize) -> usize {
    crate::pyscalar::py_space_len(b, i)
}

/// Python `str.strip()`.
fn strip(mut b: &[u8]) -> &[u8] {
    while !b.is_empty() {
        let n = is_space_at(b, 0);
        if n == 0 {
            break;
        }
        b = &b[n..];
    }
    loop {
        // trailing whitespace: check the last 1..3 bytes as a UTF-8 sequence
        let mut stripped = false;
        for len in 1..=3usize.min(b.len()) {
            let start = b.len() - len;
            if is_space_at(b, start) == len {
                b = &b[..start];
                stripped = true;
                break;
            }
        }
        if !stripped {
            return b;
        }
    }
}

fn unquote(v: &[u8]) -> &[u8] {
    if v.len() >= 2 && v[0] == b'"' && v[v.len() - 1] == b'"' {
        &v[1..v.len() - 1]
    } else {
        v
    }
}

fn text(v: &[u8]) -> String {
    String::from_utf8_lossy(v).into_owned()
}

fn scalar_int(v: Option<&[u8]>) -> Option<i64> {
    py_int(&String::from_utf8_lossy(v?))
}

fn scalar_float(v: Option<&[u8]>) -> Option<f64> {
    py_float(&String::from_utf8_lossy(v?))
}

/// `value or other` for optional strings (empty strings are falsy).
fn or_text(a: Option<&[u8]>, b: impl FnOnce() -> Option<Vec<u8>>) -> Option<Vec<u8>> {
    match a {
        Some(v) if !v.is_empty() => Some(v.to_vec()),
        _ => b(),
    }
}

#[derive(Clone, Debug, Default)]
pub struct Pop {
    pub pop_type: Option<String>,
    pub size: Option<f64>,
    pub culture: Option<i64>,
    pub religion: Option<i64>,
    pub estate: Option<String>,
    pub status: Option<String>,
    pub satisfaction: Option<f64>,
    pub literacy: Option<f64>,
}

/// `_population_from_raw`: pop id -> (type, size), in database order (later duplicates overwrite).
pub fn population(p: &Patterns, section: Option<&[u8]>) -> HashMap<i64, Pop> {
    let Some(database) = section.and_then(|s| p.database_body(s)) else {
        return HashMap::new();
    };
    let blocks = p.id_blocks(database);
    let parsed: Vec<(i64, Pop)> = blocks
        .par_iter()
        .map(|(id, block)| {
            let size = scalar_float(p.first_scalar(block, "size"));
            let pop_type = p.first_scalar(block, "type").map(text);
            let int = |key: &str| p.first_scalar(block, key).and_then(|v| std::str::from_utf8(v).ok()?.parse::<i64>().ok());
            (*id, Pop {
                pop_type,
                size,
                culture: int("culture"),
                religion: int("religion"),
                estate: p.first_scalar(block, "estate").map(text),
                status: p.first_scalar(block, "status").map(text),
                satisfaction: scalar_float(p.first_scalar(block, "satisfaction")),
                literacy: scalar_float(p.first_scalar(block, "literacy")),
            })
        })
        .collect();
    parsed.into_iter().collect()
}

#[derive(Clone, Debug, Default)]
pub struct Country {
    pub id: i64,
    pub tag: Option<String>,
    pub name: Option<String>,
    pub country_type: Option<String>,
    pub rank: Option<String>,
    pub capital: Option<i64>,
    pub primary_culture: Option<i64>,
    pub primary_religion: Option<i64>,
    pub population: Option<f64>,
    pub gold: Option<f64>,
    pub stability: Option<f64>,
    pub prestige: Option<f64>,
    pub government_power: Option<f64>,
    pub purity: Option<f64>,
    pub righteousness: Option<f64>,
    pub expense: Option<f64>,
    pub loan_capacity: Option<f64>,
    pub coin_minting: Option<f64>,
    pub score_adm: Option<f64>,
    pub score_mil: Option<f64>,
    pub owned_locations_count: i64,
    pub controlled_locations_count: i64,
    pub core_locations_count: i64,
    /// Map color as `#rrggbb` (the color the game draws the country in, formables and renames included).
    pub map_color: Option<String>,
}

/// `_countries_from_raw`, rows in database order with the dict's "last duplicate wins" semantics.
pub fn countries(p: &Patterns, section: Option<&[u8]>) -> Vec<Country> {
    let Some(database) = section.and_then(|s| p.database_body(s)) else {
        return Vec::new();
    };
    let blocks = p.id_blocks(database);
    let rows: Vec<Country> = blocks
        .par_iter()
        .map(|(id, block)| {
            let s = |key: &str| p.first_scalar(block, key);
            let tag = or_text(s("definition"), || {
                or_text(s("tag"), || or_text(s("country_name"), || s("name").map(<[u8]>::to_vec)))
            });
            let name = or_text(s("country_name"), || or_text(s("name"), || tag.clone()));
            let currency = p.first_block(block, "currency_data").unwrap_or(b"");
            let economy = p.first_block(block, "economy").unwrap_or(b"");
            let score = p.first_block(block, "score");
            let rating = score.and_then(|sc| p.first_block(sc, "score_rating")).unwrap_or(b"");
            let religion = or_text(s("primary_religion"), || s("religion").map(<[u8]>::to_vec));
            Country {
                id: *id,
                tag: tag.map(|v| text(&v)),
                name: name.map(|v| text(&v)),
                country_type: s("country_type").map(text),
                rank: s("level").map(text),
                capital: scalar_int(s("capital")),
                primary_culture: scalar_int(s("primary_culture")),
                primary_religion: scalar_int(religion.as_deref()),
                population: scalar_float(s("population")),
                gold: scalar_float(p.first_scalar(currency, "gold")),
                stability: scalar_float(p.first_scalar(currency, "stability")),
                prestige: scalar_float(p.first_scalar(currency, "prestige")),
                government_power: scalar_float(p.first_scalar(currency, "government_power")),
                purity: scalar_float(p.first_scalar(currency, "purity")),
                righteousness: scalar_float(p.first_scalar(currency, "righteousness")),
                expense: scalar_float(p.first_scalar(economy, "expense")),
                loan_capacity: scalar_float(p.first_scalar(economy, "loan_capacity")),
                coin_minting: scalar_float(p.first_scalar(economy, "coin_minting")),
                score_adm: scalar_float(p.first_scalar(rating, "ADM")),
                score_mil: scalar_float(p.first_scalar(rating, "MIL")),
                owned_locations_count: p.item_count(p.first_block(block, "owned_locations")),
                controlled_locations_count: p.item_count(p.first_block(block, "controlled_locations")),
                core_locations_count: p.item_count(p.first_block(block, "core_locations")),
                map_color: p.map_color.captures(block).and_then(|caps| {
                    let channel = |i: usize| std::str::from_utf8(caps.get(i)?.as_bytes()).ok()?.parse::<u8>().ok();
                    Some(format!("#{:02x}{:02x}{:02x}", channel(1)?, channel(2)?, channel(3)?))
                }),
            }
        })
        .collect();
    // dict semantics: a later duplicate id replaces the value at the first position
    let mut position: HashMap<i64, usize> = HashMap::new();
    let mut out: Vec<Country> = Vec::with_capacity(rows.len());
    for row in rows {
        match position.get(&row.id) {
            Some(&at) => out[at] = row,
            None => {
                position.insert(row.id, out.len());
                out.push(row);
            }
        }
    }
    out
}

/// One province of the save: id, province_definition, capital (location id) and owner (country id).
pub type Province = (i64, Option<String>, Option<i64>, Option<i64>);

/// `_provinces_from_raw`: province id -> province_definition, capital location, owner. A province split between
/// owners is one entry per owner, each with its own capital.
pub fn provinces(p: &Patterns, section: Option<&[u8]>) -> Vec<Province> {
    let Some(database) = section.and_then(|s| p.database_body(s)) else {
        return Vec::new();
    };
    let mut position: HashMap<i64, usize> = HashMap::new();
    let mut out: Vec<Province> = Vec::new();
    for (id, block) in p.id_blocks(database) {
        let value = (
            id,
            p.first_scalar(block, "province_definition").map(text),
            scalar_int(p.first_scalar(block, "capital")),
            scalar_int(p.first_scalar(block, "owner")),
        );
        match position.get(&id) {
            Some(&at) => out[at] = value,
            None => {
                position.insert(id, out.len());
                out.push(value);
            }
        }
    }
    out
}

/// Province food state, last entry per id wins.
pub struct ProvinceFood {
    pub id: i64,
    pub max_food_value: Option<f64>,
    pub food_current: Option<f64>,
    pub cached_food_change: Option<f64>,
    pub cached_structural_food_change: Option<f64>,
    pub base_food_consumption: Option<f64>,
    pub food_growth_modifier: Option<f64>,
    /// EU5 1.4+: the 0..1 factors of the engine food growth terms (absent = 0 in the save)
    pub food_storage_growth_term: Option<f64>,
    pub food_surplus_growth_term: Option<f64>,
}

/// Province id -> food capacity (max_food_value), stockpile (food.current), cached monthly changes, consumption.
pub fn province_food(p: &Patterns, section: Option<&[u8]>) -> Vec<ProvinceFood> {
    let Some(database) = section.and_then(|s| p.database_body(s)) else {
        return Vec::new();
    };
    let num = |block: &[u8], key: &str| p.first_scalar(block, key).and_then(|v| text(v).parse::<f64>().ok());
    let mut position: HashMap<i64, usize> = HashMap::new();
    let mut out: Vec<ProvinceFood> = Vec::new();
    for (id, block) in p.id_blocks(database) {
        let value = ProvinceFood {
            id,
            max_food_value: num(block, "max_food_value"),
            food_current: p.first_block(block, "food").and_then(|f| num(f, "current")),
            cached_food_change: num(block, "cached_food_change"),
            cached_structural_food_change: num(block, "cached_structural_food_change"),
            base_food_consumption: num(block, "base_food_consumption"),
            food_growth_modifier: num(block, "food_growth_modifier"),
            food_storage_growth_term: num(block, "food_storage_growth_term"),
            food_surplus_growth_term: num(block, "food_surplus_growth_term"),
        };
        match position.get(&id) {
            Some(&at) => out[at] = value,
            None => {
                position.insert(id, out.len());
                out.push(value);
            }
        }
    }
    out
}

/// `_subject_relationships_from_raw`: subject id -> (overlord id, subject type), dict order.
pub fn subjects(p: &Patterns, section: Option<&[u8]>) -> Vec<(i64, i64, String)> {
    let Some(section) = section else {
        return Vec::new();
    };
    let mut position: HashMap<i64, usize> = HashMap::new();
    let mut out: Vec<(i64, i64, String)> = Vec::new();
    let mut index = 0;
    while let Some(m) = p.dependency.find_at(section, index) {
        let Some(rel) = memchr::memchr(b'{', &section[m.start()..]) else {
            break;
        };
        let open = m.start() + rel;
        let Some(close) = matching_brace(section, open) else {
            index = open + 1;
            continue;
        };
        let block = &section[open + 1..close];
        let overlord = scalar_int(p.first_scalar(block, "first"));
        let subject = scalar_int(p.first_scalar(block, "second"));
        let subject_type = p
            .subject_type
            .captures(block)
            .and_then(|c| c.get(1))
            .map(|g| unquote(strip(g.as_bytes())))
            .filter(|v| !v.is_empty())
            .map(text);
        if let (Some(overlord), Some(subject), Some(subject_type)) = (overlord, subject, subject_type) {
            match position.get(&subject) {
                Some(&at) => out[at] = (subject, overlord, subject_type),
                None => {
                    position.insert(subject, out.len());
                    out.push((subject, overlord, subject_type));
                }
            }
        }
        index = close + 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_like_python_regexes() {
        let p = Patterns::new();
        let section = b"{ database={ 1={ type=peasants size=1.5 } 2={ type=\"slaves\" size=2 } } }";
        let pops = population(&p, Some(section));
        assert_eq!(pops[&1].pop_type.as_deref(), Some("peasants"));
        assert_eq!(pops[&2].pop_type.as_deref(), Some("slaves"));
        assert_eq!(pops[&2].size, Some(2.0));
        assert_eq!(p.item_count(Some(b" 1 2\n3 ")), 3);
        let deps = b"{ dependency={ first=5 second=7 named_targets={ { flag=\"subject_type\" target={ object=vassal } } } } }";
        assert_eq!(subjects(&p, Some(deps)), vec![(7, 5, "vassal".to_string())]);
    }
}
