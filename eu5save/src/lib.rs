//! eu5save: fast extraction of EU5 text savegames into Parquet tables.
//!
//! `extract` mirrors the pure-Python `eu5gameparser.savegame.exporter` field by field; the Python side
//! (`eu5gameparser.savegame.assemble`) joins game data and derives the flow tables.

pub mod derive;
pub mod extract;
pub mod gamedata;
pub mod pyscalar;
pub mod references;
pub mod schema;
pub mod sections;
pub mod table;
pub mod tape;
