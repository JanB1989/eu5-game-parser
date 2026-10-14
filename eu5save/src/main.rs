//! `eu5save extract --out DIR [--jobs N] SAVE...`
//!
//! Every save is read once into memory (the file must not change while it is read, otherwise the save
//! is reported as transient), its tables are written to `DIR/<save stem>/<table>.parquet`, and one JSON
//! line per save goes to stdout.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde_json::json;

use eu5save::derive::finish;
use eu5save::extract::{body, extract};
use eu5save::gamedata::GameData;
use eu5save::references::Patterns;
use eu5save::table::Column;

// Many saves are parsed at once and each allocates millions of small strings and vectors; the platform
// allocators (the Windows heap in particular) serialise those threads, mimalloc keeps per-thread heaps.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct Args {
    out: PathBuf,
    jobs: usize,
    game_data: Option<PathBuf>,
    saves: Vec<PathBuf>,
}

fn parse_args() -> Result<Args> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("extract") => {}
        Some("schema") => {
            schema_command(args.map(PathBuf::from).collect())?;
            std::process::exit(0);
        }
        Some("--version") => {
            println!("eu5save {}", env!("CARGO_PKG_VERSION"));
            std::process::exit(0);
        }
        _ => bail!("usage: eu5save extract --out DIR [--jobs N] SAVE... | eu5save schema SAVE..."),
    }
    let mut out = None;
    let mut jobs = 2usize;
    let mut game_data = None;
    let mut saves = Vec::new();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out" => out = Some(PathBuf::from(args.next().context("--out needs a value")?)),
            "--jobs" => jobs = args.next().context("--jobs needs a value")?.parse()?,
            "--game-data" => game_data = Some(PathBuf::from(args.next().context("--game-data needs a value")?)),
            _ => saves.push(PathBuf::from(arg)),
        }
    }
    Ok(Args { out: out.context("--out is required")?, jobs: jobs.max(1), game_data, saves })
}

/// `eu5save schema SAVE...`: the merged field index of the saves as one JSON object on stdout.
fn schema_command(saves: Vec<PathBuf>) -> Result<()> {
    use std::collections::BTreeMap;
    let results: Vec<Result<BTreeMap<String, eu5save::schema::Field>>> = {
        use rayon::prelude::*;
        saves.par_iter().map(|save| {
            let bytes = std::fs::read(save).with_context(|| format!("reading {}", save.display()))?;
            eu5save::schema::schema(body(&bytes)?)
        }).collect()
    };
    let mut merged: BTreeMap<String, eu5save::schema::Field> = BTreeMap::new();
    for result in results {
        for (path, field) in result? {
            let m = merged.entry(path).or_default();
            m.count += field.count;
            m.saves += 1;
            for (k, v) in field.kinds {
                *m.kinds.entry(k).or_insert(0) += v;
            }
            if m.example.is_empty() {
                m.example = field.example;
            }
        }
    }
    let out: serde_json::Map<String, serde_json::Value> = merged.into_iter().map(|(path, f)| {
        (path, json!({"count": f.count, "saves": f.saves, "kinds": f.kinds, "example": f.example}))
    }).collect();
    println!("{}", json!({"saves": saves, "fields": out}));
    Ok(())
}

/// Bytes the content hash of a save covers (eu5gameparser `PARTIAL_HASH_BYTES`); written to `head.bin` so the
/// caller hashes exactly the file that was read.
const HEAD_BYTES: usize = 64 * 1024;

/// (size, mtime in ns) of an open file: the file read, even after the game renamed it.
fn handle_state(file: &std::fs::File) -> Result<(u64, u64)> {
    let meta = file.metadata()?;
    let mtime = meta.modified()?.duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0);
    Ok((meta.len(), mtime))
}

fn process(save: &Path, out_root: &Path, patterns: &Patterns, game: Option<&GameData>) -> serde_json::Value {
    let started = Instant::now();
    let result = (|| -> Result<serde_json::Value> {
        // One handle for the whole read: a running game renames its autosaves (_1 -> _2 ...) every few minutes,
        // which leaves an open file untouched; only a file rewritten in place changes under the handle.
        use std::io::Read;
        let mut file = std::fs::File::open(save).with_context(|| format!("opening {}", save.display()))?;
        let before = handle_state(&file)?;
        let mut bytes = Vec::with_capacity(before.0 as usize);
        file.read_to_end(&mut bytes).with_context(|| format!("reading {}", save.display()))?;
        let after = handle_state(&file)?;
        drop(file);
        let read_s = started.elapsed().as_secs_f64();
        if before != after || bytes.len() as u64 != after.0 {
            return Ok(json!({"save": save, "ok": false, "transient": true, "error": "save changed while reading"}));
        }
        let head = bytes[..bytes.len().min(HEAD_BYTES)].to_vec();
        let mtime_s = after.1 as f64 / 1e9;
        let extracted = extract(body(&bytes)?, patterns)?;
        drop(bytes);
        let (date, playthrough_id) = (extracted.date.clone(), extracted.playthrough_id.clone());
        let mut timings = serde_json::Map::new();
        timings.insert("read".into(), json!(read_s));
        for (name, seconds) in &extracted.timings {
            timings.insert((*name).into(), json!(seconds));
        }
        let derive_clock = Instant::now();
        let tables = match game {
            Some(game) => finish(extracted, game),
            None => extracted.tables,
        };
        timings.insert("derive".into(), json!(derive_clock.elapsed().as_secs_f64()));
        let stem = save.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let dir = out_root.join(&stem);
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("head.bin"), &head)?;
        let write_clock = Instant::now();
        use rayon::prelude::*;
        let written: Vec<Result<(&str, usize)>> = tables
            .into_par_iter()
            .map(|(name, mut table)| {
                if name == "metadata" {
                    table.columns.insert(0, ("path".into(), Column::Str(vec![Some(save.to_string_lossy().into_owned())])));
                    table.columns.insert(1, ("mtime".into(), Column::Float(vec![Some(mtime_s)])));
                    table.columns.insert(2, ("size".into(), Column::Int(vec![Some(after.0 as i64)])));
                }
                Ok((name, table.write_parquet(&dir.join(format!("{name}.parquet")))?))
            })
            .collect();
        let mut rows = serde_json::Map::new();
        for result in written {
            let (name, count) = result?;
            rows.insert(name.into(), json!(count));
        }
        timings.insert("write".into(), json!(write_clock.elapsed().as_secs_f64()));
        Ok(json!({
            "save": save,
            "ok": true,
            "out": dir,
            "bytes": after.0,
            "mtime": mtime_s,
            "mtime_ns": after.1,
            "date": date,
            "playthrough_id": playthrough_id,
            "seconds": started.elapsed().as_secs_f64(),
            "timings": timings,
            "rows": rows,
        }))
    })();
    result.unwrap_or_else(|error| json!({"save": save, "ok": false, "transient": false, "error": format!("{error:#}")}))
}

fn main() -> Result<()> {
    let args = parse_args()?;
    let patterns = Patterns::new();
    let game = match &args.game_data {
        Some(path) => Some(GameData::load(path)?),
        None => None,
    };
    let next = AtomicUsize::new(0);
    let stdout = Mutex::new(std::io::stdout());
    let started = SystemTime::now();
    std::thread::scope(|scope| {
        for _ in 0..args.jobs.min(args.saves.len().max(1)) {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::SeqCst);
                let Some(save) = args.saves.get(index) else { break };
                let line = process(save, &args.out, &patterns, game.as_ref());
                let out = stdout.lock().expect("stdout lock");
                use std::io::Write;
                let mut out = out;
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            });
        }
    });
    let elapsed = started.elapsed().map(|d| d.as_secs_f64()).unwrap_or(0.0);
    eprintln!("eu5save: {} saves in {elapsed:.1}s", args.saves.len());
    Ok(())
}
