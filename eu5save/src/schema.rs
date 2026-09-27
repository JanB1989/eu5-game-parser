//! `eu5save schema SAVE...`: every field path of the saves with counts, types and one example
//! (the index behind SAVE_SCHEMA.md). Numeric and date keys collapse to `*`, anonymous list items to `[]`.

use std::collections::BTreeMap;

use anyhow::{Context, Result};

use crate::sections::{matching_brace, read_atom, skip_space_and_comments};
use crate::tape::{Node, NodeId, Tape};

const MAX_DEPTH: usize = 8;

#[derive(Default, Clone)]
pub struct Field {
    pub count: u64,
    pub saves: u32,
    pub kinds: BTreeMap<&'static str, u64>,
    pub example: String,
}

/// Every top-level `key = value` of the save body: (key, start, end, is_block).
pub fn top_level(buf: &[u8]) -> Result<Vec<(String, usize, usize, bool)>> {
    let mut out = Vec::new();
    let n = buf.len();
    let mut i = 0;
    while i < n {
        i = skip_space_and_comments(buf, i);
        if i >= n {
            break;
        }
        let key_start = i;
        let (key, next) = read_atom(buf, i)?;
        i = skip_space_and_comments(buf, next);
        if i >= n || buf[i] != b'=' {
            i = std::cmp::max(i + 1, key_start + 1);
            continue;
        }
        i = skip_space_and_comments(buf, i + 1);
        if i >= n {
            break;
        }
        let key = String::from_utf8_lossy(&key).into_owned();
        if buf[i] == b'{' {
            let end = matching_brace(buf, i).context("unterminated top-level block")?;
            out.push((key, i, end + 1, true));
            i = end + 1;
        } else {
            let (_, next) = read_atom(buf, i)?;
            out.push((key, i, next, false));
            i = next;
        }
    }
    Ok(out)
}

fn normal_key(key: &str) -> String {
    if key.starts_with('{') {
        return "{block}".into();
    }
    let digits = key.trim_start_matches('-');
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        "*".into()
    } else {
        key.to_string()
    }
}

fn kind(text: &str) -> &'static str {
    match text {
        "yes" | "no" => "bool",
        _ if text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok() => "int",
        _ if text.parse::<f64>().is_ok() => "float",
        _ if text.bytes().filter(|&b| b == b'.').count() >= 2 && text.bytes().all(|b| b.is_ascii_digit() || b == b'.') => "date",
        _ => "text",
    }
}

fn record(fields: &mut BTreeMap<String, Field>, path: &str, kind: &'static str, example: &str) {
    let field = fields.entry(path.to_string()).or_default();
    field.count += 1;
    *field.kinds.entry(kind).or_insert(0) += 1;
    if field.example.is_empty() && !example.is_empty() {
        field.example = example.chars().take(60).collect();
    }
}

fn walk(tape: &Tape, node: NodeId, path: &str, depth: usize, fields: &mut BTreeMap<String, Field>) {
    if depth >= MAX_DEPTH {
        return;
    }
    for entry in tape.entries(node) {
        let child = format!("{path}.{}", normal_key(&tape.text(entry.key)));
        visit(tape, entry.value, &child, depth, fields);
    }
    let items = tape.items(node);
    if !items.is_empty() {
        let child = format!("{path}.[]");
        for &item in items {
            visit(tape, item, &child, depth, fields);
        }
    }
}

fn visit(tape: &Tape, node: NodeId, path: &str, depth: usize, fields: &mut BTreeMap<String, Field>) {
    match tape.node(node) {
        Node::Scalar(span) => {
            let text = tape.text(span);
            record(fields, path, kind(&text), &text);
        }
        Node::Block { .. } => {
            let scalars_only = tape.entries(node).is_empty()
                && tape.items(node).iter().all(|&i| !tape.is_block(i));
            if scalars_only && !tape.items(node).is_empty() {
                let first = tape.items(node).first().map(|&i| tape.text(match tape.node(i) {
                    Node::Scalar(s) => s,
                    _ => unreachable!(),
                }).into_owned()).unwrap_or_default();
                record(fields, path, "list", &format!("{{ {first} ... }} ({} items)", tape.items(node).len()));
            } else {
                record(fields, path, "block", "");
                walk(tape, node, path, depth + 1, fields);
            }
        }
    }
}

/// Field index of one save body.
pub fn schema(buf: &[u8]) -> Result<BTreeMap<String, Field>> {
    let mut fields = BTreeMap::new();
    for (key, start, end, is_block) in top_level(buf)? {
        if is_block {
            // a few sections (population) do not fit the tape grammar; the engine reads them with regex scans
            match Tape::parse(buf, start, end) {
                Ok(tape) => {
                    record(&mut fields, &key, "block", "");
                    walk(&tape, tape.root, &key, 1, &mut fields);
                }
                Err(error) => {
                    eprintln!("eu5save schema: section {key} not parsed: {error:#}");
                    record(&mut fields, &key, "unparsed", &format!("{} MB", (end - start) / 1_000_000));
                }
            }
        } else {
            let text = String::from_utf8_lossy(&buf[start..end]).into_owned();
            record(&mut fields, &key, kind(&text), &text);
        }
    }
    Ok(fields)
}
