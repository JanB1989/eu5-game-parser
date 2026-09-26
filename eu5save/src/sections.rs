//! Top-level section scanning, mirroring `savegame.exporter._extract_top_level_sections`,
//! `_skip_space_and_comments`, `_read_atom` and `_matching_brace` on the UTF-8 save body.

use std::collections::HashMap;

use anyhow::{bail, Result};

use crate::pyscalar::py_space_len;

/// A top-level value: a block `{...}` (byte range incl. braces) or an atom.
#[derive(Clone, Debug)]
pub enum SectionValue {
    Block { start: usize, end: usize },
    Atom(String),
}

/// `_matching_brace`: index of the `}` closing the block opened at `open`, honouring quoted strings.
pub fn matching_brace(buf: &[u8], open: usize) -> Option<usize> {
    let n = buf.len();
    let mut depth: i64 = 0;
    let mut i = open;
    while i < n {
        let rel = memchr::memchr3(b'{', b'}', b'"', &buf[i..])?;
        i += rel;
        match buf[i] {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {
                // inside a string: a backslash skips the next byte, the next quote ends it
                i += 1;
                loop {
                    let rel = memchr::memchr2(b'"', b'\\', &buf[i..])?;
                    i += rel;
                    if buf[i] == b'\\' {
                        i += 2;
                        if i >= n {
                            return None;
                        }
                        continue;
                    }
                    break;
                }
            }
        }
        i += 1;
    }
    None
}

pub fn skip_space_and_comments(buf: &[u8], mut i: usize) -> usize {
    let n = buf.len();
    while i < n {
        let space = py_space_len(buf, i);
        if space > 0 {
            i += space;
            continue;
        }
        if buf[i] == b'#' {
            match memchr::memchr(b'\n', &buf[i..]) {
                Some(offset) => {
                    i += offset + 1;
                    continue;
                }
                None => return n,
            }
        }
        break;
    }
    i
}

/// `_read_atom`: decoded text and the next index.
pub fn read_atom(buf: &[u8], mut i: usize) -> Result<(Vec<u8>, usize)> {
    let n = buf.len();
    if buf[i] == b'"' {
        i += 1;
        let mut value = Vec::new();
        while i < n {
            let c = buf[i];
            if c == b'\\' && i + 1 < n {
                value.push(buf[i + 1]);
                i += 2;
                continue;
            }
            if c == b'"' {
                return Ok((value, i + 1));
            }
            value.push(c);
            i += 1;
        }
        bail!("Unterminated quoted atom in save.");
    }
    let start = i;
    while i < n {
        if py_space_len(buf, i) > 0 || matches!(buf[i], b'{' | b'}' | b'#' | b'=' | b'<' | b'>' | b'!') {
            break;
        }
        i += 1;
    }
    if start == i {
        bail!("Expected atom at offset {i}.");
    }
    Ok((buf[start..i].to_vec(), i))
}

/// `_extract_top_level_sections(body, keys)`.
pub fn extract_top_level_sections(buf: &[u8], keys: &[&str]) -> Result<HashMap<String, SectionValue>> {
    let mut result: HashMap<String, SectionValue> = HashMap::new();
    let n = buf.len();
    let mut i = 0;
    while i < n && result.len() < keys.len() {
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
            let end = match matching_brace(buf, i) {
                Some(end) => end,
                None => bail!("Unterminated block at offset {i}."),
            };
            if keys.contains(&key.as_str()) {
                result.insert(key, SectionValue::Block { start: i, end: end + 1 });
            }
            i = end + 1;
        } else {
            let (value, next) = read_atom(buf, i)?;
            if keys.contains(&key.as_str()) {
                result.insert(key, SectionValue::Atom(String::from_utf8_lossy(&value).into_owned()));
            }
            i = next;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_sections_like_python() {
        let body = b"metadata={ date=1337.1.1 }\n#x\nfoo=bar\nlocations={ a={ \"}\" } b=1 }\nmarket_manager=\"q\"\n";
        let found = extract_top_level_sections(body, &["metadata", "locations", "market_manager"]).unwrap();
        match &found["locations"] {
            SectionValue::Block { start, end } => assert_eq!(&body[*start..*end], b"{ a={ \"}\" } b=1 }"),
            other => panic!("{other:?}"),
        }
        match &found["market_manager"] {
            SectionValue::Atom(value) => assert_eq!(value, "q"),
            other => panic!("{other:?}"),
        }
    }
}
