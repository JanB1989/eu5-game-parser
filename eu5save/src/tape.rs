//! A parsed Clausewitz value as a flat tape of spans into the save buffer (no per-value allocations).
//!
//! Grammar and tokens mirror `clausewitz.tokenizer` / `clausewitz.parser` exactly:
//! whitespace = Python `str.isspace`, `#` comments to end of line, `{` `}`, operators `<= >= != = < >`,
//! quoted strings with backslash escapes (the escape removes the backslash), atoms = anything else up
//! to whitespace or one of `{}#<>=!"`. In a block an atom followed by an operator starts an entry,
//! otherwise it is an item; a nested block is an item.

use std::borrow::Cow;

use anyhow::{bail, Result};

use crate::pyscalar::{parse_scalar, py_space_len, Scalar};

pub type NodeId = u32;

#[derive(Clone, Copy, Debug)]
pub struct Span {
    pub start: u32,
    pub end: u32,
    /// bit 0: quoted string, bit 1: contains a backslash escape
    pub flags: u8,
}

impl Span {
    #[inline]
    pub fn escaped(&self) -> bool {
        self.flags & 2 != 0
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Node {
    Scalar(Span),
    Block { entries: u32, n_entries: u32, items: u32, n_items: u32 },
}

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub key: Span,
    pub op: u8,
    pub value: NodeId,
}

pub const OPS: [&str; 6] = ["<=", ">=", "!=", "=", "<", ">"];

/// A parsed section; spans index into `buf` (the whole save body).
pub struct Tape<'a> {
    pub buf: &'a [u8],
    pub nodes: Vec<Node>,
    pub entries: Vec<Entry>,
    pub items: Vec<NodeId>,
    pub root: NodeId,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Atom,
    LBrace,
    RBrace,
    Op,
    Eof,
}

#[derive(Clone, Copy, Debug)]
struct Token {
    kind: Kind,
    span: Span,
    op: u8,
}

struct Lexer<'a> {
    buf: &'a [u8],
    pos: usize,
    end: usize,
}

impl<'a> Lexer<'a> {
    #[inline]
    fn next(&mut self) -> Result<Token> {
        let buf = self.buf;
        let end = self.end;
        loop {
            while self.pos < end {
                let n = py_space_len(buf, self.pos);
                if n == 0 {
                    break;
                }
                self.pos += n;
            }
            if self.pos < end && buf[self.pos] == b'#' {
                self.pos = match memchr::memchr(b'\n', &buf[self.pos..end]) {
                    Some(offset) => self.pos + offset,
                    None => end,
                };
                continue;
            }
            break;
        }
        let start = self.pos;
        let span = |s: usize, e: usize, flags: u8| Span { start: s as u32, end: e as u32, flags };
        if start >= end {
            return Ok(Token { kind: Kind::Eof, span: span(start, start, 0), op: 0 });
        }
        let c = buf[start];
        let next = if start + 1 < end { buf[start + 1] } else { 0 };
        let (kind, len, op) = match c {
            b'{' => (Kind::LBrace, 1, 0),
            b'}' => (Kind::RBrace, 1, 0),
            b'<' if next == b'=' => (Kind::Op, 2, 0),
            b'>' if next == b'=' => (Kind::Op, 2, 1),
            b'!' if next == b'=' => (Kind::Op, 2, 2),
            b'=' => (Kind::Op, 1, 3),
            b'<' => (Kind::Op, 1, 4),
            b'>' => (Kind::Op, 1, 5),
            b'!' => bail!("Unexpected character '!' at offset {start}"),
            b'"' => {
                let mut i = start + 1;
                let mut escaped = false;
                loop {
                    let rel = match memchr::memchr2(b'"', b'\\', &buf[i..end]) {
                        Some(r) => r,
                        None => bail!("Unterminated string at offset {start}"),
                    };
                    i += rel;
                    if buf[i] == b'"' {
                        break;
                    }
                    // backslash escapes the next character (any, including newline)
                    if i + 1 >= end {
                        bail!("Unterminated string at offset {start}");
                    }
                    escaped = true;
                    i += 2;
                }
                self.pos = i + 1;
                return Ok(Token {
                    kind: Kind::Atom,
                    span: span(start + 1, i, 1 | if escaped { 2 } else { 0 }),
                    op: 0,
                });
            }
            _ => {
                let mut i = start;
                while i < end {
                    let d = buf[i];
                    if matches!(d, b'{' | b'}' | b'#' | b'<' | b'>' | b'=' | b'!' | b'"') || py_space_len(buf, i) > 0 {
                        break;
                    }
                    i += 1;
                }
                self.pos = i;
                return Ok(Token { kind: Kind::Atom, span: span(start, i, 0), op: 0 });
            }
        };
        self.pos = start + len;
        Ok(Token { kind, span: span(start, start + len, 0), op })
    }
}

struct Parser<'a> {
    lexer: Lexer<'a>,
    token: Token,
    nodes: Vec<Node>,
    entries: Vec<Entry>,
    items: Vec<NodeId>,
    entry_stack: Vec<Entry>,
    item_stack: Vec<NodeId>,
    last_end: u32,
}

impl<'a> Parser<'a> {
    #[inline]
    fn advance(&mut self) -> Result<Token> {
        let current = self.token;
        self.last_end = current.span.end;
        self.token = self.lexer.next()?;
        Ok(current)
    }

    fn expect(&mut self, kind: Kind) -> Result<Token> {
        if self.token.kind != kind {
            let at = self.token.span.start as usize;
            let buf = self.lexer.buf;
            let context = String::from_utf8_lossy(&buf[at.saturating_sub(80)..(at + 40).min(buf.len())]).into_owned();
            bail!(
                "Expected {:?}, got {:?} at offset {} near {:?}",
                kind,
                self.token.kind,
                self.token.span.start,
                context
            );
        }
        self.advance()
    }

    fn push_scalar(&mut self, span: Span) -> NodeId {
        self.nodes.push(Node::Scalar(span));
        (self.nodes.len() - 1) as NodeId
    }

    fn parse_value(&mut self) -> Result<NodeId> {
        if self.token.kind == Kind::LBrace {
            return self.parse_list();
        }
        let atom = self.expect(Kind::Atom)?;
        Ok(self.push_scalar(atom.span))
    }

    fn parse_list(&mut self) -> Result<NodeId> {
        self.expect(Kind::LBrace)?;
        let entry_base = self.entry_stack.len();
        let item_base = self.item_stack.len();
        loop {
            match self.token.kind {
                Kind::RBrace => break,
                Kind::Eof => bail!("Unexpected end of file inside block at offset {}", self.token.span.start),
                Kind::LBrace => {
                    let start = self.token.span.start;
                    let child = self.parse_list()?;
                    if self.token.kind == Kind::Op {
                        // a block as key (`{ demand=pop_demand }={ 41 48 }` in population): the key is its text
                        let key = Span { start, end: self.last_end, flags: 0 };
                        let op = self.advance()?;
                        let value = self.parse_value()?;
                        self.entry_stack.push(Entry { key, op: op.op, value });
                    } else {
                        self.item_stack.push(child);
                    }
                    continue;
                }
                _ => {}
            }
            let atom = self.expect(Kind::Atom)?;
            if self.token.kind == Kind::Op {
                let op = self.advance()?;
                let value = self.parse_value()?;
                self.entry_stack.push(Entry { key: atom.span, op: op.op, value });
            } else {
                let node = self.push_scalar(atom.span);
                self.item_stack.push(node);
            }
        }
        self.expect(Kind::RBrace)?;
        let entries = self.entries.len() as u32;
        let items = self.items.len() as u32;
        self.entries.extend(self.entry_stack.drain(entry_base..));
        self.items.extend(self.item_stack.drain(item_base..));
        self.nodes.push(Node::Block {
            entries,
            n_entries: self.entries.len() as u32 - entries,
            items,
            n_items: self.items.len() as u32 - items,
        });
        Ok((self.nodes.len() - 1) as NodeId)
    }
}

impl<'a> Tape<'a> {
    /// Parse the value in `buf[start..end]` (`parse_value_text(..., source_locations=False)`).
    pub fn parse(buf: &'a [u8], start: usize, end: usize) -> Result<Tape<'a>> {
        let mut lexer = Lexer { buf, pos: start, end };
        let first = lexer.next()?;
        let estimate = (end - start) / 12;
        let mut parser = Parser {
            lexer,
            token: first,
            nodes: Vec::with_capacity(estimate),
            entries: Vec::with_capacity(estimate / 2),
            items: Vec::with_capacity(estimate / 8),
            entry_stack: Vec::with_capacity(1024),
            item_stack: Vec::with_capacity(1024),
            last_end: 0,
        };
        let root = parser.parse_value()?;
        if parser.token.kind != Kind::Eof {
            bail!("Expected EOF after value at offset {}", parser.token.span.start);
        }
        Ok(Tape { buf, nodes: parser.nodes, entries: parser.entries, items: parser.items, root })
    }

    #[inline]
    pub fn node(&self, id: NodeId) -> Node {
        self.nodes[id as usize]
    }

    #[inline]
    pub fn is_block(&self, id: NodeId) -> bool {
        matches!(self.nodes[id as usize], Node::Block { .. })
    }

    #[inline]
    pub fn entries(&self, id: NodeId) -> &[Entry] {
        match self.nodes[id as usize] {
            Node::Block { entries, n_entries, .. } => {
                &self.entries[entries as usize..(entries + n_entries) as usize]
            }
            Node::Scalar(_) => &[],
        }
    }

    #[inline]
    pub fn items(&self, id: NodeId) -> &[NodeId] {
        match self.nodes[id as usize] {
            Node::Block { items, n_items, .. } => &self.items[items as usize..(items + n_items) as usize],
            Node::Scalar(_) => &[],
        }
    }

    /// Raw bytes of a span (escapes still in place).
    #[inline]
    pub fn raw(&self, span: Span) -> &'a [u8] {
        &self.buf[span.start as usize..span.end as usize]
    }

    /// The token's text: escapes removed, invalid UTF-8 replaced like Python's errors="replace".
    pub fn text(&self, span: Span) -> Cow<'a, str> {
        let raw = self.raw(span);
        if !span.escaped() {
            return String::from_utf8_lossy(raw);
        }
        let mut out = Vec::with_capacity(raw.len());
        let mut i = 0;
        while i < raw.len() {
            if raw[i] == b'\\' && i + 1 < raw.len() {
                out.push(raw[i + 1]);
                i += 2;
            } else {
                out.push(raw[i]);
                i += 1;
            }
        }
        Cow::Owned(String::from_utf8_lossy(&out).into_owned())
    }

    /// Key comparison without allocating (keys we look up are plain ASCII).
    #[inline]
    pub fn key_is(&self, span: Span, key: &[u8]) -> bool {
        !span.escaped() && self.raw(span) == key
    }

    /// `block.first(key)` - value of the first entry with this key.
    #[inline]
    pub fn first(&self, block: NodeId, key: &[u8]) -> Option<NodeId> {
        self.entries(block).iter().find(|e| self.key_is(e.key, key)).map(|e| e.value)
    }

    /// `block.values(key)`.
    pub fn values<'s>(&'s self, block: NodeId, key: &'s [u8]) -> impl Iterator<Item = NodeId> + 's {
        self.entries(block).iter().filter(move |e| self.key_is(e.key, key)).map(|e| e.value)
    }

    /// The node as a Python scalar (`None` for blocks).
    pub fn scalar(&self, id: NodeId) -> Option<Scalar<'a>> {
        match self.nodes[id as usize] {
            Node::Scalar(span) => Some(parse_scalar(self.text(span))),
            Node::Block { .. } => None,
        }
    }

    /// `_first` then `_as_block`.
    #[inline]
    pub fn first_block(&self, block: Option<NodeId>, key: &[u8]) -> Option<NodeId> {
        let value = self.first(block?, key)?;
        self.is_block(value).then_some(value)
    }

    /// `_first` then a scalar (None when missing or a block).
    #[inline]
    pub fn first_scalar(&self, block: Option<NodeId>, key: &[u8]) -> Option<Scalar<'a>> {
        self.scalar(self.first(block?, key)?)
    }

    pub fn to_int(&self, block: Option<NodeId>, key: &[u8]) -> Option<i64> {
        self.first_scalar(block, key)?.to_int()
    }

    pub fn to_float(&self, block: Option<NodeId>, key: &[u8]) -> Option<f64> {
        self.first_scalar(block, key)?.to_float()
    }

    pub fn scalar_string(&self, block: Option<NodeId>, key: &[u8]) -> Option<String> {
        Some(self.first_scalar(block, key)?.to_scalar_string())
    }

    pub fn to_bool(&self, block: Option<NodeId>, key: &[u8]) -> Option<bool> {
        self.first_scalar(block, key)?.to_bool()
    }

    /// `_list_scalars(block)` - the items that are not blocks, as scalars.
    pub fn list_scalars(&self, block: NodeId) -> impl Iterator<Item = Scalar<'a>> + '_ {
        self.items(block).iter().filter_map(move |&id| self.scalar(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_blocks_entries_and_items() {
        let text = br#"{ a = 1 b = { 2 3.5 yes } c = "x \"y\"" rgb { 1 2 } # comment
            d >= 4 { nested = no } }"#;
        let tape = Tape::parse(text, 0, text.len()).unwrap();
        let root = tape.root;
        assert_eq!(tape.to_int(Some(root), b"a"), Some(1));
        let b = tape.first(root, b"b").unwrap();
        let items: Vec<_> = tape.list_scalars(b).collect();
        assert_eq!(items, vec![Scalar::Int(2), Scalar::Float(3.5), Scalar::Bool(true)]);
        assert_eq!(tape.scalar_string(Some(root), b"c").as_deref(), Some("x \"y\""));
        assert_eq!(tape.items(root).len(), 3); // rgb, {1 2}, {nested = no}
        let d = tape.entries(root).iter().find(|e| tape.key_is(e.key, b"d")).unwrap();
        assert_eq!(OPS[d.op as usize], ">=");
    }

    #[test]
    fn rejects_like_python() {
        for bad in [&b"{ a = }"[..], b"{ a = 1", b"{ \"open }", b"{ a ! b }", b"{ } }"] {
            assert!(Tape::parse(bad, 0, bad.len()).is_err(), "{:?}", std::str::from_utf8(bad));
        }
    }
}
