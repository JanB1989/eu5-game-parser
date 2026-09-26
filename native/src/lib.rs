//! Native fast path for eu5gameparser.
//!
//! Every function mirrors a pure-Python counterpart exactly and works on the Python string's own code
//! units (1, 2 or 4 bytes per character), so offsets are Python string indices and nothing is copied:
//! - `extract_top_level_sections` = `savegame.exporter._extract_top_level_sections`
//! - `matching_brace`             = `savegame.exporter._matching_brace` / `savegame.references._matching_brace`
//! - `parse_value_text`           = `clausewitz.parser.parse_value_text(..., source_locations=False)`
//!
//! `parse_value_text` builds the same frozen `CList` / `CEntry` objects as the Python parser, scalars
//! follow `clausewitz.parser.parse_scalar` (anything outside the plain ASCII number forms is handed to
//! Python's own `int()` / `float()` or to `parse_scalar` itself, so the result is always identical).

use std::collections::HashSet;
use std::os::raw::c_int;

use pyo3::exceptions::PyValueError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyString, PyStringData, PyType};

// ---------------------------------------------------------------------------------------------------------
// Code units

trait Unit: Copy {
    const KIND: c_int;
    fn cp(self) -> u32;
}

impl Unit for u8 {
    const KIND: c_int = 1;
    #[inline(always)]
    fn cp(self) -> u32 {
        self as u32
    }
}

impl Unit for u16 {
    const KIND: c_int = 2;
    #[inline(always)]
    fn cp(self) -> u32 {
        self as u32
    }
}

impl Unit for u32 {
    const KIND: c_int = 4;
    #[inline(always)]
    fn cp(self) -> u32 {
        self
    }
}

const QUOTE: u32 = b'"' as u32;
const BACKSLASH: u32 = b'\\' as u32;
const LBRACE: u32 = b'{' as u32;
const RBRACE: u32 = b'}' as u32;
const HASH: u32 = b'#' as u32;
const NEWLINE: u32 = b'\n' as u32;
const EQUALS: u32 = b'=' as u32;
const LESS: u32 = b'<' as u32;
const GREATER: u32 = b'>' as u32;
const BANG: u32 = b'!' as u32;

/// Exactly the characters Python's `str.isspace()` (and `re`'s `\s` on str patterns) accepts.
#[inline(always)]
fn is_space(c: u32) -> bool {
    matches!(
        c,
        0x09..=0x0d
            | 0x1c..=0x20
            | 0x85
            | 0xa0
            | 0x1680
            | 0x2000..=0x200a
            | 0x2028
            | 0x2029
            | 0x202f
            | 0x205f
            | 0x3000
    )
}

fn new_str<'py, T: Unit>(py: Python<'py>, units: &[T]) -> PyResult<Bound<'py, PyAny>> {
    unsafe {
        let ptr = ffi::PyUnicode_FromKindAndData(
            T::KIND,
            units.as_ptr() as *const std::ffi::c_void,
            units.len() as ffi::Py_ssize_t,
        );
        Bound::from_owned_ptr_or_err(py, ptr)
    }
}

fn substring<'py>(text: &Bound<'py, PyString>, start: usize, end: usize) -> PyResult<Bound<'py, PyAny>> {
    unsafe {
        let ptr = ffi::PyUnicode_Substring(text.as_ptr(), start as ffi::Py_ssize_t, end as ffi::Py_ssize_t);
        Bound::from_owned_ptr_or_err(text.py(), ptr)
    }
}

macro_rules! with_units {
    ($text:expr, $units:ident => $body:expr) => {{
        match unsafe { $text.data()? } {
            PyStringData::Ucs1($units) => $body,
            PyStringData::Ucs2($units) => $body,
            PyStringData::Ucs4($units) => $body,
        }
    }};
}

// ---------------------------------------------------------------------------------------------------------
// Section scanning (savegame.exporter)

fn matching_brace_units<T: Unit>(t: &[T], open: usize) -> Option<usize> {
    let n = t.len();
    let mut depth: i64 = 0;
    let mut i = open;
    let mut in_string = false;
    while i < n {
        let c = t[i].cp();
        if in_string {
            if c == BACKSLASH {
                i += 2;
                continue;
            }
            if c == QUOTE {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if c == QUOTE {
            in_string = true;
        } else if c == LBRACE {
            depth += 1;
        } else if c == RBRACE {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn skip_space_and_comments<T: Unit>(t: &[T], mut i: usize) -> usize {
    let n = t.len();
    while i < n {
        let c = t[i].cp();
        if is_space(c) {
            i += 1;
            continue;
        }
        if c == HASH {
            match t[i..].iter().position(|u| u.cp() == NEWLINE) {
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

/// `_read_atom`: (decoded code points, next index).
fn read_atom<T: Unit>(t: &[T], mut i: usize) -> PyResult<(Vec<u32>, usize)> {
    let n = t.len();
    if t[i].cp() == QUOTE {
        i += 1;
        let mut value = Vec::new();
        while i < n {
            let c = t[i].cp();
            if c == BACKSLASH && i + 1 < n {
                value.push(t[i + 1].cp());
                i += 2;
                continue;
            }
            if c == QUOTE {
                return Ok((value, i + 1));
            }
            value.push(c);
            i += 1;
        }
        return Err(PyValueError::new_err("Unterminated quoted atom in save."));
    }
    let start = i;
    while i < n {
        let c = t[i].cp();
        if is_space(c) || matches!(c, LBRACE | RBRACE | HASH | EQUALS | LESS | GREATER | BANG) {
            break;
        }
        i += 1;
    }
    if start == i {
        return Err(PyValueError::new_err(format!("Expected atom at offset {i}.")));
    }
    Ok((t[start..i].iter().map(|u| u.cp()).collect(), i))
}

fn code_points_to_string(value: &[u32]) -> String {
    value.iter().map(|&c| char::from_u32(c).unwrap_or('\u{fffd}')).collect()
}

fn extract_sections_units<'py, T: Unit>(
    text: &Bound<'py, PyString>,
    t: &[T],
    keys: &HashSet<String>,
) -> PyResult<Bound<'py, PyDict>> {
    let py = text.py();
    let result = PyDict::new(py);
    let n = t.len();
    let mut i = 0usize;
    while i < n && result.len() < keys.len() {
        i = skip_space_and_comments(t, i);
        if i >= n {
            break;
        }
        let key_start = i;
        let (key, next) = read_atom(t, i)?;
        i = skip_space_and_comments(t, next);
        if i >= n || t[i].cp() != EQUALS {
            i = std::cmp::max(i + 1, key_start + 1);
            continue;
        }
        i = skip_space_and_comments(t, i + 1);
        if i >= n {
            break;
        }
        let key = code_points_to_string(&key);
        if t[i].cp() == LBRACE {
            let end = matching_brace_units(t, i)
                .ok_or_else(|| PyValueError::new_err(format!("Unterminated block at offset {i}.")))?;
            if keys.contains(&key) {
                result.set_item(&key, substring(text, i, end + 1)?)?;
            }
            i = end + 1;
        } else {
            let (value, next) = read_atom(t, i)?;
            if keys.contains(&key) {
                result.set_item(&key, new_str(py, &value)?)?;
            }
            i = next;
        }
    }
    Ok(result)
}

#[pyfunction]
fn extract_top_level_sections<'py>(
    text: &Bound<'py, PyString>,
    keys: HashSet<String>,
) -> PyResult<Bound<'py, PyDict>> {
    with_units!(text, units => extract_sections_units(text, units, &keys))
}

#[pyfunction]
fn matching_brace(text: &Bound<'_, PyString>, open_index: usize) -> PyResult<usize> {
    let found = with_units!(text, units => matching_brace_units(units, open_index));
    found.ok_or_else(|| PyValueError::new_err(format!("Unterminated block at offset {open_index}.")))
}

// ---------------------------------------------------------------------------------------------------------
// Clausewitz value parsing (clausewitz.tokenizer + clausewitz.parser)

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
    start: usize, // for quoted strings: first code unit inside the quotes
    end: usize,
    quoted: bool,
    escaped: bool,
    op: u8, // index into OPS
}

const OPS: [&str; 6] = ["<=", ">=", "!=", "=", "<", ">"];

enum LexError {
    Unterminated(usize),
    Unexpected(usize, u32),
}

struct Lexer<'a, T: Unit> {
    t: &'a [T],
    pos: usize,
}

impl<'a, T: Unit> Lexer<'a, T> {
    fn next(&mut self) -> Result<Token, LexError> {
        let t = self.t;
        let n = t.len();
        loop {
            while self.pos < n && is_space(t[self.pos].cp()) {
                self.pos += 1;
            }
            if self.pos < n && t[self.pos].cp() == HASH {
                while self.pos < n && t[self.pos].cp() != NEWLINE {
                    self.pos += 1;
                }
                continue;
            }
            break;
        }
        let start = self.pos;
        if start >= n {
            return Ok(Token { kind: Kind::Eof, start, end: start, quoted: false, escaped: false, op: 0 });
        }
        let c = t[start].cp();
        let simple = |kind: Kind, len: usize, op: u8| Token {
            kind,
            start,
            end: start + len,
            quoted: false,
            escaped: false,
            op,
        };
        let next = if start + 1 < n { t[start + 1].cp() } else { 0 };
        let token = match c {
            LBRACE => simple(Kind::LBrace, 1, 0),
            RBRACE => simple(Kind::RBrace, 1, 0),
            LESS if next == EQUALS => simple(Kind::Op, 2, 0),
            GREATER if next == EQUALS => simple(Kind::Op, 2, 1),
            BANG if next == EQUALS => simple(Kind::Op, 2, 2),
            EQUALS => simple(Kind::Op, 1, 3),
            LESS => simple(Kind::Op, 1, 4),
            GREATER => simple(Kind::Op, 1, 5),
            BANG => return Err(LexError::Unexpected(start, c)),
            QUOTE => {
                let mut i = start + 1;
                let mut escaped = false;
                loop {
                    if i >= n {
                        return Err(LexError::Unterminated(start));
                    }
                    let d = t[i].cp();
                    if d == QUOTE {
                        break;
                    }
                    if d == BACKSLASH {
                        if i + 1 >= n {
                            return Err(LexError::Unterminated(start));
                        }
                        escaped = true;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                self.pos = i + 1;
                return Ok(Token { kind: Kind::Atom, start: start + 1, end: i, quoted: true, escaped, op: 0 });
            }
            _ => {
                let mut i = start;
                while i < n {
                    let d = t[i].cp();
                    if is_space(d) || matches!(d, LBRACE | RBRACE | HASH | LESS | GREATER | EQUALS | BANG | QUOTE) {
                        break;
                    }
                    i += 1;
                }
                Token { kind: Kind::Atom, start, end: i, quoted: false, escaped: false, op: 0 }
            }
        };
        self.pos = token.end;
        Ok(token)
    }
}

struct Ctx<'py> {
    py: Python<'py>,
    clist: Bound<'py, PyType>,
    centry: Bound<'py, PyType>,
    empty_location: Bound<'py, PyAny>,
    name_entries: Bound<'py, PyString>,
    name_items: Bound<'py, PyString>,
    name_key: Bound<'py, PyString>,
    name_op: Bound<'py, PyString>,
    name_value: Bound<'py, PyString>,
    name_location: Bound<'py, PyString>,
    ops: Vec<Bound<'py, PyString>>,
    py_int: Bound<'py, PyAny>,
    py_float: Bound<'py, PyAny>,
    parse_scalar: Bound<'py, PyAny>,
    parser_error: Bound<'py, PyAny>,
    tokenizer_error: Bound<'py, PyAny>,
    path: Option<String>,
}

impl<'py> Ctx<'py> {
    fn new(py: Python<'py>, path: Option<String>) -> PyResult<Self> {
        let syntax = py.import("eu5gameparser.clausewitz.syntax")?;
        let parser = py.import("eu5gameparser.clausewitz.parser")?;
        let tokenizer = py.import("eu5gameparser.clausewitz.tokenizer")?;
        let builtins = py.import("builtins")?;
        Ok(Ctx {
            py,
            clist: syntax.getattr("CList")?.cast_into::<PyType>()?,
            centry: syntax.getattr("CEntry")?.cast_into::<PyType>()?,
            empty_location: parser.getattr("_EMPTY_LOCATION")?,
            name_entries: PyString::intern(py, "entries"),
            name_items: PyString::intern(py, "items"),
            name_key: PyString::intern(py, "key"),
            name_op: PyString::intern(py, "op"),
            name_value: PyString::intern(py, "value"),
            name_location: PyString::intern(py, "location"),
            ops: OPS.iter().map(|op| PyString::intern(py, op)).collect(),
            py_int: builtins.getattr("int")?,
            py_float: builtins.getattr("float")?,
            parse_scalar: parser.getattr("parse_scalar")?,
            parser_error: parser.getattr("ParserError")?,
            tokenizer_error: tokenizer.getattr("TokenizerError")?,
            path,
        })
    }

    /// A new instance of a frozen slots dataclass, fields set like `object.__setattr__` does.
    fn alloc(&self, ty: &Bound<'py, PyType>) -> PyResult<Bound<'py, PyAny>> {
        unsafe {
            let tp = ty.as_type_ptr();
            let alloc = (*tp).tp_alloc.unwrap_or(ffi::PyType_GenericAlloc);
            Bound::from_owned_ptr_or_err(self.py, alloc(tp, 0))
        }
    }

    fn set(&self, obj: &Bound<'py, PyAny>, name: &Bound<'py, PyString>, value: &Bound<'py, PyAny>) -> PyResult<()> {
        unsafe {
            if ffi::PyObject_GenericSetAttr(obj.as_ptr(), name.as_ptr(), value.as_ptr()) < 0 {
                return Err(PyErr::fetch(self.py));
            }
        }
        Ok(())
    }

    fn make_list(&self, entries: Bound<'py, PyList>, items: Bound<'py, PyList>) -> PyResult<Bound<'py, PyAny>> {
        let obj = self.alloc(&self.clist)?;
        self.set(&obj, &self.name_entries, entries.as_any())?;
        self.set(&obj, &self.name_items, items.as_any())?;
        Ok(obj)
    }

    fn make_entry(
        &self,
        key: Bound<'py, PyAny>,
        op: &Bound<'py, PyString>,
        value: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let obj = self.alloc(&self.centry)?;
        self.set(&obj, &self.name_key, &key)?;
        self.set(&obj, &self.name_op, op.as_any())?;
        self.set(&obj, &self.name_value, &value)?;
        self.set(&obj, &self.name_location, &self.empty_location)?;
        Ok(obj)
    }

    fn position<T: Unit>(t: &[T], pos: usize) -> (usize, usize) {
        let mut line = 1usize;
        let mut line_start = 0usize;
        for (i, u) in t[..pos.min(t.len())].iter().enumerate() {
            if u.cp() == NEWLINE {
                line += 1;
                line_start = i + 1;
            }
        }
        (line, pos - line_start + 1)
    }

    fn source(&self) -> String {
        match &self.path {
            Some(path) => format!(" in {path}"),
            None => String::new(),
        }
    }

    fn lex_error<T: Unit>(&self, t: &[T], err: LexError) -> PyErr {
        let (pos, message) = match err {
            LexError::Unterminated(pos) => (pos, "Unterminated string".to_string()),
            LexError::Unexpected(pos, c) => {
                let ch = char::from_u32(c).unwrap_or('\u{fffd}');
                (pos, format!("Unexpected character '{ch}'"))
            }
        };
        let (line, column) = Self::position(t, pos);
        let text = format!("{message} at {line}:{column}{}", self.source());
        match self.tokenizer_error.call1((text.clone(),)) {
            Ok(exc) => PyErr::from_value(exc),
            Err(_) => PyValueError::new_err(text),
        }
    }

    fn parser_error<T: Unit>(&self, t: &[T], token: &Token, message: &str) -> PyErr {
        let pos = if token.quoted { token.start - 1 } else { token.start };
        let (line, column) = Self::position(t, pos);
        let text = format!("{message} at {line}:{column}{}", self.source());
        match self.parser_error.call1((text.clone(),)) {
            Ok(exc) => PyErr::from_value(exc),
            Err(_) => PyValueError::new_err(text),
        }
    }
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Atom => "ATOM",
        Kind::LBrace => "LBRACE",
        Kind::RBrace => "RBRACE",
        Kind::Op => "OP",
        Kind::Eof => "EOF",
    }
}

struct Parser<'a, 'py, T: Unit> {
    ctx: &'a Ctx<'py>,
    lexer: Lexer<'a, T>,
    token: Token,
    scratch: Vec<u8>,
}

impl<'a, 'py, T: Unit> Parser<'a, 'py, T> {
    fn advance(&mut self) -> PyResult<Token> {
        let current = self.token;
        self.token = self.lexer.next().map_err(|e| self.ctx.lex_error(self.lexer.t, e))?;
        Ok(current)
    }

    fn expect(&mut self, kind: Kind) -> PyResult<Token> {
        if self.token.kind != kind {
            let message = format!("Expected {}, got {}", kind_name(kind), kind_name(self.token.kind));
            return Err(self.ctx.parser_error(self.lexer.t, &self.token, &message));
        }
        self.advance()
    }

    /// The token's text as a Python str (escapes removed like the tokenizer's `\\(.)` substitution).
    fn atom_str(&self, token: &Token) -> PyResult<Bound<'py, PyAny>> {
        let t = self.lexer.t;
        if !token.escaped {
            return new_str(self.ctx.py, &t[token.start..token.end]);
        }
        let mut out: Vec<u32> = Vec::with_capacity(token.end - token.start);
        let mut i = token.start;
        while i < token.end {
            let c = t[i].cp();
            if c == BACKSLASH && i + 1 < token.end {
                out.push(t[i + 1].cp());
                i += 2;
            } else {
                out.push(c);
                i += 1;
            }
        }
        new_str(self.ctx.py, &out)
    }

    fn key_str(&self, token: &Token) -> PyResult<Bound<'py, PyAny>> {
        self.atom_str(token)
    }

    /// `parse_scalar`: yes/no -> bool, number forms -> int / float, everything else stays a str.
    fn scalar(&mut self, token: &Token) -> PyResult<Bound<'py, PyAny>> {
        let py = self.ctx.py;
        let t = self.lexer.t;
        let units = &t[token.start..token.end];
        let ascii = !token.escaped && units.iter().all(|u| u.cp() < 0x80);
        if !ascii {
            let text = self.atom_str(token)?;
            return self.ctx.parse_scalar.call1((text,));
        }
        self.scratch.clear();
        self.scratch.extend(units.iter().map(|u| u.cp() as u8));
        let bytes: &[u8] = &self.scratch;
        if bytes.eq_ignore_ascii_case(b"yes") {
            return Ok(PyBool::new(py, true).to_owned().into_any());
        }
        if bytes.eq_ignore_ascii_case(b"no") {
            return Ok(PyBool::new(py, false).to_owned().into_any());
        }
        let has_marker = bytes.iter().any(|&b| b == b'.' || b == b'e' || b == b'E');
        let has_digit = bytes.iter().any(|b| b.is_ascii_digit());
        if has_marker {
            if is_plain_float(bytes) {
                // SAFETY: ASCII bytes are valid UTF-8.
                let text = unsafe { std::str::from_utf8_unchecked(bytes) };
                if let Ok(value) = text.parse::<f64>() {
                    return Ok(value.into_pyobject(py)?.into_any());
                }
            }
            let text = new_str(py, units)?;
            if has_digit {
                if let Ok(value) = self.ctx.py_float.call1((&text,)) {
                    return Ok(value);
                }
            }
            return Ok(text);
        }
        if is_plain_int(bytes) && bytes.len() <= 18 {
            let text = unsafe { std::str::from_utf8_unchecked(bytes) };
            if let Ok(value) = text.parse::<i64>() {
                return Ok(value.into_pyobject(py)?.into_any());
            }
        }
        let text = new_str(py, units)?;
        if has_digit {
            if let Ok(value) = self.ctx.py_int.call1((&text,)) {
                return Ok(value);
            }
        }
        Ok(text)
    }

    fn parse_value(&mut self) -> PyResult<Bound<'py, PyAny>> {
        if self.token.kind == Kind::LBrace {
            return self.parse_list();
        }
        let atom = self.expect(Kind::Atom)?;
        self.scalar(&atom)
    }

    fn parse_list(&mut self) -> PyResult<Bound<'py, PyAny>> {
        let py = self.ctx.py;
        self.expect(Kind::LBrace)?;
        let entries = PyList::empty(py);
        let items = PyList::empty(py);
        loop {
            match self.token.kind {
                Kind::RBrace => break,
                Kind::Eof => {
                    return Err(self.ctx.parser_error(
                        self.lexer.t,
                        &self.token,
                        "Unexpected end of file inside block",
                    ))
                }
                Kind::LBrace => {
                    items.append(self.parse_list()?)?;
                    continue;
                }
                _ => {}
            }
            let atom = self.expect(Kind::Atom)?;
            if self.token.kind == Kind::Op {
                let op = self.advance()?;
                let key = self.key_str(&atom)?;
                let value = self.parse_value()?;
                let op_str = &self.ctx.ops[op.op as usize];
                entries.append(self.ctx.make_entry(key, op_str, value)?)?;
            } else {
                items.append(self.scalar(&atom)?)?;
            }
        }
        self.expect(Kind::RBrace)?;
        self.ctx.make_list(entries, items)
    }
}

fn parse_units<'py, T: Unit>(ctx: &Ctx<'py>, t: &[T]) -> PyResult<Bound<'py, PyAny>> {
    let mut lexer = Lexer { t, pos: 0 };
    let first = lexer.next().map_err(|e| ctx.lex_error(t, e))?;
    let mut parser = Parser { ctx, lexer, token: first, scratch: Vec::with_capacity(64) };
    let value = parser.parse_value()?;
    if parser.token.kind != Kind::Eof {
        return Err(ctx.parser_error(t, &parser.token, "Expected EOF after value"));
    }
    Ok(value)
}

/// `parse_value_text(text, path, source_locations=False)`. The garbage collector is paused while the
/// (acyclic) object tree is built and restored afterwards.
#[pyfunction]
#[pyo3(signature = (text, path=None))]
fn parse_value_text<'py>(text: &Bound<'py, PyString>, path: Option<String>) -> PyResult<Bound<'py, PyAny>> {
    let py = text.py();
    let ctx = Ctx::new(py, path)?;
    let gc = py.import("gc")?;
    let was_enabled: bool = gc.call_method0("isenabled")?.extract()?;
    if was_enabled {
        gc.call_method0("disable")?;
    }
    let result = with_units!(text, units => parse_units(&ctx, units));
    if was_enabled {
        gc.call_method0("enable")?;
    }
    result
}

fn is_plain_int(bytes: &[u8]) -> bool {
    let digits = match bytes.first() {
        Some(b'+') | Some(b'-') => &bytes[1..],
        _ => bytes,
    };
    !digits.is_empty() && digits.iter().all(|b| b.is_ascii_digit())
}

/// `[+-]?(digits[.digits?] | .digits)([eE][+-]?digits)?` - the forms Rust and Python parse identically.
fn is_plain_float(bytes: &[u8]) -> bool {
    let mut i = 0;
    let n = bytes.len();
    if i < n && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let int_start = i;
    while i < n && bytes[i].is_ascii_digit() {
        i += 1;
    }
    let int_digits = i - int_start;
    let mut frac_digits = 0;
    if i < n && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        frac_digits = i - frac_start;
    }
    if int_digits == 0 && frac_digits == 0 {
        return false;
    }
    if i < n && (bytes[i] == b'e' || bytes[i] == b'E') {
        i += 1;
        if i < n && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return false;
        }
    }
    i == n
}

#[pymodule]
fn eu5gameparser_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(extract_top_level_sections, m)?)?;
    m.add_function(wrap_pyfunction!(matching_brace, m)?)?;
    m.add_function(wrap_pyfunction!(parse_value_text, m)?)?;
    Ok(())
}
