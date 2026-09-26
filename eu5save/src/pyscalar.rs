//! Python value semantics the savegame tables depend on, mirrored exactly:
//! `clausewitz.parser.parse_scalar`, `int(str)`, `float(str)`, `str(float)` (repr) and the exporter's
//! `_to_int` / `_to_float` / `_scalar_string` / `_to_bool` conversions.

use std::borrow::Cow;

/// A parsed scalar as `parse_scalar` returns it.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar<'a> {
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(Cow<'a, str>),
}

/// Python `str.isspace()` for one character.
#[inline]
pub fn is_py_space_char(c: char) -> bool {
    matches!(
        c as u32,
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

/// Byte length of the Python whitespace character starting at `bytes[i]` (UTF-8), or 0.
#[inline(always)]
pub fn py_space_len(bytes: &[u8], i: usize) -> usize {
    let b = bytes[i];
    if b < 0x80 {
        return matches!(b, 0x09..=0x0d | 0x1c..=0x20) as usize;
    }
    let at = |k: usize| bytes.get(i + k).copied().unwrap_or(0);
    match b {
        0xc2 if matches!(at(1), 0x85 | 0xa0) => 2,
        0xe1 if at(1) == 0x9a && at(2) == 0x80 => 3,
        0xe2 if at(1) == 0x80 && matches!(at(2), 0x80..=0x8a | 0xa8 | 0xa9 | 0xaf) => 3,
        0xe2 if at(1) == 0x81 && at(2) == 0x9f => 3,
        0xe3 if at(1) == 0x80 && at(2) == 0x80 => 3,
        _ => 0,
    }
}

fn py_strip(s: &str) -> &str {
    s.trim_matches(is_py_space_char)
}

/// Digits with single underscores between them (PEP 515), ASCII only.
fn clean_digits(s: &str, out: &mut String) -> bool {
    if s.is_empty() {
        return false;
    }
    let bytes = s.as_bytes();
    if bytes[0] == b'_' || bytes[bytes.len() - 1] == b'_' {
        return false;
    }
    let mut previous_underscore = false;
    for &b in bytes {
        if b == b'_' {
            if previous_underscore {
                return false;
            }
            previous_underscore = true;
            continue;
        }
        if !b.is_ascii_digit() {
            return false;
        }
        previous_underscore = false;
        out.push(b as char);
    }
    true
}

/// Python `int(s)` for base 10 strings; `None` where Python raises ValueError (or the value exceeds i64).
pub fn py_int(s: &str) -> Option<i64> {
    let s = py_strip(s);
    let (negative, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let mut cleaned = String::with_capacity(digits.len() + 1);
    if negative {
        cleaned.push('-');
    }
    if !clean_digits(digits, &mut cleaned) {
        return None;
    }
    cleaned.parse::<i64>().ok()
}

/// Python `float(s)`; `None` where Python raises ValueError.
pub fn py_float(s: &str) -> Option<f64> {
    let s = py_strip(s);
    let (sign, body) = match s.as_bytes().first() {
        Some(b'-') => (-1.0, &s[1..]),
        Some(b'+') => (1.0, &s[1..]),
        _ => (1.0, s),
    };
    let lowered = body.to_ascii_lowercase();
    match lowered.as_str() {
        "inf" | "infinity" => return Some(sign * f64::INFINITY),
        "nan" => return Some(f64::NAN.copysign(sign)),
        _ => {}
    }
    // mantissa [. fraction] [e exponent], every digit group may carry PEP 515 underscores
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], Some(&body[at + 1..])),
        None => (body, None),
    };
    let mut cleaned = String::with_capacity(body.len() + 2);
    if sign < 0.0 {
        cleaned.push('-');
    }
    let (int_part, frac_part) = match mantissa.find('.') {
        Some(at) => (&mantissa[..at], Some(&mantissa[at + 1..])),
        None => (mantissa, None),
    };
    let int_ok = int_part.is_empty() || clean_digits(int_part, &mut cleaned);
    if !int_ok {
        return None;
    }
    if let Some(frac) = frac_part {
        cleaned.push('.');
        if !(frac.is_empty() || clean_digits(frac, &mut cleaned)) {
            return None;
        }
        if int_part.is_empty() && frac.is_empty() {
            return None;
        }
    } else if int_part.is_empty() {
        return None;
    }
    if let Some(exp) = exponent {
        cleaned.push('e');
        let (exp_sign, exp_digits) = match exp.as_bytes().first() {
            Some(b'-') => ("-", &exp[1..]),
            Some(b'+') => ("", &exp[1..]),
            _ => ("", exp),
        };
        cleaned.push_str(exp_sign);
        if !clean_digits(exp_digits, &mut cleaned) {
            return None;
        }
    }
    cleaned.parse::<f64>().ok()
}

/// `clausewitz.parser.parse_scalar`.
pub fn parse_scalar(s: Cow<'_, str>) -> Scalar<'_> {
    if s.eq_ignore_ascii_case("yes") {
        return Scalar::Bool(true);
    }
    if s.eq_ignore_ascii_case("no") {
        return Scalar::Bool(false);
    }
    if s.contains(['.', 'e', 'E']) {
        return match py_float(&s) {
            Some(value) => Scalar::Float(value),
            None => Scalar::Str(s),
        };
    }
    match py_int(&s) {
        Some(value) => Scalar::Int(value),
        None => Scalar::Str(s),
    }
}

/// Python `repr(float)` (== `str(float)`).
pub fn py_float_repr(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    // Rust's `{:e}` prints the shortest round-trip digits, like Python's repr.
    let sci = format!("{:e}", x);
    let (mantissa, exp) = sci.split_once('e').expect("LowerExp always has an exponent");
    let exp: i32 = exp.parse().expect("exponent is an integer");
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if (-4..16).contains(&exp) {
        let point = exp + 1; // digits before the decimal point
        if point <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-point) as usize));
            out.push_str(&digits);
        } else if (point as usize) >= digits.len() {
            out.push_str(&digits);
            out.extend(std::iter::repeat_n('0', point as usize - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..point as usize]);
            out.push('.');
            out.push_str(&digits[point as usize..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.abs()));
    }
    out
}

impl Scalar<'_> {
    /// `_to_int` (`int(value)`; floats truncate, bools are 0/1).
    pub fn to_int(&self) -> Option<i64> {
        match self {
            Scalar::Bool(b) => Some(*b as i64),
            Scalar::Int(i) => Some(*i),
            Scalar::Float(f) => {
                if f.is_finite() && f.abs() < 9.2e18 {
                    Some(f.trunc() as i64)
                } else {
                    None
                }
            }
            Scalar::Str(s) => py_int(s),
        }
    }

    /// `_to_float`.
    pub fn to_float(&self) -> Option<f64> {
        match self {
            Scalar::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            Scalar::Int(i) => Some(*i as f64),
            Scalar::Float(f) => Some(*f),
            Scalar::Str(s) => py_float(s),
        }
    }

    /// `_scalar_string` (bools as yes/no).
    pub fn to_scalar_string(&self) -> String {
        match self {
            Scalar::Bool(b) => (if *b { "yes" } else { "no" }).into(),
            Scalar::Int(i) => i.to_string(),
            Scalar::Float(f) => py_float_repr(*f),
            Scalar::Str(s) => s.to_string(),
        }
    }

    /// Python `str(value)` (bools as True/False).
    pub fn to_py_str(&self) -> String {
        match self {
            Scalar::Bool(b) => (if *b { "True" } else { "False" }).into(),
            other => other.to_scalar_string(),
        }
    }

    /// `_to_bool`.
    pub fn to_bool(&self) -> Option<bool> {
        match self {
            Scalar::Bool(b) => Some(*b),
            Scalar::Str(s) => {
                if s.to_lowercase() == "yes" {
                    Some(true)
                } else if s.to_lowercase() == "no" {
                    Some(false)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

/// Python `sum(floats)` (CPython >= 3.12): starts at int 0, then Neumaier-compensated float summation,
/// the compensation added at the end when it is non-zero and finite.
pub fn py_sum(values: impl IntoIterator<Item = f64>) -> f64 {
    let mut iter = values.into_iter();
    let Some(first) = iter.next() else {
        return 0.0;
    };
    let mut result = 0.0 + first; // int 0 + float
    let mut compensation = 0.0f64;
    for x in iter {
        let t = result + x;
        if result.abs() >= x.abs() {
            compensation += (result - t) + x;
        } else {
            compensation += (x - t) + result;
        }
        result = t;
    }
    if compensation != 0.0 && compensation.is_finite() {
        result += compensation;
    }
    result
}

/// `value or 0.0` for an optional float (0.0, -0.0 and None become 0.0; NaN stays).
#[inline]
pub fn or_zero(value: Option<f64>) -> f64 {
    match value {
        Some(v) if v != 0.0 => v,
        _ => 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalars_follow_python() {
        let s = |x: &'static str| parse_scalar(Cow::Borrowed(x));
        assert_eq!(s("yes"), Scalar::Bool(true));
        assert_eq!(s("NO"), Scalar::Bool(false));
        assert_eq!(s("12"), Scalar::Int(12));
        assert_eq!(s("007"), Scalar::Int(7));
        assert_eq!(s("1_000"), Scalar::Int(1000));
        assert_eq!(s("-3"), Scalar::Int(-3));
        assert_eq!(s("1.5"), Scalar::Float(1.5));
        assert_eq!(s("1e5"), Scalar::Float(100000.0));
        assert_eq!(s("1337.4.1"), Scalar::Str(Cow::Borrowed("1337.4.1")));
        assert_eq!(s("inf"), Scalar::Str(Cow::Borrowed("inf")));
        assert_eq!(s("abc"), Scalar::Str(Cow::Borrowed("abc")));
        assert_eq!(s("age_1"), Scalar::Str(Cow::Borrowed("age_1")));
        assert_eq!(s("1__0"), Scalar::Str(Cow::Borrowed("1__0")));
        assert_eq!(s("."), Scalar::Str(Cow::Borrowed(".")));
        assert_eq!(s("1."), Scalar::Float(1.0));
        assert_eq!(s(".5"), Scalar::Float(0.5));
        assert_eq!(py_float("inf"), Some(f64::INFINITY));
        assert_eq!(py_float(" -Infinity "), Some(f64::NEG_INFINITY));
        assert_eq!(py_float("1_0.5_0"), Some(10.5));
        assert_eq!(py_float("e5"), None);
        assert_eq!(py_int(" 12 "), Some(12));
        assert_eq!(py_int("+_1"), None);
    }

    #[test]
    fn repr_follows_python() {
        for (x, want) in [
            (100.0, "100.0"),
            (0.1, "0.1"),
            (1.5, "1.5"),
            (1e16, "1e+16"),
            (1e15, "1000000000000000.0"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (-2.5e-7, "-2.5e-07"),
            (123456789.123, "123456789.123"),
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.2345e20, "1.2345e+20"),
        ] {
            assert_eq!(py_float_repr(x), want, "{x}");
        }
    }
}
