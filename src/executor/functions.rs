//! OpenTofu's built-in functions beyond the core set in `eval.rs`, and the argument conversions
//! both share.
//!
//! Each function follows OpenTofu 1.11.5 (cty's stdlib and OpenTofu's own `lang/funcs`): the
//! same value, or an error where OpenTofu errors. What oxid cannot reproduce exactly raises
//! [`Unsupported`], which `try` and `can` do not catch. Unknown arguments never reach these
//! functions: the evaluator returns unknown for them. tests/functions_test.rs compares every
//! function with values captured from `tofu console` (tests/fixtures/functions/corpus.json).

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine as _;
use chrono::{DateTime, Datelike, FixedOffset, TimeZone, Timelike, Utc};
use num_bigint_dig::BigInt;
use num_traits::{One, Zero};
use serde_json::Value as Json;
use sha2::Digest as _;
use unicode_segmentation::UnicodeSegmentation;

use super::eval::{type_name, Unsupported};
use super::number::{self, Dec};
use super::unknown::unknown;

fn unsupported(msg: impl Into<String>) -> anyhow::Error {
    Unsupported(msg.into()).into()
}

// ─── Environment ────────────────────────────────────────────────────────────

/// The phase of a run: `timestamp()`, `uuid()` and `bcrypt()` are unknown during plan and known
/// at apply, as in OpenTofu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Plan,
    Apply,
}

/// What functions need from the run. The default has no phase and no plan timestamp: the
/// functions that depend on them refuse to evaluate until the engine supplies them.
#[derive(Debug, Default)]
pub struct FnEnv {
    /// `plantimestamp()`: when the plan started (kept in a saved plan for apply).
    pub plan_timestamp: Option<DateTime<Utc>>,
    pub phase: Option<Phase>,
}

impl FnEnv {
    pub fn new(phase: Phase, plan_timestamp: DateTime<Utc>) -> Self {
        Self {
            plan_timestamp: Some(plan_timestamp),
            phase: Some(phase),
        }
    }

    fn phase(&self, name: &str) -> Result<Phase> {
        self.phase.ok_or_else(|| {
            unsupported(format!(
                "{name}() needs the plan/apply phase, which this evaluation does not have"
            ))
        })
    }
}

/// Functions implemented here.
pub const NAMES: &[&str] = &[
    "abs",
    "abspath",
    "base64decode",
    "base64encode",
    "base64gunzip",
    "base64gzip",
    "base64sha256",
    "base64sha512",
    "basename",
    "bcrypt",
    "ceil",
    "chomp",
    "chunklist",
    "cidrcontains",
    "cidrhost",
    "cidrnetmask",
    "cidrsubnet",
    "cidrsubnets",
    "coalescelist",
    "csvdecode",
    "dirname",
    "ephemeralasnull",
    "file",
    "filebase64",
    "filebase64sha256",
    "filebase64sha512",
    "fileexists",
    "filemd5",
    "fileset",
    "filesha1",
    "filesha256",
    "filesha512",
    "floor",
    "format",
    "formatdate",
    "formatlist",
    "indent",
    "index",
    "issensitive",
    "log",
    "matchkeys",
    "md5",
    "parseint",
    "pathexpand",
    "plantimestamp",
    "pow",
    "range",
    "rsadecrypt",
    "setintersection",
    "setproduct",
    "setsubtract",
    "setunion",
    "sha1",
    "sha256",
    "sha512",
    "signum",
    "sort",
    "strrev",
    "templatefile",
    "templatestring",
    "textdecodebase64",
    "textencodebase64",
    "timeadd",
    "timecmp",
    "timestamp",
    "title",
    "transpose",
    "trimprefix",
    "trimsuffix",
    "urldecode",
    "urlencode",
    "uuid",
    "uuidv5",
    "yamldecode",
    "yamlencode",
];

pub fn is_function(name: &str) -> bool {
    NAMES.contains(&name)
}

// ─── Argument conversion (cty's, for typed parameters) ──────────────────────

fn not_null<'a>(v: &'a Json, what: &str) -> Result<&'a Json> {
    match v {
        Json::Null => bail!("invalid value for \"{what}\": argument must not be null"),
        v => Ok(v),
    }
}

/// A `string` parameter: strings, and numbers and bools converted as cty converts them.
pub(crate) fn str_arg(v: &Json, what: &str) -> Result<String> {
    match not_null(v, what)? {
        Json::String(s) => Ok(s.clone()),
        Json::Number(n) => number::to_text(n),
        Json::Bool(b) => Ok(b.to_string()),
        other => bail!(
            "invalid value for \"{what}\": string required, but have {}",
            type_name(other)
        ),
    }
}

/// A `number` parameter: numbers, and strings that are decimal numbers.
pub(crate) fn num_arg(v: &Json, what: &str) -> Result<serde_json::Number> {
    match not_null(v, what)? {
        Json::Number(n) => Ok(n.clone()),
        Json::String(s) => match number::parse_text(s)? {
            Some(d) => match d.to_json()? {
                Json::Number(n) => Ok(n),
                _ => bail!("invalid value for \"{what}\": a number is required"),
            },
            None => bail!("invalid value for \"{what}\": a number is required"),
        },
        _ => bail!("invalid value for \"{what}\": a number is required"),
    }
}

/// An exact `number` parameter.
pub(crate) fn dec_arg(v: &Json, what: &str) -> Result<Dec> {
    number::exact(&num_arg(v, what)?)
}

/// A whole-number parameter, as gocty converts to a Go `int`.
pub(crate) fn int_arg(v: &Json, what: &str) -> Result<i64> {
    let d = dec_arg(v, what)?;
    use num_traits::ToPrimitive;
    match d.is_int().then(|| d.trunc().to_i64()).flatten() {
        Some(i) => Ok(i),
        None => bail!(
            "invalid value for \"{what}\": value must be a whole number, between \
             -9223372036854775808 and 9223372036854775807"
        ),
    }
}

/// A whole number of any size (gocty to `*big.Int`), as far as oxid holds it.
fn big_int_arg(v: &Json, what: &str) -> Result<i128> {
    let d = dec_arg(v, what)?;
    if !d.is_int() {
        bail!("value must be a whole number");
    }
    use num_traits::ToPrimitive;
    d.trunc()
        .to_i128()
        .ok_or_else(|| unsupported(format!("{what}: numbers past 128 bits are not supported")))
}

pub(crate) fn bool_arg(v: &Json, what: &str) -> Result<bool> {
    match not_null(v, what)? {
        Json::Bool(b) => Ok(*b),
        Json::String(s) if s == "true" || s == "1" => Ok(true),
        Json::String(s) if s == "false" || s == "0" => Ok(false),
        _ => bail!("invalid value for \"{what}\": bool required"),
    }
}

/// A list, set or tuple parameter.
pub(crate) fn list_arg<'a>(v: &'a Json, what: &str) -> Result<&'a Vec<Json>> {
    match not_null(v, what)? {
        Json::Array(a) => Ok(a),
        other => bail!(
            "invalid value for \"{what}\": list required, but have {}",
            type_name(other)
        ),
    }
}

fn arity(name: &str, a: &[Json], n: usize) -> Result<()> {
    if a.len() != n {
        bail!("{name}() expects {n} argument(s), got {}", a.len());
    }
    Ok(())
}

fn string(s: impl Into<String>) -> Json {
    Json::String(s.into())
}

fn int(i: i64) -> Json {
    Json::from(i)
}

// ─── Text ───────────────────────────────────────────────────────────────────

/// Go's `unicode.ToUpper` / `ToLower`: one character for one (Rust's full mappings would turn
/// `ß` into `SS`).
pub(crate) fn simple_case(s: &str, upper: bool) -> Result<String> {
    check_unicode15(s)?;
    Ok(s.chars()
        .map(|c| {
            if !upper && c == '\u{130}' {
                return 'i';
            }
            if upper {
                if let Some(u) = greek_iota_upper(c) {
                    return u;
                }
            }
            let mut it: Vec<char> = match upper {
                true => c.to_uppercase().collect(),
                false => c.to_lowercase().collect(),
            };
            match it.len() {
                1 => it.pop().unwrap_or(c),
                _ => c,
            }
        })
        .collect())
}

/// The simple upper (and title) case of the Greek letters with a subscript iota, whose full
/// mapping Rust gives as two letters.
fn greek_iota_upper(c: char) -> Option<char> {
    match c {
        '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => {
            char::from_u32(c as u32 + 8)
        }
        '\u{1FB3}' => Some('\u{1FBC}'),
        '\u{1FC3}' => Some('\u{1FCC}'),
        '\u{1FF3}' => Some('\u{1FFC}'),
        _ => None,
    }
}

/// Go's `strings.Title`.
fn title(s: &str) -> Result<String> {
    check_unicode15(s)?;
    let separator = |r: char| match r {
        '0'..='9' | 'a'..='z' | 'A'..='Z' | '_' => false,
        r if r.is_ascii() => true,
        r => r.is_whitespace(),
    };
    let mut prev = ' ';
    Ok(s.chars()
        .map(|r| {
            let out = if separator(prev) { title_char(r) } else { r };
            prev = r;
            out
        })
        .collect())
}

/// `unicode.ToTitle` of one character.
fn title_char(c: char) -> char {
    match c {
        'Ǆ' | 'ǅ' | 'ǆ' => 'ǅ',
        'Ǉ' | 'ǈ' | 'ǉ' => 'ǈ',
        'Ǌ' | 'ǋ' | 'ǌ' => 'ǋ',
        'Ǳ' | 'ǲ' | 'ǳ' => 'ǲ',
        // Georgian letters are their own title case.
        '\u{10D0}'..='\u{10FA}' | '\u{10FD}'..='\u{10FF}' => c,
        c if greek_iota_upper(c).is_some() => greek_iota_upper(c).unwrap_or(c),
        c => {
            let up: Vec<char> = c.to_uppercase().collect();
            match up.as_slice() {
                [u] => *u,
                _ => c,
            }
        }
    }
}

/// Grapheme clusters as cty splits them (Unicode 15.0). Unicode 15.1 joined Indic conjuncts
/// (a consonant, a virama, a consonant) into one cluster, which this library does and cty
/// does not: text holding a virama is refused.
pub(crate) fn graphemes(s: &str) -> Result<Vec<&str>> {
    const VIRAMAS: [char; 6] = [
        '\u{94D}', '\u{9CD}', '\u{ACD}', '\u{B4D}', '\u{C4D}', '\u{D4D}',
    ];
    check_unicode15(s)?;
    if s.contains(VIRAMAS) {
        return Err(unsupported(
            "grapheme clusters of text with an Indic virama are not supported",
        ));
    }
    Ok(s.graphemes(true).collect())
}

pub(crate) fn grapheme_count(s: &str) -> Result<usize> {
    Ok(graphemes(s)?.len())
}

/// cty's `substr`, in grapheme clusters.
pub(crate) fn substr(s: &str, offset: i64, length: i64) -> Result<String> {
    let g = graphemes(s)?;
    let total = g.len() as i64;
    let mut offset = offset;
    if offset < 0 {
        offset += total;
    } else if length == 0 {
        return Ok(String::new());
    }
    // cty walks `offset` clusters from the start (past the end: empty); a negative offset still
    // before the start begins at the start.
    let start = match offset {
        o if o > total => return Ok(String::new()),
        o if o > 0 => o as usize,
        _ => 0,
    };
    let rest = &g[start..];
    // cty's loop stops after `length` clusters, so a zero length (reached only with a negative
    // offset) never stops it: the rest of the string.
    let take = match length {
        l if l <= 0 => rest.len(),
        l => (l as usize).min(rest.len()),
    };
    Ok(rest[..take].concat())
}

/// Go's `url.QueryEscape`.
fn query_escape(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Go's `url.QueryUnescape`.
fn query_unescape(s: &str) -> Result<String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b
                    .get(i + 1..i + 3)
                    .filter(|h| h.iter().all(u8::is_ascii_hexdigit));
                let Some(h) = hex else {
                    let end = (i + 3).min(b.len());
                    bail!(
                        "invalid URL escape {:?}",
                        String::from_utf8_lossy(&b[i..end])
                    );
                };
                out.push(u8::from_str_radix(std::str::from_utf8(h)?, 16)?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    utf8(out)
}

/// Go's `strings.Repeat`-based `indent`.
fn indent(spaces: i64, s: &str) -> Result<String> {
    if spaces < 0 {
        bail!("strings: negative Repeat count");
    }
    if spaces == i64::MAX {
        bail!("strings: Repeat output length overflow");
    }
    let lines = s.matches('\n').count() as u64;
    if lines == 0 {
        return Ok(s.to_string());
    }
    if (spaces as u64).saturating_mul(lines) > 1 << 30 {
        return Err(unsupported("indent: a result over 1 GiB is not supported"));
    }
    Ok(s.replace('\n', &format!("\n{}", " ".repeat(spaces as usize))))
}

/// cty's `chomp`: every trailing `\r\n`, `\r` and `\n`.
fn chomp(s: &str) -> String {
    s.trim_end_matches(['\r', '\n']).to_string()
}

// ─── JSON ───────────────────────────────────────────────────────────────────

/// `jsonencode`, as cty writes JSON: keys sorted, `<`, `>`, `&`, U+2028 and U+2029 escaped (as
/// Go's encoder does), numbers in plain decimal.
pub(crate) fn json_text(v: &Json) -> Result<String> {
    let mut out = String::new();
    write_json(v, &mut out)?;
    Ok(out)
}

fn write_json(v: &Json, out: &mut String) -> Result<()> {
    match v {
        Json::Null => out.push_str("null"),
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Number(n) => out.push_str(&number::to_text(n)?),
        Json::String(s) => write_json_string(s, out),
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out)?;
            }
            out.push(']');
        }
        Json::Object(m) => {
            out.push('{');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_string(k, out);
                out.push(':');
                write_json(&m[k], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", c as u32))
            }
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

// ─── format ─────────────────────────────────────────────────────────────────

#[derive(Default)]
struct Verb {
    arg: usize,
    sharp: bool,
    zero: bool,
    minus: bool,
    plus: bool,
    space: bool,
    width: Option<usize>,
    prec: Option<usize>,
    mode: char,
}

/// cty's `format`: Go-style verbs, strings measured in grapheme clusters.
pub(crate) fn format(fmt: &str, args: &[Json]) -> Result<String> {
    let b = fmt.as_bytes();
    let mut out = String::new();
    let mut next = 1usize;
    let mut highest = 0usize;
    let mut i = 0;
    let digits = |i: &mut usize| -> usize {
        let s = *i;
        while *i < b.len() && b[*i].is_ascii_digit() {
            *i += 1;
        }
        fmt[s..*i]
            .parse()
            .unwrap_or(if s == *i { 0 } else { usize::MAX })
    };
    while i < b.len() {
        if b[i] != b'%' {
            let c = fmt[i..].chars().next().unwrap_or_default();
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        let start = i;
        i += 1;
        if i < b.len() && b[i] == b'%' {
            out.push('%');
            i += 1;
            continue;
        }
        let mut v = Verb {
            arg: next,
            ..Verb::default()
        };
        while i < b.len() {
            match b[i] {
                b'0' => v.zero = true,
                b'#' => v.sharp = true,
                b'-' => v.minus = true,
                b'+' => v.plus = true,
                b' ' => v.space = true,
                _ => break,
            }
            i += 1;
        }
        if i < b.len() && (b'1'..=b'9').contains(&b[i]) {
            v.width = Some(digits(&mut i));
        }
        if i < b.len() && b[i] == b'.' {
            i += 1;
            v.prec = Some(digits(&mut i));
        }
        if i < b.len() && b[i] == b'[' {
            i += 1;
            if i < b.len() && (b'1'..=b'9').contains(&b[i]) {
                // cty accumulates the index in a Go int, which wraps.
                let mut n: i64 = 0;
                while i < b.len() && b[i].is_ascii_digit() {
                    n = n.wrapping_mul(10).wrapping_add(i64::from(b[i] - b'0'));
                    i += 1;
                }
                if n < 1 {
                    return Err(unsupported(
                        "format: an argument index that wraps past Go's int range",
                    ));
                }
                v.arg = n as usize;
            } else if i < b.len() {
                return Err(bad_char(fmt, i));
            }
            if i < b.len() && b[i] != b']' {
                return Err(bad_char(fmt, i));
            }
            i += 1;
        }
        if i >= b.len() {
            bail!("invalid format string starting at offset {}", b.len());
        }
        if !b[i].is_ascii_alphabetic() {
            return Err(bad_char(fmt, i));
        }
        v.mode = b[i] as char;
        let full = &fmt[start..=i];
        i += 1;
        highest = highest.max(v.arg);
        format_verb(&v, full, start, args, &mut out)?;
        next = v.arg + 1;
    }
    if highest < args.len() {
        if highest == 0 {
            bail!("too many arguments; no verbs in format string");
        }
        bail!("too many arguments; only {highest} used by format string");
    }
    Ok(out)
}

fn bad_char(fmt: &str, i: usize) -> anyhow::Error {
    let c = fmt[i..].chars().next().unwrap_or_default();
    anyhow!("unrecognized format character {c:?} at offset {i}")
}

fn format_verb(v: &Verb, full: &str, at: usize, args: &[Json], out: &mut String) -> Result<()> {
    let Some(arg) = args.get(v.arg - 1) else {
        bail!(
            "not enough arguments for {full:?} at {at}: need index {} but have {} total",
            v.arg,
            args.len()
        );
    };
    if v.mode != 'v' && arg.is_null() {
        bail!("unsupported value for {full:?} at {at}: null value cannot be formatted");
    }
    let what = format!("{full:?} at {at}");
    // Go's fmt gives up on widths and precisions past 1e6 (`%!(NOVERB)`); cty pads strings
    // with whatever it parsed.
    if v.width.is_some_and(|w| w > 1_000_000) || v.prec.is_some_and(|p| p > 1_000_000) {
        return Err(unsupported(format!(
            "format: {what}: a width or precision past 1000000 is not supported"
        )));
    }
    match v.mode {
        'v' => {
            let text = match arg {
                Json::String(s) if !v.sharp => s.clone(),
                Json::Number(n) if !v.sharp => {
                    let d = number::exact(n)?;
                    let t = float_text(&d.abs(), 'g', None)?;
                    match d.is_negative() {
                        true => format!("-{t}"),
                        false => t,
                    }
                }
                other => json_text(other)?,
            };
            out.push_str(&pad_width(v, &text)?);
        }
        't' => {
            let b = bool_arg(arg, &what)
                .map_err(|_| anyhow!("unsupported value for {what}: a bool is required"))?;
            out.push_str(if b { "true" } else { "false" });
        }
        'b' | 'd' | 'o' | 'x' | 'X' => {
            let d = format_number(arg, &what)?;
            if !d.is_int() {
                bail!("unsupported value for {what}: an integer is required");
            }
            if !dyadic(&d) {
                return Err(unsupported(format!(
                    "format: {what}: cty holds this integer only to 512 bits"
                )));
            }
            out.push_str(&go_int(v, &d.trunc()));
        }
        'e' | 'E' | 'f' | 'g' | 'G' => {
            let d = format_number(arg, &what)?;
            // Go's default precision is 6 for %e and %f, the shortest form for %g.
            let prec = v.prec.or(matches!(v.mode, 'e' | 'E' | 'f').then_some(6));
            let text = float_text(&d.abs(), v.mode.to_ascii_lowercase(), prec)?;
            let text = match v.mode {
                'E' | 'G' => text.to_uppercase(),
                _ => text,
            };
            out.push_str(&go_float(v, d.is_negative(), &text));
        }
        's' | 'q' => {
            let s = match arg {
                Json::String(s) => s.clone(),
                Json::Number(n) => number::to_text(n)?,
                Json::Bool(b) => b.to_string(),
                other => bail!(
                    "unsupported value for {what}: string required, but have {}",
                    type_name(other)
                ),
            };
            let s = match v.prec {
                Some(p) if p > 0 => graphemes(&s)?.into_iter().take(p).collect(),
                _ => s,
            };
            let s = match v.mode {
                'q' => json_text(&Json::String(s))?,
                _ => s,
            };
            out.push_str(&pad_width(v, &s)?);
        }
        m => bail!("unsupported format verb {m:?} in {full:?} at offset {at}"),
    }
    Ok(())
}

fn format_number(arg: &Json, what: &str) -> Result<Dec> {
    let n = num_arg(arg, what).map_err(|e| match e.downcast_ref::<Unsupported>() {
        Some(_) => e,
        None => anyhow!("unsupported value for {what}: a number is required"),
    })?;
    number::exact(&n)
}

fn pad_width(v: &Verb, s: &str) -> Result<String> {
    let Some(width) = v.width else {
        return Ok(s.to_string());
    };
    let len = grapheme_count(s)?;
    if len >= width {
        return Ok(s.to_string());
    }
    let pad = (if v.zero { "0" } else { " " }).repeat(width - len);
    Ok(match v.minus {
        true => format!("{s}{pad}"),
        false => format!("{pad}{s}"),
    })
}

/// Go's `fmt` of a `*big.Int` with `%b %d %o %x %X`.
fn go_int(v: &Verb, i: &num_bigint_dig::BigInt) -> String {
    use num_traits::Signed;
    let base = match v.mode {
        'b' => 2,
        'o' => 8,
        'x' | 'X' => 16,
        _ => 10,
    };
    let mut digits = i.abs().to_str_radix(base);
    if v.mode == 'X' {
        digits = digits.to_uppercase();
    }
    let sign = match () {
        _ if i.is_negative() => "-",
        _ if v.plus => "+",
        _ if v.space => " ",
        _ => "",
    };
    let prefix = match (v.sharp, v.mode) {
        (true, 'b') => "0b",
        (true, 'o') => "0",
        (true, 'x') => "0x",
        (true, 'X') => "0X",
        _ => "",
    };
    let mut zeros = 0;
    if let Some(p) = v.prec {
        if digits.len() < p {
            zeros = p - digits.len();
        } else if digits == "0" && p == 0 {
            return String::new();
        }
    }
    let (mut left, mut right) = (0, 0);
    let length = sign.len() + prefix.len() + zeros + digits.len();
    if let Some(w) = v.width.filter(|w| length < *w) {
        let d = w - length;
        if v.minus {
            right = d;
        } else if v.zero && v.prec.is_none() {
            zeros = d;
        } else {
            left = d;
        }
    }
    format!(
        "{}{sign}{prefix}{}{digits}{}",
        " ".repeat(left),
        "0".repeat(zeros),
        " ".repeat(right)
    )
}

/// Go's `fmt` padding of a `*big.Float` whose digits are `text`.
fn go_float(v: &Verb, negative: bool, text: &str) -> String {
    let sign = match () {
        _ if negative => "-",
        _ if v.plus => "+",
        _ if v.space => " ",
        _ => "",
    };
    let pad = v
        .width
        .filter(|w| *w > sign.len() + text.len())
        .map_or(0, |w| w - sign.len() - text.len());
    if v.zero {
        format!("{sign}{}{text}", "0".repeat(pad))
    } else if v.minus {
        format!("{sign}{text}{}", " ".repeat(pad))
    } else {
        format!("{}{sign}{text}", " ".repeat(pad))
    }
}

/// Whether `d` is a binary fraction: then cty holds it exactly, and a halfway case at a rounding
/// position is a true tie (rounded to even) rather than decided by digits past 512 bits.
fn dyadic(d: &Dec) -> bool {
    number::held_exactly(d)
}

/// Go's `big.Float.Text(mode, prec)` of a non-negative number for `e`, `f` and `g`; `prec: None`
/// is the shortest form.
fn float_text(d: &Dec, mode: char, prec: Option<usize>) -> Result<String> {
    let (mut mant, mut exp) = number::decimal_parts(&d.abs());
    let shortest = prec.is_none();
    let mut prec = prec.map_or(-1i64, |p| p as i64);
    if shortest {
        prec = match mode {
            'e' => mant.len() as i64 - 1,
            'f' => (mant.len() as i64 - exp).max(0),
            _ => mant.len() as i64,
        };
    } else {
        let n = match mode {
            'e' => 1 + prec,
            'f' => exp + prec,
            _ => {
                if prec == 0 {
                    prec = 1;
                }
                prec
            }
        };
        // cty holds a number that is not a binary fraction to 512 bits: past its decimal digits
        // come digits oxid does not have. They decide a halfway rounding and show past them.
        let exact = mant.is_empty() || dyadic(d);
        if n >= 0 && (n as usize) < mant.len() {
            let tie = mant[n as usize] == b'5' && n as usize + 1 == mant.len();
            if tie && !exact {
                return Err(unsupported(
                    "format: rounding this number here depends on digits oxid does not hold",
                ));
            }
            number::round_digits(&mut mant, &mut exp, n as usize, None);
        } else if n > 100 && !exact {
            return Err(unsupported(
                "format: this many digits of the number are not held by oxid",
            ));
        }
    }
    Ok(match mode {
        'e' => fmt_e(&mant, exp, prec),
        'f' => fmt_f(&mant, exp, prec),
        _ => {
            let mut eprec = prec;
            if eprec > mant.len() as i64 && mant.len() as i64 >= exp {
                eprec = mant.len() as i64;
            }
            if shortest {
                eprec = 6;
            }
            let e = exp - 1;
            if e < -4 || e >= eprec {
                let p = prec.min(mant.len() as i64);
                fmt_e(&mant, exp, p - 1)
            } else {
                let p = if prec > exp { mant.len() as i64 } else { prec };
                fmt_f(&mant, exp, (p - exp).max(0))
            }
        }
    })
}

fn fmt_e(mant: &[u8], exp: i64, prec: i64) -> String {
    let mut out = String::new();
    out.push(mant.first().map_or('0', |c| *c as char));
    if prec > 0 {
        out.push('.');
        let m = mant.len().min(prec as usize + 1);
        if m > 1 {
            out.push_str(std::str::from_utf8(&mant[1..m]).unwrap_or_default());
        }
        for _ in m.max(1)..=prec as usize {
            out.push('0');
        }
    }
    out.push('e');
    let x = if mant.is_empty() { 0 } else { exp - 1 };
    out.push(if x < 0 { '-' } else { '+' });
    out.push_str(&format!("{:02}", x.abs()));
    out
}

fn fmt_f(mant: &[u8], exp: i64, prec: i64) -> String {
    let at = |i: i64| -> char {
        match usize::try_from(i).ok().and_then(|i| mant.get(i)) {
            Some(c) => *c as char,
            None => '0',
        }
    };
    let mut out = String::new();
    if exp > 0 {
        for i in 0..exp {
            out.push(at(i));
        }
    } else {
        out.push('0');
    }
    if prec > 0 {
        out.push('.');
        for i in 0..prec {
            out.push(at(exp + i));
        }
    }
    out
}

/// cty's `formatlist`.
fn formatlist(fmt: &str, args: &[Json]) -> Result<Json> {
    if args.is_empty() {
        return Ok(Json::Array(vec![string(format(fmt, args)?)]));
    }
    let mut len: Option<(usize, usize)> = None;
    for (i, a) in args.iter().enumerate() {
        if let Json::Array(items) = a {
            match len {
                None => len = Some((items.len(), i)),
                Some((l, j)) if l != items.len() => bail!(
                    "argument {} has length {}, which is inconsistent with argument {} of \
                     length {}",
                    i + 1,
                    items.len(),
                    j + 1,
                    l
                ),
                _ => {}
            }
        }
    }
    let n = len.map_or(1, |(l, _)| l);
    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        let row: Vec<Json> = args
            .iter()
            .map(|a| match a {
                Json::Array(items) => items[k].clone(),
                other => other.clone(),
            })
            .collect();
        let s = format(fmt, &row).with_context(|| format!("error on format iteration {k}"))?;
        out.push(string(s));
    }
    Ok(Json::Array(out))
}

// ─── Sets ───────────────────────────────────────────────────────────────────

/// Refuses text holding a code point Unicode 15.0 does not assign: Go 1.24 (OpenTofu's) knows
/// Unicode 15.0, oxid's libraries a newer one, so case mapping, classes and clusters of such
/// text may differ.
pub(crate) fn check_unicode15(s: &str) -> Result<()> {
    match s
        .chars()
        .find(|&c| !c.is_ascii() && !super::unicode15::contains(super::unicode15::ASSIGNED, c))
    {
        Some(c) => Err(unsupported(format!(
            "text with U+{:04X}, which Unicode 15.0 (OpenTofu's) does not assign, is not supported",
            c as u32
        ))),
        None => Ok(()),
    }
}

/// Go's `strconv.Quote`.
fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32))
            }
            c if !c.is_ascii() && !super::unicode15::contains(super::unicode15::PRINTABLE, c) => {
                if (c as u32) < 0x10000 {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                } else {
                    out.push_str(&format!("\\U{:08x}", c as u32))
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// cty's set hash text of a value of type `ty` (lists `[..]`, tuples and objects `<..>` of
/// values, maps `{key:value;}`). Sets of other than strings, numbers and bools iterate in its
/// byte order.
fn set_hash(v: &Json, ty: &super::eval::Ty, out: &mut String) -> Result<()> {
    use super::eval::Ty;
    let ty = match ty {
        Ty::Null => super::eval::ty_of(v),
        t => t.clone(),
    };
    match (v, &ty) {
        (Json::Null, _) => out.push('~'),
        (Json::Bool(b), _) => out.push(if *b { 'T' } else { 'F' }),
        (Json::Number(n), _) => {
            let d = number::exact(n)?;
            let t = float_text(&d.abs(), 'g', Some(10))?;
            if d.is_negative() {
                out.push('-');
            }
            out.push_str(&t);
        }
        (Json::String(s), _) => {
            check_unicode15(s)?;
            out.push_str(&go_quote(s))
        }
        (Json::Array(items), Ty::List(e)) => {
            out.push('[');
            for i in items {
                set_hash(i, e, out)?;
                out.push(';');
            }
            out.push(']');
        }
        (Json::Array(items), _) => {
            let tys = match &ty {
                Ty::Tuple(ts) => ts.clone(),
                _ => Vec::new(),
            };
            out.push('<');
            for (k, i) in items.iter().enumerate() {
                set_hash(i, tys.get(k).unwrap_or(&Ty::Null), out)?;
                out.push(';');
            }
            out.push('>');
        }
        (Json::Object(m), Ty::Map(e)) => {
            out.push('{');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for k in keys {
                out.push_str(&go_quote(k));
                out.push(':');
                set_hash(&m[k], e, out)?;
                out.push(';');
            }
            out.push('}');
        }
        (Json::Object(m), _) => {
            let tys = match &ty {
                Ty::Obj(ts) => ts.clone(),
                _ => Default::default(),
            };
            out.push('<');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for k in keys {
                set_hash(&m[k], tys.get(k).unwrap_or(&Ty::Null), out)?;
                out.push(';');
            }
            out.push('>');
        }
    }
    Ok(())
}

/// The elements of a set in cty's order: duplicates dropped; strings, numbers and bools sorted;
/// others by their hash text; nulls last.
pub(crate) fn set_order(items: Vec<Json>, ty: Option<&super::eval::Ty>) -> Result<Vec<Json>> {
    let mut out: Vec<Json> = Vec::new();
    for i in items {
        if !out.iter().any(|o| super::eval::values_equal(o, &i)) {
            out.push(i);
        }
    }
    let (mut vals, nulls): (Vec<Json>, Vec<Json>) = out.into_iter().partition(|v| !v.is_null());
    if vals.iter().all(Json::is_string) {
        vals.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    } else if vals.iter().all(Json::is_boolean) {
        vals.sort_by_key(Json::as_bool);
    } else if vals.iter().all(Json::is_number) {
        vals.sort_by(|a, b| match (a, b) {
            (Json::Number(x), Json::Number(y)) => number::compare(x, y),
            _ => Ordering::Equal,
        });
    } else {
        // The set's element type: each tuple its own (setproduct), else the unified one.
        let unified = match ty {
            Some(t) => t.clone(),
            None => {
                super::eval::unify_types(&vals.iter().map(super::eval::ty_of).collect::<Vec<_>>())?
            }
        };
        let mut keyed = vals
            .into_iter()
            .map(|v| {
                let mut h = String::new();
                set_hash(&v, &unified, &mut h)?;
                Ok((h, v))
            })
            .collect::<Result<Vec<_>>>()?;
        keyed.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        vals = keyed.into_iter().map(|(_, v)| v).collect();
    }
    vals.extend(nulls);
    Ok(vals)
}

/// The arguments of a set function, unified to one element type as cty converts them.
fn set_args(name: &str, a: &[Json]) -> Result<Vec<Vec<Json>>> {
    let lists = a
        .iter()
        .map(|v| list_arg(v, "sets").cloned())
        .collect::<Result<Vec<_>>>()?;
    let all: Vec<Json> = lists.iter().flatten().cloned().collect();
    let unified = super::eval::unify_elements(&all)
        .with_context(|| format!("{name}: given sets must all have compatible element types"))?;
    let mut it = unified.into_iter();
    Ok(lists
        .iter()
        .map(|l| it.by_ref().take(l.len()).collect())
        .collect())
}

fn set_op(name: &str, a: &[Json]) -> Result<Json> {
    if a.is_empty() {
        bail!("{name}() needs at least one argument");
    }
    let sets = set_args(name, a)?;
    let eq = super::eval::values_equal;
    let mut acc: Vec<Json> = sets[0].clone();
    for s in &sets[1..] {
        acc = match name {
            "setunion" => acc.into_iter().chain(s.iter().cloned()).collect(),
            "setintersection" => acc
                .into_iter()
                .filter(|x| s.iter().any(|y| eq(x, y)))
                .collect(),
            _ => acc
                .into_iter()
                .filter(|x| !s.iter().any(|y| eq(x, y)))
                .collect(),
        };
    }
    Ok(Json::Array(set_order(acc, None)?))
}

fn setproduct(a: &[Json]) -> Result<Json> {
    if a.len() < 2 {
        bail!("at least two arguments are required");
    }
    let sets = a
        .iter()
        .map(|v| match v {
            Json::Array(items) => Ok(items.clone()),
            _ => bail!("a set or a list is required"),
        })
        .collect::<Result<Vec<_>>>()?;
    // Each argument's elements are one type (cty converts a tuple's to their common type).
    let sets = sets
        .iter()
        .map(|s| super::eval::unify_elements(s).context("all elements must be of the same type"))
        .collect::<Result<Vec<_>>>()?;
    let mut product: Vec<Vec<Json>> = vec![Vec::new()];
    for s in &sets {
        product = product
            .into_iter()
            .flat_map(|p| {
                s.iter().map(move |x| {
                    let mut p = p.clone();
                    p.push(x.clone());
                    p
                })
            })
            .collect();
    }
    if sets.iter().any(Vec::is_empty) {
        return Ok(Json::Array(Vec::new()));
    }
    let tuples: Vec<Json> = product.into_iter().map(Json::Array).collect();
    // cty returns a list when every argument is a list, else a set in its own order. Oxid
    // holds sets as lists in set order, so an argument not in that order is a list; when one
    // might be a set, the two orders must agree.
    let all_lists = sets
        .iter()
        .all(|s| set_order(s.clone(), None).map_or(true, |o| &o != s));
    // cty hashes each tuple with each argument's element type.
    let tuple_ty = super::eval::Ty::Tuple(
        sets.iter()
            .map(|s| {
                super::eval::unify_types(&s.iter().map(super::eval::ty_of).collect::<Vec<_>>())
            })
            .collect::<Result<_>>()?,
    );
    if !all_lists && set_order(tuples.clone(), Some(&tuple_ty))? != tuples {
        return Err(unsupported(
            "setproduct: oxid cannot tell whether these arguments are lists or sets, and the \
             result's order depends on it",
        ));
    }
    Ok(Json::Array(tuples))
}

// ─── Network (Go's net.IP and apparentlymart/go-cidr, as OpenTofu uses them) ──

/// Go's `dtoi`: decimal digits, capped.
fn dtoi(s: &[u8]) -> Option<(u32, usize)> {
    let mut n: u32 = 0;
    let mut i = 0;
    while i < s.len() && s[i].is_ascii_digit() {
        n = n * 10 + u32::from(s[i] - b'0');
        if n >= 0xFF_FFFF {
            return None;
        }
        i += 1;
    }
    (i > 0).then_some((n, i))
}

fn xtoi(s: &[u8]) -> Option<(u32, usize)> {
    let mut n: u32 = 0;
    let mut i = 0;
    while i < s.len() {
        let d = match s[i] {
            c @ b'0'..=b'9' => c - b'0',
            c @ b'a'..=b'f' => c - b'a' + 10,
            c @ b'A'..=b'F' => c - b'A' + 10,
            _ => break,
        };
        n = n * 16 + u32::from(d);
        if n >= 0xFF_FFFF {
            return None;
        }
        i += 1;
    }
    (i > 0).then_some((n, i))
}

const V4_IN_V6: [u8; 12] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff];

/// Go 1.16's `parseIPv4` (leading zeros allowed): the 16-byte form.
fn parse_ipv4(s: &str) -> Option<Vec<u8>> {
    let mut b = s.as_bytes();
    let mut ip = V4_IN_V6.to_vec();
    for i in 0..4 {
        if b.is_empty() {
            return None;
        }
        if i > 0 {
            if b[0] != b'.' {
                return None;
            }
            b = &b[1..];
        }
        let (n, c) = dtoi(b)?;
        if n > 0xff {
            return None;
        }
        b = &b[c..];
        ip.push(n as u8);
    }
    b.is_empty().then_some(ip)
}

fn parse_ipv6(s: &str) -> Option<Vec<u8>> {
    let mut ip = vec![0u8; 16];
    let mut b = s.as_bytes();
    let mut ellipsis: Option<usize> = None;
    if b.len() >= 2 && b[0] == b':' && b[1] == b':' {
        ellipsis = Some(0);
        b = &b[2..];
        if b.is_empty() {
            return Some(ip);
        }
    }
    let mut i = 0;
    while i < 16 {
        let (n, c) = xtoi(b)?;
        if n > 0xffff {
            return None;
        }
        if c < b.len() && b[c] == b'.' {
            if ellipsis.is_none() && i != 12 {
                return None;
            }
            if i + 4 > 16 {
                return None;
            }
            let ip4 = parse_ipv4(std::str::from_utf8(b).ok()?)?;
            ip[i..i + 4].copy_from_slice(&ip4[12..]);
            b = &[];
            i += 4;
            break;
        }
        ip[i] = (n >> 8) as u8;
        ip[i + 1] = n as u8;
        i += 2;
        b = &b[c..];
        if b.is_empty() {
            break;
        }
        if b[0] != b':' || b.len() == 1 {
            return None;
        }
        b = &b[1..];
        if b[0] == b':' {
            if ellipsis.is_some() {
                return None;
            }
            ellipsis = Some(i);
            b = &b[1..];
            if b.is_empty() {
                break;
            }
        }
    }
    if !b.is_empty() {
        return None;
    }
    if i < 16 {
        let e = ellipsis?;
        let n = 16 - i;
        for j in (e..i).rev() {
            ip[j + n] = ip[j];
        }
        for j in (e..e + n).rev() {
            ip[j] = 0;
        }
    } else if ellipsis.is_some() {
        return None;
    }
    Some(ip)
}

/// Go's `net.ParseIP`.
fn parse_ip(s: &str) -> Option<Vec<u8>> {
    for c in s.bytes() {
        match c {
            b'.' => return parse_ipv4(s),
            b':' => return parse_ipv6(s),
            _ => {}
        }
    }
    None
}

fn to4(ip: &[u8]) -> Option<&[u8]> {
    match ip.len() {
        4 => Some(ip),
        16 if ip[..12] == V4_IN_V6 => Some(&ip[12..]),
        _ => None,
    }
}

fn cidr_mask(ones: i64, bits: usize) -> Option<Vec<u8>> {
    if ones < 0 || ones as usize > bits {
        return None;
    }
    let mut m = vec![0u8; bits / 8];
    let mut n = ones as usize;
    for byte in m.iter_mut() {
        if n >= 8 {
            *byte = 0xff;
            n -= 8;
        } else {
            *byte = !(0xffu8 >> n);
            n = 0;
        }
    }
    Some(m)
}

/// Go's `IP.Mask`.
fn ip_mask(ip: &[u8], mask: &[u8]) -> Option<Vec<u8>> {
    let mut mask = mask;
    let mut ip = ip;
    if mask.len() == 16 && ip.len() == 4 && mask[..12].iter().all(|b| *b == 0xff) {
        mask = &mask[12..];
    }
    if mask.len() == 4 && ip.len() == 16 && ip[..12] == V4_IN_V6 {
        ip = &ip[12..];
    }
    (ip.len() == mask.len()).then(|| ip.iter().zip(mask).map(|(a, b)| a & b).collect())
}

/// Leading ones of a canonical mask, or `None`.
fn mask_ones(mask: &[u8]) -> Option<usize> {
    let mut ones = 0;
    let mut zero = false;
    for b in mask {
        for k in (0..8).rev() {
            match (b >> k) & 1 {
                1 if zero => return None,
                1 => ones += 1,
                _ => zero = true,
            }
        }
    }
    Some(ones)
}

/// Go's `IP.String`.
fn ip_string(ip: &[u8]) -> String {
    if let Some(v4) = to4(ip) {
        return format!("{}.{}.{}.{}", v4[0], v4[1], v4[2], v4[3]);
    }
    if ip.len() != 16 {
        return "<nil>".into();
    }
    let g: Vec<u16> = ip
        .chunks(2)
        .map(|c| u16::from(c[0]) << 8 | u16::from(c[1]))
        .collect();
    let (mut zs, mut ze) = (8usize, 8usize);
    let mut i = 0;
    while i < 8 {
        let mut j = i;
        while j < 8 && g[j] == 0 {
            j += 1;
        }
        if j - i >= 2 && j - i > ze - zs {
            zs = i;
            ze = j;
        }
        i = j.max(i + 1);
    }
    let mut out = String::new();
    let mut i = 0;
    while i < 8 {
        if i == zs {
            out.push_str("::");
            i = ze;
            if i >= 8 {
                break;
            }
        } else if i > 0 {
            out.push(':');
        }
        out.push_str(&format!("{:x}", g[i]));
        i += 1;
    }
    out
}

/// Go's `IPNet.String`.
fn net_string(ip: &[u8], mask: Option<&[u8]>) -> String {
    let Some(mask) = mask else {
        return "<nil>".into();
    };
    let nn: Vec<u8> = match to4(ip) {
        Some(v4) => v4.to_vec(),
        None if ip.len() == 16 => ip.to_vec(),
        None => return "<nil>".into(),
    };
    let m: &[u8] = match mask.len() {
        4 if nn.len() == 4 => mask,
        16 if nn.len() == 4 => &mask[12..],
        16 => mask,
        _ => return "<nil>".into(),
    };
    match mask_ones(m) {
        Some(l) => format!("{}/{l}", ip_string(&nn)),
        None => format!("{}/{}", ip_string(&nn), hex::encode(m)),
    }
}

struct Net {
    ip: Vec<u8>,
    mask: Vec<u8>,
}

impl Net {
    /// (prefix length, address bits)
    fn size(&self) -> (usize, usize) {
        (mask_ones(&self.mask).unwrap_or(0), self.mask.len() * 8)
    }

    /// Go's `IPNet.Contains`.
    fn contains(&self, ip: &[u8]) -> bool {
        let nn: &[u8] = to4(&self.ip).unwrap_or(&self.ip);
        let m: &[u8] = if self.mask.len() == 16 && nn.len() == 4 {
            &self.mask[12..]
        } else {
            &self.mask
        };
        let ip = to4(ip).unwrap_or(ip);
        ip.len() == nn.len() && (0..ip.len()).all(|i| nn[i] & m[i] == ip[i] & m[i])
    }
}

/// OpenTofu's `ipaddr.ParseCIDR`.
fn parse_cidr(s: &str) -> Result<Net> {
    let bad = || anyhow!("invalid CIDR expression: invalid CIDR address: {s}");
    let (addr, mask) = s.split_once('/').ok_or_else(bad)?;
    let (ip, iplen) = match parse_ipv4(addr) {
        Some(ip) => (ip, 4),
        None => (parse_ipv6(addr).ok_or_else(bad)?, 16),
    };
    let (n, i) = dtoi(mask.as_bytes()).ok_or_else(bad)?;
    if i != mask.len() || n as usize > 8 * iplen {
        return Err(bad());
    }
    let mask = cidr_mask(n.into(), 8 * iplen).ok_or_else(bad)?;
    let ip = ip_mask(&ip, &mask).ok_or_else(bad)?;
    Ok(Net { ip, mask })
}

/// go-cidr's `insertNumIntoIP`: `ip | num << (bits - prefix)` in `big.Int` arithmetic (two's
/// complement for a negative number), written back as the magnitude's bytes; a result longer
/// than the address panics in Go (an error here).
fn insert_num(ip: &[u8], num: &BigInt, prefix: i64) -> Result<Vec<u8>> {
    use num_traits::Signed;
    let width = ip.len();
    let x = BigInt::from_bytes_be(num_bigint_dig::Sign::Plus, ip);
    let shift = width as i64 * 8 - prefix;
    if num.is_zero() {
        return Ok(ip.to_vec());
    }
    if shift.abs() > 1024 {
        return Err(unsupported("cidr: a shift this large is not supported"));
    }
    let shifted = match shift {
        s if s >= 0 => num << s as usize,
        s => num >> (-s) as usize,
    };
    let magnitude = if shifted.is_negative() {
        // x | y for y < 0 is -(((-y - 1) &^ x) + 1).
        let a = -shifted - BigInt::one();
        let andnot = &a - (&a & &x);
        andnot + BigInt::one()
    } else {
        x | shifted
    };
    let (_, bytes) = magnitude.abs().to_bytes_be();
    let bytes = if magnitude.is_zero() {
        Vec::new()
    } else {
        bytes
    };
    if bytes.len() > width {
        bail!("panic in function implementation: runtime error: index out of range");
    }
    let mut out = vec![0u8; width - bytes.len()];
    out.extend(bytes);
    Ok(out)
}

fn cidrhost(prefix: &str, num: i128) -> Result<Json> {
    let net = parse_cidr(prefix)?;
    let (parent, bits) = net.size();
    let host_len = bits - parent;
    let max: u128 = if host_len >= 128 {
        u128::MAX
    } else {
        (1u128 << host_len) - 1
    };
    // go-cidr compares int64(num.Uint64()) for a positive number (so past 2^63 it wraps to a
    // negative that passes) and -num-1 for a negative one.
    let (check, value) = if num < 0 {
        let c = (-(num + 1)) as u128;
        (Some(c), BigInt::from(max) - BigInt::from(c))
    } else {
        let low = num as u64 as i64;
        ((low >= 0).then_some(low as u128), BigInt::from(num))
    };
    if check.is_some_and(|c| c > max) {
        bail!("prefix of {parent} does not accommodate a host numbered {num}");
    }
    let width = if to4(&net.ip).is_some() { 32 } else { 128 };
    Ok(string(ip_string(&insert_num(&net.ip, &value, width)?)))
}

fn cidrsubnet(prefix: &str, newbits: i64, num: i128) -> Result<Json> {
    let net = parse_cidr(prefix)?;
    let (parent, bits) = net.size();
    let new_len = parent as i64 + newbits;
    if new_len > bits as i64 {
        bail!("insufficient address space to extend prefix of {parent} by {newbits}");
    }
    // Go's uint64(1<<uint64(newbits)) - 1: a shift of 64 or more (a negative count too) is 0.
    let shift = newbits as u64;
    let max = if shift >= 64 { 0 } else { 1u64 << shift }.wrapping_sub(1);
    let low = num.unsigned_abs() as u64;
    if low > max {
        bail!("prefix extension of {newbits} does not accommodate a subnet numbered {num}");
    }
    let ip = insert_num(&net.ip, &BigInt::from(num), new_len)?;
    let mask = cidr_mask(new_len, bits);
    Ok(string(net_string(&ip, mask.as_deref())))
}

fn cidrnetmask(prefix: &str) -> Result<Json> {
    let net = parse_cidr(prefix)?;
    if to4(&net.ip).is_none() {
        bail!("IPv6 addresses cannot have a netmask: {prefix}");
    }
    Ok(string(ip_string(&net.mask)))
}

/// go-cidr's `AddressRange` on 4- or 16-byte addresses.
fn address_range(ip: &[u8], prefix: usize, bits: usize) -> (Vec<u8>, Vec<u8>) {
    if prefix == bits {
        return (ip.to_vec(), ip.to_vec());
    }
    let host = bits - prefix;
    let ones: u128 = if host >= 128 {
        u128::MAX
    } else {
        (1u128 << host) - 1
    };
    let v = ip.iter().fold(0u128, |a, b| a << 8 | u128::from(*b)) | ones;
    (ip.to_vec(), v.to_be_bytes()[16 - ip.len()..].to_vec())
}

fn cidrsubnets(prefix: &str, newbits: &[i64]) -> Result<Json> {
    let net = parse_cidr(prefix)?;
    if net.ip.len() == 16 && to4(&net.ip).is_some() {
        return Err(unsupported(
            "cidrsubnets of an IPv4-mapped IPv6 prefix is not supported",
        ));
    }
    let (start, _) = net.size();
    let bits = net.ip.len() * 8;
    let Some(first) = newbits.first() else {
        return Ok(Json::Array(Vec::new()));
    };
    let mut out = Vec::new();
    let mut current: Option<(Vec<u8>, usize)> = None;
    for (i, nb) in newbits.iter().enumerate() {
        let n = i + 1;
        if *nb < 1 {
            bail!("argument {n}: must extend prefix by at least one bit");
        }
        if *nb > 32 {
            bail!("argument {n}: may not extend prefix by more than 32 bits");
        }
        let length = *nb as usize + start;
        if length > bits {
            let proto = if bits == 32 { "IPv4" } else { "IPv6" };
            bail!(
                "argument {n}: would extend prefix to {length} bits, which is too long for an \
                 {proto} address"
            );
        }
        let (cur_ip, cur_len) = match current.take() {
            Some(c) => c,
            None => {
                // PreviousSubnet(network, first + start)
                let first_len = *first as usize + start;
                let v = net.ip.iter().fold(0u128, |a, b| a << 8 | u128::from(*b));
                let dec = v.wrapping_sub(1)
                    & if bits == 128 {
                        u128::MAX
                    } else {
                        (1u128 << bits) - 1
                    };
                let dec_ip = dec.to_be_bytes()[16 - bits / 8..].to_vec();
                let m = cidr_mask(first_len as i64, bits).unwrap_or_default();
                (ip_mask(&dec_ip, &m).unwrap_or(dec_ip), first_len)
            }
        };
        // NextSubnet(current, length)
        let (_, last) = address_range(&cur_ip, cur_len, bits);
        let m = cidr_mask(length as i64, bits).unwrap_or_default();
        let sub = ip_mask(&last, &m).unwrap_or(last);
        let (_, last2) = address_range(&sub, length, bits);
        let v = last2.iter().fold(0u128, |a, b| a << 8 | u128::from(*b));
        let inc = v.wrapping_add(1)
            & if bits == 128 {
                u128::MAX
            } else {
                (1u128 << bits) - 1
            };
        let inc_ip = inc.to_be_bytes()[16 - bits / 8..].to_vec();
        let next = ip_mask(&inc_ip, &m).unwrap_or(inc_ip);
        if inc == 0 || !net.contains(&next) {
            bail!(
                "argument {n}: not enough remaining address space for a subnet with a prefix of \
                 {length} bits after {}",
                net_string(&cur_ip, cidr_mask(cur_len as i64, bits).as_deref())
            );
        }
        out.push(string(net_string(&next, Some(&m))));
        current = Some((next, length));
    }
    Ok(Json::Array(out))
}

fn cidrcontains(prefix: &str, addr: &str) -> Result<Json> {
    let net = parse_cidr(prefix)?;
    let (start, end) = match parse_ip(addr) {
        Some(ip) => (ip, None),
        None => {
            let c =
                parse_cidr(addr).map_err(|_| anyhow!("invalid IP address or prefix: {addr}"))?;
            let (p, b) = c.size();
            let (s, e) = address_range(&c.ip, p, b);
            (s, Some(e))
        }
    };
    if to4(&start).is_none() != to4(&net.ip).is_none() {
        bail!("address family mismatch: {prefix} vs. {addr}");
    }
    let mut r = net.contains(&start);
    if let Some(e) = end {
        r = r && net.contains(&e);
    }
    Ok(Json::Bool(r))
}

// ─── Date and time ──────────────────────────────────────────────────────────

/// cty's strict RFC 3339 parser (`parseRFC3339`): four-digit year, `T`, two-digit fields, an
/// optional fraction, `Z` or `±hh:mm`.
fn parse_rfc3339(s: &str) -> Result<DateTime<FixedOffset>> {
    let bad = || anyhow!("not a valid RFC3339 timestamp: {s:?}");
    let b = s.as_bytes();
    if b.len() < 19 {
        return Err(bad());
    }
    let num = |r: std::ops::Range<usize>, min: u32, max: u32| -> Option<u32> {
        let t = s.get(r)?;
        if !t.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        t.parse().ok().filter(|x| (min..=max).contains(x))
    };
    let year = num(0..4, 0, 9999).ok_or_else(bad)?;
    let month = num(5..7, 1, 12).ok_or_else(bad)?;
    let days = chrono::NaiveDate::from_ymd_opt(year as i32, month % 12 + 1, 1)
        .unwrap_or_else(|| {
            chrono::NaiveDate::from_ymd_opt(year as i32 + 1, 1, 1).unwrap_or_default()
        })
        .pred_opt()
        .map_or(31, |d| d.day());
    let day = num(8..10, 1, days).ok_or_else(bad)?;
    let hour = num(11..13, 0, 23).ok_or_else(bad)?;
    let min = num(14..16, 0, 59).ok_or_else(bad)?;
    let sec = num(17..19, 0, 59).ok_or_else(bad)?;
    if !(b[4] == b'-' && b[7] == b'-' && b[10] == b'T' && b[13] == b':' && b[16] == b':') {
        return Err(bad());
    }
    let mut rest = &s[19..];
    let mut nsec = 0u32;
    if rest.len() >= 2 && rest.as_bytes()[0] == b'.' && rest.as_bytes()[1].is_ascii_digit() {
        let n = 1 + rest[1..].bytes().take_while(u8::is_ascii_digit).count();
        let digits = &rest[1..n.min(10)];
        nsec = format!("{digits:0<9}").parse().map_err(|_| bad())?;
        rest = &rest[n..];
    }
    let offset = if rest == "Z" {
        0
    } else {
        let r = rest.as_bytes();
        if r.len() != 6 || !(r[0] == b'+' || r[0] == b'-') || r[3] != b':' {
            return Err(bad());
        }
        let h = rest[1..3]
            .parse::<i32>()
            .ok()
            .filter(|h| (0..=23).contains(h));
        let m = rest[4..6]
            .parse::<i32>()
            .ok()
            .filter(|m| (0..=59).contains(m));
        let (Some(h), Some(m)) = (h, m) else {
            return Err(bad());
        };
        if !rest[1..3]
            .bytes()
            .chain(rest[4..6].bytes())
            .all(|c| c.is_ascii_digit())
        {
            return Err(bad());
        }
        (h * 60 + m) * 60 * if r[0] == b'-' { -1 } else { 1 }
    };
    let tz = FixedOffset::east_opt(offset).ok_or_else(bad)?;
    tz.with_ymd_and_hms(year as i32, month, day, hour, min, sec)
        .single()
        .and_then(|t| t.with_nanosecond(nsec))
        .ok_or_else(bad)
}

/// Go's `time.Parse(time.RFC3339, s)`, which OpenTofu's `timecmp` uses: looser than cty's
/// parser (a one- or two-digit hour, `.` or `,` before a fraction of any length).
fn parse_go_rfc3339(s: &str) -> Result<DateTime<FixedOffset>> {
    let bad = || anyhow!("not a valid RFC3339 timestamp: {s:?}");
    let re = regex::Regex::new(
        r"^([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{1,2}):([0-9]{2}):([0-9]{2})(?:[.,]([0-9]+))?(Z|([+-])([0-9]{2}):([0-9]{2}))$",
    )?;
    let c = re.captures(s).ok_or_else(bad)?;
    let n = |i: usize| {
        c.get(i)
            .map_or(0, |m| m.as_str().parse::<u32>().unwrap_or(99))
    };
    let (hour, min, sec) = (n(4), n(5), n(6));
    if hour > 23 || min > 59 || sec > 59 {
        return Err(bad());
    }
    let nsec: u32 = match c.get(7) {
        Some(m) => format!("{:0<9}", &m.as_str()[..m.as_str().len().min(9)]).parse()?,
        None => 0,
    };
    let offset = match c.get(8).map(|m| m.as_str()) {
        Some("Z") | None => 0,
        Some(_) => {
            let (h, m) = (n(10) as i32, n(11) as i32);
            if h > 24 || m > 60 {
                return Err(bad());
            }
            if h == 24 || m == 60 {
                return Err(unsupported(
                    "timecmp: a zone offset of 24 hours or 60 minutes",
                ));
            }
            (h * 3600 + m * 60) * if &c[9] == "-" { -1 } else { 1 }
        }
    };
    FixedOffset::east_opt(offset)
        .and_then(|tz| {
            tz.with_ymd_and_hms(n(1) as i32, n(2), n(3), hour, min, sec)
                .single()
        })
        .and_then(|t| t.with_nanosecond(nsec))
        .ok_or_else(bad)
}

/// Go's `time.RFC3339` layout (no fraction, `Z` for a zero offset).
fn rfc3339(t: &DateTime<FixedOffset>) -> Result<String> {
    let year = match t.year() {
        y if y < 0 => format!("-{:04}", -y),
        y => format!("{y:04}"),
    };
    Ok(format!(
        "{year}-{:02}-{:02}T{:02}:{:02}:{:02}{}",
        t.month(),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        zone(t, true, true)
    ))
}

/// Go's `Z07:00` (`z`: a zero offset is `Z`) and `-0700` (`colon: false`) zone layouts.
fn zone(t: &DateTime<FixedOffset>, z: bool, colon: bool) -> String {
    let off = t.offset().local_minus_utc();
    if z && off == 0 {
        return "Z".into();
    }
    let sign = if off < 0 { '-' } else { '+' };
    let (h, m) = (off.abs() / 3600, off.abs() / 60 % 60);
    match colon {
        true => format!("{sign}{h:02}:{m:02}"),
        false => format!("{sign}{h:02}{m:02}"),
    }
}

fn formatdate(fmt: &str, ts: &str) -> Result<String> {
    let t = parse_rfc3339(ts)?;
    let b = fmt.as_bytes();
    let verb = |c: u8| c.is_ascii_alphabetic();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\'' {
            // A quoted literal, split as cty's splitDateFormat splits it: `''` is a quote, and
            // inside a literal a doubled quote does not end it.
            let mut end = b.len();
            if b.get(i + 1) == Some(&b'\'') {
                end = i + 2;
            } else {
                let mut j = i + 1;
                while j < b.len() {
                    if b[j] == b'\'' {
                        if j + 1 == b.len() {
                            break;
                        }
                        if b[j + 1] == b'\'' {
                            j += 2;
                            continue;
                        }
                        end = j + 1;
                        break;
                    }
                    j += 1;
                }
            }
            let tok = &b[i..end];
            if tok.len() == 1 || tok[tok.len() - 1] != b'\'' {
                bail!("unterminated literal '");
            }
            if tok.len() == 2 {
                out.push('\'');
            } else {
                let raw = &tok[1..tok.len() - 1];
                let mut lit = Vec::new();
                let mut k = 0;
                while k < raw.len() {
                    lit.push(raw[k]);
                    if raw[k] == b'\'' {
                        k += 1;
                    }
                    k += 1;
                }
                out.push_str(&String::from_utf8_lossy(&lit));
            }
            i = end;
            continue;
        }
        if !verb(b[i]) {
            let c = fmt[i..].chars().next().unwrap_or_default();
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        let c = b[i];
        let mut n = 1;
        while i + n < b.len() && b[i + n] == c {
            n += 1;
        }
        let tok = &fmt[i..i + n];
        i += n;
        let bad = |what: &str| anyhow!("invalid date format verb {tok:?}: {what}");
        let two = |v: u32, n: usize, what: &str| -> Result<String> {
            match n {
                1 => Ok(v.to_string()),
                2 => Ok(format!("{v:02}")),
                _ => Err(bad(what)),
            }
        };
        let s = match c {
            b'Y' => match n {
                2 => format!("{:02}", t.year() % 100),
                4 => format!("{:04}", t.year()),
                _ => return Err(bad("year must either be \"YY\" or \"YYYY\"")),
            },
            b'M' => match n {
                1 | 2 => two(t.month(), n, "")?,
                3 => t.format("%b").to_string(),
                4 => t.format("%B").to_string(),
                _ => return Err(bad("month must be \"M\", \"MM\", \"MMM\", or \"MMMM\"")),
            },
            b'D' => two(t.day(), n, "day of month must either be \"D\" or \"DD\"")?,
            b'E' => match n {
                3 => t.format("%a").to_string(),
                4 => t.format("%A").to_string(),
                _ => return Err(bad("day of week must either be \"EEE\" or \"EEEE\"")),
            },
            b'h' => two(t.hour(), n, "24-hour must either be \"h\" or \"hh\"")?,
            b'H' => {
                let h = match t.hour() % 12 {
                    0 => 12,
                    h => h,
                };
                two(h, n, "12-hour must either be \"H\" or \"HH\"")?
            }
            b'A' | b'a' => {
                if n != 2 {
                    return Err(bad("must be \"AA\" or \"aa\""));
                }
                let pm = t.hour() >= 12;
                match (c == b'A', pm) {
                    (true, false) => "AM".into(),
                    (true, true) => "PM".into(),
                    (false, false) => "am".into(),
                    (false, true) => "pm".into(),
                }
            }
            b'm' => two(t.minute(), n, "minute must either be \"m\" or \"mm\"")?,
            b's' => two(t.second(), n, "second must either be \"s\" or \"ss\"")?,
            b'Z' => match n {
                1 => zone(&t, true, true),
                3 => match zone(&t, false, false).as_str() {
                    "+0000" => "UTC".into(),
                    z => z.into(),
                },
                4 => zone(&t, false, false),
                5 => zone(&t, false, true),
                _ => return Err(bad("timezone must be Z, ZZZZ, or ZZZZZ")),
            },
            _ => return Err(anyhow!("invalid date format verb {tok:?}")),
        };
        out.push_str(&s);
    }
    Ok(out)
}

/// Go's `time.ParseDuration`, in nanoseconds.
fn parse_duration(orig: &str) -> Result<i64> {
    let bad = || anyhow!("time: invalid duration {orig:?}");
    let mut s = orig;
    let mut neg = false;
    if let Some(c) = s.chars().next() {
        if c == '-' || c == '+' {
            neg = c == '-';
            s = &s[1..];
        }
    }
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(bad());
    }
    const LIMIT: u64 = 1 << 63;
    let mut d: u64 = 0;
    while !s.is_empty() {
        let b = s.as_bytes();
        if !(b[0] == b'.' || b[0].is_ascii_digit()) {
            return Err(bad());
        }
        let ilen = b.iter().take_while(|c| c.is_ascii_digit()).count();
        let mut v: u64 = 0;
        for c in &b[..ilen] {
            if v > LIMIT / 10 {
                bail!("time: invalid duration {orig:?}");
            }
            v = v * 10 + u64::from(c - b'0');
            if v > LIMIT {
                bail!("time: invalid duration {orig:?}");
            }
        }
        let pre = ilen > 0;
        s = &s[ilen..];
        let (mut f, mut scale, mut post) = (0u64, 1f64, false);
        if s.starts_with('.') {
            s = &s[1..];
            let flen = s.bytes().take_while(u8::is_ascii_digit).count();
            let mut overflow = false;
            for c in s[..flen].bytes() {
                if overflow {
                    continue;
                }
                if f > (LIMIT - 1) / 10 {
                    overflow = true;
                    continue;
                }
                let y = f * 10 + u64::from(c - b'0');
                if y > LIMIT {
                    overflow = true;
                    continue;
                }
                f = y;
                scale *= 10.0;
            }
            post = flen > 0;
            s = &s[flen..];
        }
        if !pre && !post {
            return Err(bad());
        }
        let ulen = s
            .bytes()
            .take_while(|c| !(*c == b'.' || c.is_ascii_digit()))
            .count();
        if ulen == 0 {
            bail!("time: missing unit in duration {orig:?}");
        }
        let unit: u64 = match &s[..ulen] {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            u => bail!("time: unknown unit {u:?} in duration {orig:?}"),
        };
        s = &s[ulen..];
        if v > LIMIT / unit {
            return Err(bad());
        }
        v *= unit;
        if f > 0 {
            v += (f as f64 * (unit as f64 / scale)) as u64;
            if v > LIMIT {
                return Err(bad());
            }
        }
        d += v;
        if d > LIMIT {
            return Err(bad());
        }
    }
    if neg {
        return Ok((d as i128).wrapping_neg() as i64);
    }
    if d > LIMIT - 1 {
        return Err(bad());
    }
    Ok(d as i64)
}

fn timeadd(ts: &str, dur: &str) -> Result<Json> {
    let t = parse_rfc3339(ts)?;
    let d = parse_duration(dur)?;
    let t = t
        .checked_add_signed(chrono::Duration::nanoseconds(d))
        .ok_or_else(|| unsupported("timeadd: the result is out of range"))?;
    Ok(string(rfc3339(&t)?))
}

// ─── Filesystem ─────────────────────────────────────────────────────────────

/// Go's `filepath.Clean` (Unix).
fn clean(path: &str) -> String {
    if path.is_empty() {
        return ".".into();
    }
    let rooted = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for p in path.split('/') {
        match p {
            "" | "." => {}
            ".." => match parts.last() {
                Some(&l) if l != ".." => {
                    parts.pop();
                }
                _ if rooted => {}
                _ => parts.push(".."),
            },
            p => parts.push(p),
        }
    }
    let body = parts.join("/");
    match (rooted, body.is_empty()) {
        (true, _) => format!("/{body}"),
        (false, true) => ".".into(),
        (false, false) => body,
    }
}

fn basename(path: &str) -> String {
    if path.is_empty() {
        return ".".into();
    }
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/".into();
    }
    trimmed.rsplit('/').next().unwrap_or(trimmed).to_string()
}

fn dirname(path: &str) -> String {
    match path.rfind('/') {
        Some(i) => clean(&path[..=i]),
        None => ".".into(),
    }
}

fn home() -> Result<String> {
    std::env::var("HOME").map_err(|_| anyhow!("failed to expand ~: $HOME is not set"))
}

/// go-homedir's `Expand`.
fn expand_home(path: &str) -> Result<String> {
    if !path.starts_with('~') {
        return Ok(path.to_string());
    }
    if path.len() > 1 && !path[1..].starts_with(['/', '\\']) {
        bail!("cannot expand user-specific home dir");
    }
    Ok(clean(&format!("{}/{}", home()?, &path[1..])))
}

/// A path a file function reads: `~` expanded, relative to the working directory, cleaned.
fn file_path(path: &str) -> Result<PathBuf> {
    let p = expand_home(path).context("failed to expand ~")?;
    Ok(PathBuf::from(clean(&p)))
}

fn read_file(path: &str) -> Result<Vec<u8>> {
    let p = file_path(path)?;
    std::fs::read(&p).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => anyhow!(
            "no file exists at {path}; this function works only with files that are \
             distributed as part of the configuration source code"
        ),
        _ => anyhow!("failed to read {path}: {e}"),
    })
}

fn fileexists(path: &str) -> Result<Json> {
    let p = file_path(path)?;
    match std::fs::metadata(&p) {
        Ok(m) if m.is_file() => Ok(Json::Bool(true)),
        Ok(m) if m.is_dir() => bail!("{} is a directory, not a file", p.display()),
        Ok(_) => bail!("{} is not a regular file", p.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Json::Bool(false)),
        Err(_) => bail!("failed to stat {}", p.display()),
    }
}

fn abspath(path: &str) -> Result<String> {
    if path.starts_with('/') {
        return Ok(clean(path));
    }
    Ok(clean(&format!("{}/{path}", go_getwd()?)))
}

/// Go's `os.Getwd`: `$PWD` when it is absolute and names the same directory as `.` (so a
/// symlinked path is kept), else the resolved working directory.
pub(crate) fn go_getwd() -> Result<String> {
    if let Ok(pwd) = std::env::var("PWD") {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if pwd.starts_with('/') {
                if let (Ok(a), Ok(b)) = (std::fs::metadata(&pwd), std::fs::metadata(".")) {
                    if a.dev() == b.dev() && a.ino() == b.ino() {
                        return Ok(pwd);
                    }
                }
            }
        }
        #[cfg(not(unix))]
        let _ = pwd;
    }
    Ok(std::env::current_dir()?.to_string_lossy().into_owned())
}

/// A doublestar glob as a regex over `/`-separated relative paths.
fn glob_regex(pattern: &str) -> Result<regex::Regex> {
    let bad = || anyhow!("syntax error in pattern");
    let c: Vec<char> = pattern.chars().collect();
    let mut re = String::from("^");
    let mut k = 0;
    let mut alt = 0;
    while k < c.len() {
        let seg_start = k == 0 || c[k - 1] == '/';
        if seg_start && c[k] == '*' && c.get(k + 1) == Some(&'*') {
            match c.get(k + 2) {
                None => {
                    re.push_str(".*");
                    k += 2;
                    continue;
                }
                Some('/') => {
                    re.push_str("(?:.*/)?");
                    k += 3;
                    continue;
                }
                _ => {}
            }
        }
        match c[k] {
            '*' => re.push_str("[^/]*"),
            '?' => re.push_str("[^/]"),
            '\\' => {
                k += 1;
                let ch = *c.get(k).ok_or_else(bad)?;
                re.push_str(&regex::escape(&ch.to_string()));
            }
            '[' => {
                let mut j = k + 1;
                let mut class = String::from("[");
                if matches!(c.get(j), Some('!' | '^')) {
                    class.push('^');
                    j += 1;
                }
                let start = j;
                while j < c.len() && (c[j] != ']' || j == start) {
                    match c[j] {
                        '\\' => {
                            j += 1;
                            let ch = *c.get(j).ok_or_else(bad)?;
                            class.push_str(&regex::escape(&ch.to_string()));
                        }
                        '-' => class.push('-'),
                        ch => class.push_str(&regex::escape(&ch.to_string())),
                    }
                    j += 1;
                }
                if j >= c.len() {
                    return Err(bad());
                }
                class.push(']');
                re.push_str(&class);
                k = j;
            }
            '{' => {
                alt += 1;
                re.push_str("(?:");
            }
            ',' if alt > 0 => re.push('|'),
            '}' if alt > 0 => {
                alt -= 1;
                re.push(')');
            }
            ch => re.push_str(&regex::escape(&ch.to_string())),
        }
        k += 1;
    }
    if alt > 0 {
        return Err(bad());
    }
    re.push('$');
    regex::Regex::new(&re).map_err(|_| bad())
}

/// Go's `filepath.Rel` of two clean paths, lexically.
fn rel(base: &str, target: &str) -> String {
    let parts = |p: &str| -> Vec<String> {
        match p {
            "." => Vec::new(),
            p => p.split('/').map(String::from).collect(),
        }
    };
    let (b, t) = (parts(base), parts(target));
    let common = b.iter().zip(&t).take_while(|(x, y)| x == y).count();
    let mut out: Vec<String> = vec!["..".into(); b.len() - common];
    out.extend(t[common..].iter().cloned());
    match out.is_empty() {
        true => ".".into(),
        false => out.join("/"),
    }
}

/// doublestar's `FilepathGlob(path/pattern)`, regular files only, relative to `path`.
fn fileset(dir: &str, pattern: &str) -> Result<Json> {
    let dir = clean(dir);
    let full = clean(&format!("{dir}/{pattern}"));
    if full.starts_with('/') != dir.starts_with('/') {
        return Err(unsupported("fileset: an absolute pattern is not supported"));
    }
    // The literal directory before the first meta character is where the walk starts.
    let b = full.as_bytes();
    let mut split = None;
    let mut k = 0;
    while k < b.len() {
        match b[k] {
            b'\\' => k += 1,
            b'/' => split = Some(k),
            b'*' | b'?' | b'[' | b'{' => break,
            _ => {}
        }
        k += 1;
    }
    let (base, rest) = match split {
        Some(i) => (full[..i].to_string(), &full[i + 1..]),
        None => (".".to_string(), full.as_str()),
    };
    if base.contains('\\') {
        return Err(unsupported(
            "fileset: escapes in the directory part are not supported",
        ));
    }
    // A pattern without wildcards is a path doublestar checks directly: it exists as written
    // (on a case-insensitive file system, in any case) or not at all (a dangling link).
    if !rest.contains(['*', '?', '[', '{', '\\']) {
        let found = match std::fs::metadata(&full) {
            Ok(m) if m.is_file() => vec![string(rel(&dir, &full))],
            _ => Vec::new(),
        };
        return Ok(Json::Array(found));
    }
    let re = glob_regex(rest)?;
    // Descend only as deep as the pattern reaches (`**` reaches any depth).
    let max_depth = match rest.contains("**") {
        true => 64,
        false => rest.matches('/').count(),
    };
    let mut found = Vec::new();
    let mut stack = vec![(PathBuf::from(&base), String::new(), 0usize)];
    while let Some((path, prefix, depth)) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let relp = match prefix.as_str() {
                "" => name.clone(),
                p => format!("{p}/{name}"),
            };
            // Symlinks are followed, as doublestar follows them. Only a match is stat-ed, as
            // OpenTofu stats it: a dangling link that matches is an error, one that does not
            // is never looked at.
            let meta = if re.is_match(&relp) {
                Some(
                    std::fs::metadata(entry.path())
                        .with_context(|| format!("failed to stat {}", entry.path().display()))?,
                )
            } else {
                None
            };
            if depth < max_depth {
                let is_dir = match &meta {
                    Some(m) => m.is_dir(),
                    None => std::fs::metadata(entry.path()).is_ok_and(|m| m.is_dir()),
                };
                if is_dir {
                    if depth >= 64 {
                        return Err(unsupported("fileset: directories nested past 64 levels"));
                    }
                    stack.push((entry.path(), relp.clone(), depth + 1));
                }
            }
            if meta.is_some_and(|m| m.is_file()) {
                let path = match base.as_str() {
                    "." => relp,
                    b => format!("{b}/{relp}"),
                };
                use unicode_normalization::UnicodeNormalization;
                found.push(string(rel(&dir, &path).nfc().collect::<String>()));
            }
        }
    }
    Ok(Json::Array(set_order(found, None)?))
}

// ─── Encoding ───────────────────────────────────────────────────────────────

/// Go's `base64.StdEncoding.DecodeString`: padding required, CR and LF ignored, other bits
/// past the data allowed.
fn base64_decode(s: &str) -> Result<Vec<u8>> {
    use base64::engine::{general_purpose::GeneralPurpose, DecodePaddingMode};
    let engine = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true)
            .with_decode_padding_mode(DecodePaddingMode::RequireCanonical),
    );
    let s: String = s.chars().filter(|c| *c != '\r' && *c != '\n').collect();
    engine
        .decode(s)
        .map_err(|_| anyhow!("failed to decode base64 data"))
}

fn base64_encode(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// The text encodings oxid supports (an IANA name or alias, as Go's `ianaindex` takes it).
#[derive(Clone, Copy)]
enum TextEnc {
    Utf8,
    Utf16,
    Utf16Be,
    Utf16Le,
    Latin1,
}

fn text_encoding(name: &str) -> Result<TextEnc> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "utf-8" | "csutf8" => TextEnc::Utf8,
        "utf-16" | "csutf16" => TextEnc::Utf16,
        "utf-16be" | "csutf16be" => TextEnc::Utf16Be,
        "utf-16le" | "csutf16le" => TextEnc::Utf16Le,
        "iso-8859-1" | "iso_8859-1:1987" | "iso-ir-100" | "iso_8859-1" | "latin1" | "l1"
        | "ibm819" | "cp819" | "csisolatin1" => TextEnc::Latin1,
        _ => {
            return Err(unsupported(format!(
                "the text encoding {name:?} is not supported (UTF-8, UTF-16, UTF-16BE, \
                 UTF-16LE and ISO-8859-1 are)"
            )))
        }
    })
}

fn textencode(s: &str, enc: &str) -> Result<Json> {
    let utf16 = |be: bool| -> Vec<u8> {
        s.encode_utf16()
            .flat_map(|u| if be { u.to_be_bytes() } else { u.to_le_bytes() })
            .collect()
    };
    let bytes = match text_encoding(enc)? {
        TextEnc::Utf8 => s.as_bytes().to_vec(),
        TextEnc::Utf16Le => utf16(false),
        TextEnc::Utf16Be => utf16(true),
        TextEnc::Utf16 => [vec![0xfe, 0xff], utf16(true)].concat(),
        TextEnc::Latin1 => s
            .chars()
            .map(|c| u8::try_from(c as u32))
            .collect::<std::result::Result<Vec<u8>, _>>()
            .map_err(|_| {
                anyhow!("the given string contains characters that cannot be represented in {enc}")
            })?,
    };
    Ok(string(base64_encode(&bytes)))
}

fn textdecode(s: &str, enc: &str) -> Result<Json> {
    let e = text_encoding(enc)?;
    let bytes =
        base64_decode(s).map_err(|_| anyhow!("the given value is has an invalid base64 symbol"))?;
    let utf16 = |b: &[u8], be: bool| -> String {
        let units: Vec<u16> = b
            .chunks(2)
            .map(|c| match c {
                [x, y] if be => u16::from_be_bytes([*x, *y]),
                [x, y] => u16::from_le_bytes([*x, *y]),
                _ => 0xfffd,
            })
            .collect();
        char::decode_utf16(units)
            .map(|r| r.unwrap_or('\u{fffd}'))
            .collect()
    };
    let text = match e {
        TextEnc::Utf8 => String::from_utf8_lossy(&bytes).into_owned(),
        TextEnc::Utf16Le => utf16(&bytes, false),
        TextEnc::Utf16Be => utf16(&bytes, true),
        TextEnc::Utf16 => match bytes.as_slice() {
            [0xfe, 0xff, rest @ ..] => utf16(rest, true),
            [0xff, 0xfe, rest @ ..] => utf16(rest, false),
            b => utf16(b, true),
        },
        TextEnc::Latin1 => bytes.iter().map(|b| char::from(*b)).collect(),
    };
    if text.contains('\u{fffd}') {
        bail!("the given string contains symbols that are not defined for {enc}");
    }
    Ok(string(text))
}

fn gunzip(s: &str) -> Result<Json> {
    use std::io::Read;
    let bytes = base64_decode(s)?;
    let mut out = Vec::new();
    flate2::read::MultiGzDecoder::new(bytes.as_slice())
        .read_to_end(&mut out)
        .map_err(|e| anyhow!("failed to gunzip bytestream: {e}"))?;
    Ok(string(utf8(out)?))
}

/// Text that is UTF-8; other bytes cty keeps as they are, which oxid's strings cannot.
fn utf8(bytes: Vec<u8>) -> Result<String> {
    String::from_utf8(bytes)
        .map_err(|_| unsupported("a result that is not valid UTF-8 text is not supported"))
}

// ─── Hashes and crypto ──────────────────────────────────────────────────────

fn hash(name: &str, data: &[u8]) -> Vec<u8> {
    match name {
        "md5" => md5::Md5::digest(data).to_vec(),
        "sha1" => sha1::Sha1::digest(data).to_vec(),
        "sha256" => sha2::Sha256::digest(data).to_vec(),
        _ => sha2::Sha512::digest(data).to_vec(),
    }
}

/// google/uuid's `Parse`.
fn parse_uuid(s: &str) -> Option<[u8; 16]> {
    let hex32: String = match s.len() {
        36 => {
            let b = s.as_bytes();
            if b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
                return None;
            }
            s.replace('-', "")
        }
        // Go drops the first and last bytes, whatever they are.
        38 => return parse_uuid(s.get(1..37)?),
        45 if s.as_bytes()[..9].eq_ignore_ascii_case(b"urn:uuid:") => return parse_uuid(&s[9..]),
        32 => s.to_string(),
        _ => return None,
    };
    if hex32.len() != 32 || !hex32.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    hex::decode(hex32).ok()?.try_into().ok()
}

fn uuidv5(ns: &str, name: &str) -> Result<Json> {
    let space = match ns {
        "dns" => uuid::Uuid::NAMESPACE_DNS.into_bytes(),
        "url" => uuid::Uuid::NAMESPACE_URL.into_bytes(),
        "oid" => uuid::Uuid::NAMESPACE_OID.into_bytes(),
        "x500" => uuid::Uuid::NAMESPACE_X500.into_bytes(),
        other => parse_uuid(other)
            .ok_or_else(|| anyhow!("uuidv5() doesn't support namespace {other} (invalid UUID)"))?,
    };
    let mut h = sha1::Sha1::new();
    h.update(space);
    h.update(name.as_bytes());
    let d = h.finalize();
    let mut u = [0u8; 16];
    u.copy_from_slice(&d[..16]);
    u[6] = (u[6] & 0x0f) | 0x50;
    u[8] = (u[8] & 0x3f) | 0x80;
    Ok(string(uuid::Uuid::from_bytes(u).hyphenated().to_string()))
}

fn bcrypt_hash(s: &str, cost: Option<i64>) -> Result<Json> {
    // Go's bcrypt: a cost under 4 means the default, 10.
    let cost = match cost.unwrap_or(10) {
        c if c < 4 => 10,
        c if c > 31 => bail!("crypto/bcrypt: cost {c} is outside allowed inclusive range 4..31"),
        c => c as u32,
    };
    if s.len() > 72 {
        bail!("bcrypt: password length exceeds 72 bytes");
    }
    let parts = bcrypt::hash_with_result(s, cost).map_err(|e| anyhow!("bcrypt: {e}"))?;
    Ok(string(parts.format_for_version(bcrypt::Version::TwoA)))
}

fn rsadecrypt(ct: &str, key: &str) -> Result<Json> {
    use rsa::pkcs1::DecodeRsaPrivateKey;
    use rsa::pkcs8::DecodePrivateKey;
    let ct = base64_decode(ct)
        .map_err(|_| anyhow!("failed to decode input: cipher text must be base64-encoded"))?;
    // The first PEM block, as Go's pem.Decode finds it.
    let start = key
        .find("-----BEGIN ")
        .ok_or_else(|| anyhow!("invalid private key: ssh: no key found"))?;
    let block = &key[start..];
    let kind = block["-----BEGIN ".len()..]
        .split("-----")
        .next()
        .unwrap_or_default();
    let end_marker = format!("-----END {kind}-----");
    let end = block
        .find(&end_marker)
        .ok_or_else(|| anyhow!("invalid private key: ssh: no key found"))?;
    // Go's pem.Decode: the body after the BEGIN line, headers (`Key: value` lines) before a
    // blank line, base64 with any whitespace.
    let body = &block[block.find('\n').map_or(block.len(), |i| i + 1)..end];
    let mut lines = body.lines().peekable();
    let mut encrypted = false;
    if lines.peek().is_some_and(|l| l.contains(':')) {
        // Headers up to a blank line; only `Proc-Type: 4,ENCRYPTED` matters to Go.
        for l in lines.by_ref() {
            if l.trim().is_empty() {
                break;
            }
            if let Some((k, v)) = l.split_once(':') {
                encrypted |= k.trim() == "Proc-Type" && v.contains("ENCRYPTED");
            }
        }
    }
    if encrypted {
        bail!("invalid private key: ssh: this private key is passphrase protected");
    }
    let b64: String = lines
        .flat_map(str::chars)
        .filter(|c| !c.is_whitespace())
        .collect();
    let der = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|_| anyhow!("invalid private key: ssh: no key found"))?;
    let pk = match kind {
        "RSA PRIVATE KEY" => rsa::RsaPrivateKey::from_pkcs1_der(&der)
            .map_err(|e| anyhow!("invalid private key: {e}"))?,
        "PRIVATE KEY" => rsa::RsaPrivateKey::from_pkcs8_der(&der)
            .map_err(|e| anyhow!("invalid private key: {e}"))?,
        "OPENSSH PRIVATE KEY" => {
            return Err(unsupported(
                "rsadecrypt: OpenSSH-format private keys are not supported (use a PEM key)",
            ))
        }
        k => bail!("invalid private key: ssh: unsupported key type {k:?}"),
    };
    use rsa::traits::PublicKeyParts;
    if pk.n().bits() < 1024 {
        bail!("failed to decrypt: crypto/rsa: 1024-bit keys are the minimum");
    }
    let out = pk
        .decrypt(rsa::Pkcs1v15Encrypt, &ct)
        .map_err(|_| anyhow!("failed to decrypt: crypto/rsa: decryption error"))?;
    Ok(string(utf8(out)?))
}

// ─── CSV (Go's encoding/csv) ────────────────────────────────────────────────

/// Go's `csv.Reader` records: `,` separated, `"` quoting, blank lines skipped, no lazy quotes.
fn csv_records(s: &str) -> Result<Vec<Vec<String>>> {
    // Lines, `\r\n` read as `\n`, keeping the line number for errors.
    let text = s.replace("\r\n", "\n");
    let text = text.strip_suffix('\r').unwrap_or(&text).to_string();
    let chars: Vec<char> = text.chars().collect();
    let mut records = Vec::new();
    let mut i = 0;
    let mut line = 1;
    while i < chars.len() {
        if chars[i] == '\n' {
            i += 1;
            line += 1;
            continue;
        }
        let rec_line = line;
        let mut fields = Vec::new();
        loop {
            let mut field = String::new();
            if chars.get(i) == Some(&'"') {
                i += 1;
                loop {
                    match chars.get(i) {
                        None => bail!(
                            "CSV parse error on line {rec_line}: extraneous or missing \" in \
                             quoted-field"
                        ),
                        Some('"') if chars.get(i + 1) == Some(&'"') => {
                            field.push('"');
                            i += 2;
                        }
                        Some('"') => {
                            i += 1;
                            match chars.get(i) {
                                None | Some(',') | Some('\n') => break,
                                _ => bail!(
                                    "CSV parse error on line {line}: extraneous or missing \" \
                                     in quoted-field"
                                ),
                            }
                        }
                        Some(&c) => {
                            if c == '\n' {
                                line += 1;
                            }
                            field.push(c);
                            i += 1;
                        }
                    }
                }
            } else {
                while let Some(&c) = chars.get(i) {
                    if c == ',' || c == '\n' {
                        break;
                    }
                    if c == '"' {
                        bail!("CSV parse error on line {line}: bare \" in non-quoted-field");
                    }
                    field.push(c);
                    i += 1;
                }
            }
            fields.push(field);
            match chars.get(i) {
                Some(',') => i += 1,
                Some('\n') => {
                    i += 1;
                    line += 1;
                    break;
                }
                _ => break,
            }
        }
        records.push(fields);
    }
    Ok(records)
}

fn csvdecode(s: &str) -> Result<Json> {
    let records = csv_records(s)?;
    let Some((header, rows)) = records.split_first() else {
        bail!("missing header line");
    };
    let mut seen = std::collections::HashSet::new();
    for h in header {
        if !seen.insert(h) {
            bail!("duplicate column name {h:?}");
        }
    }
    let mut out = Vec::new();
    for (n, row) in rows.iter().enumerate() {
        if row.len() != header.len() {
            bail!(
                "CSV parse error on record {}: wrong number of fields",
                n + 2
            );
        }
        let obj: serde_json::Map<String, Json> = header
            .iter()
            .cloned()
            .zip(row.iter().map(|v| string(v.clone())))
            .collect();
        out.push(Json::Object(obj));
    }
    Ok(Json::Array(out))
}

// ─── YAML (go-cty-yaml) ─────────────────────────────────────────────────────

fn yamlencode(v: &Json) -> Result<Json> {
    use super::libyaml::{Out, Style};
    // Scalars' text first: the events borrow it.
    fn texts(v: &Json, out: &mut Vec<(String, Style)>) -> Result<()> {
        match v {
            Json::Null => out.push(("null".into(), Style::Plain)),
            Json::Bool(b) => out.push((b.to_string(), Style::Plain)),
            Json::Number(n) => out.push((number::to_text(n)?, Style::Plain)),
            Json::String(s) => out.push((s.clone(), string_style(s))),
            Json::Array(items) => items.iter().try_for_each(|i| texts(i, out))?,
            Json::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                for k in keys {
                    out.push((k.clone(), string_style(k)));
                    texts(&m[k], out)?;
                }
            }
        }
        Ok(())
    }
    fn string_style(s: &str) -> super::libyaml::Style {
        match s.contains('\n') {
            true => super::libyaml::Style::Literal,
            false => super::libyaml::Style::DoubleQuoted,
        }
    }
    fn events<'a>(
        v: &Json,
        scalars: &mut std::slice::Iter<'a, (String, Style)>,
        out: &mut Vec<Out<'a>>,
    ) {
        fn scalar<'a>(scalars: &mut std::slice::Iter<'a, (String, Style)>, out: &mut Vec<Out<'a>>) {
            if let Some((s, st)) = scalars.next() {
                out.push(Out::Scalar(s, *st));
            }
        }
        match v {
            Json::Array(items) => {
                out.push(Out::SequenceStart);
                for i in items {
                    events(i, scalars, out);
                }
                out.push(Out::SequenceEnd);
            }
            Json::Object(m) => {
                out.push(Out::MappingStart);
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                for k in keys {
                    scalar(scalars, out);
                    events(&m[k], scalars, out);
                }
                out.push(Out::MappingEnd);
            }
            _ => scalar(scalars, out),
        }
    }
    let mut scalars = Vec::new();
    texts(v, &mut scalars)?;
    if scalars
        .iter()
        .any(|(s, _)| s.chars().any(|c| c as u32 > 0xFFFF))
    {
        return Err(unsupported(
            "yamlencode: characters past U+FFFF (such as emoji) are not supported",
        ));
    }
    let mut out = Vec::new();
    events(v, &mut scalars.iter(), &mut out);
    let text = super::libyaml::emit(&out)?;
    // go-yaml ends a document whose root is a plain scalar with "..." and no other; this
    // libyaml ends one after a kept block scalar instead.
    let text = text
        .strip_suffix("\n...\n")
        .map_or(text.clone(), |t| format!("{t}\n"));
    let root_plain = matches!(v, Json::Null | Json::Bool(_) | Json::Number(_));
    Ok(string(match root_plain {
        true => format!("{text}...\n"),
        false => text,
    }))
}

const YAML_TAG: &str = "tag:yaml.org,2002:";

/// The value of a scalar (go-cty-yaml's `resolveScalar`); `Ok(None)` is the merge key `<<`.
fn yaml_scalar(tag: &str, src: &str, style: super::libyaml::Style) -> Result<Option<Json>> {
    use super::libyaml::Style;
    let short = tag.strip_prefix(YAML_TAG).map(|t| format!("!!{t}"));
    let tag = short.as_deref().unwrap_or(tag);
    if !matches!(
        tag,
        "" | "!!str" | "!!bool" | "!!int" | "!!float" | "!!null" | "!!timestamp" | "!!binary"
    ) {
        bail!("unsupported tag {tag:?}");
    }
    let hint = match src.bytes().next() {
        None => Some('N'),
        Some(b'+' | b'-') => Some('S'),
        Some(b'0'..=b'9') => Some('D'),
        Some(b'y' | b'Y' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'o' | b'O' | b'~') => {
            Some('M')
        }
        Some(b'.') => Some('.'),
        _ => None,
    };
    let special = |s: &str| -> Option<Json> {
        Some(match s {
            "y" | "Y" | "yes" | "Yes" | "YES" | "true" | "True" | "TRUE" | "on" | "On" | "ON" => {
                Json::Bool(true)
            }
            "n" | "N" | "no" | "No" | "NO" | "false" | "False" | "FALSE" | "off" | "Off"
            | "OFF" => Json::Bool(false),
            "" | "~" | "null" | "Null" | "NULL" => Json::Null,
            ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" | "-.inf" | "-.Inf"
            | "-.INF" => return None,
            _ => return None,
        })
    };
    let is_inf = |s: &str| {
        matches!(s.trim_start_matches(['+', '-']), ".inf" | ".Inf" | ".INF") && !s.starts_with("+-")
    };
    let num = |s: &str| -> Result<Option<Json>> {
        match number::parse_text(s)? {
            Some(d) => Ok(Some(d.to_json()?)),
            None => Ok(None),
        }
    };
    let mut tag = tag.to_string();
    if hint.is_some() && tag != "!!str" && tag != "!!binary" {
        if matches!(style, Style::SingleQuoted | Style::DoubleQuoted) {
            return Ok(Some(string(src)));
        }
        if is_inf(src) {
            return Err(unsupported(
                "yamldecode: infinite numbers are not supported",
            ));
        }
        if let Some(v) = special(src) {
            return Ok(Some(v));
        }
        if tag.is_empty() && matches!(src, ".nan" | ".NaN" | ".NAN") {
            bail!("floating point NaN is not supported");
        }
        match hint {
            Some('.') => {
                if let Some(v) = num(src)? {
                    return Ok(Some(v));
                }
            }
            Some('D' | 'S') => {
                if tag.is_empty() || tag == "!!timestamp" {
                    if let Some(t) = yaml_timestamp(src)? {
                        return Ok(Some(string(t)));
                    }
                }
                let int = regex::Regex::new(r"\A(?:[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)\z")?;
                let float = regex::Regex::new(
                    r"\A[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?\z",
                )?;
                if int.is_match(src) {
                    tag = "!!int".into();
                } else if float.is_match(src) {
                    tag = "!!float".into();
                }
            }
            _ => {}
        }
    }
    if tag.is_empty() && src == "<<" {
        return Ok(None);
    }
    Ok(Some(match tag.as_str() {
        "!!str" => string(src),
        "!!binary" => {
            base64_decode(src)
                .map_err(|_| anyhow!("cannot parse {src:?} as !!binary: not valid base64"))?;
            string(src)
        }
        "!!bool" => match special(src) {
            Some(Json::Bool(b)) => Json::Bool(b),
            _ => bail!("cannot parse {src:?} as !!bool"),
        },
        "!!int" | "!!float" => {
            let plain = src.replace('_', "");
            if let Some(v) = num(&plain)? {
                v
            } else if let Some(i) = go_parse_int(&plain) {
                serde_json::Number::from_i128(i).map_or(Json::Null, Json::Number)
            } else {
                bail!("cannot parse {src:?} as {tag}")
            }
        }
        "!!timestamp" => match yaml_timestamp(src)? {
            Some(t) => string(t),
            None => bail!("cannot parse {src:?} as !!timestamp"),
        },
        "!!null" => Json::Null,
        _ => string(src),
    }))
}

/// Go's `strconv.ParseInt(s, 0, 64)` (then `ParseUint`), for `0x`, `0o`, `0b` and `0` forms.
fn go_parse_int(s: &str) -> Option<i128> {
    let (neg, body) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let lower = body.to_ascii_lowercase();
    let (radix, digits) = if let Some(d) = lower.strip_prefix("0x") {
        (16, d)
    } else if let Some(d) = lower.strip_prefix("0o") {
        (8, d)
    } else if let Some(d) = lower.strip_prefix("0b") {
        (2, d)
    } else if lower.len() > 1 && lower.starts_with('0') {
        (8, &lower[1..])
    } else {
        (10, lower.as_str())
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return None;
    }
    let v = u64::from_str_radix(digits, radix).ok()? as i128;
    let v = if neg { -v } else { v };
    (i64::try_from(v).is_ok() || (!neg && u64::try_from(v).is_ok())).then_some(v)
}

/// go-cty-yaml's `parseTimestamp`, as RFC 3339 text.
fn yaml_timestamp(s: &str) -> Result<Option<String>> {
    let none = Ok(None);
    let re = regex::Regex::new(
        r"\A([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})(?:([Tt ])([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,]([0-9]+))?(Z|[+-][0-9]{2}:[0-9]{2})?)?\z",
    )?;
    let Some(c) = re.captures(s) else {
        return none;
    };
    let n = |i: usize| {
        c.get(i)
            .and_then(|m| m.as_str().parse::<u32>().ok())
            .unwrap_or(99)
    };
    let (y, mo, d) = (n(1) as i32, n(2), n(3));
    let Some(date) = chrono::NaiveDate::from_ymd_opt(y, mo, d) else {
        return none;
    };
    let (h, mi, se) = match c.get(4) {
        Some(_) => (n(5), n(6), n(7)),
        None => (0, 0, 0),
    };
    // "T"/"t" layouts need a zone; the space layout has none (UTC).
    let zone = c.get(9).map(|m| m.as_str());
    match (c.get(4).map(|m| m.as_str()), zone) {
        (Some("T" | "t"), None) | (Some(" "), Some(_)) => return none,
        _ => {}
    }
    if h > 23 || mi > 59 || se > 59 {
        return none;
    }
    let off = match zone {
        None | Some("Z") => 0,
        Some(z) => {
            let sign = if z.starts_with('-') { -1 } else { 1 };
            let (hh, mm) = (z[1..3].parse::<i32>()?, z[4..6].parse::<i32>()?);
            if hh > 23 || mm > 59 {
                // Go accepts offsets up to 24:60 (`+23:60` is +24:00), which oxid does not.
                if hh <= 24 && mm <= 60 {
                    return Err(unsupported(
                        "yamldecode: a zone offset of 24 hours or 60 minutes",
                    ));
                }
                return none;
            }
            sign * (hh * 3600 + mm * 60)
        }
    };
    let t = FixedOffset::east_opt(off)
        .zip(date.and_hms_opt(h, mi, se))
        .and_then(|(tz, dt)| tz.from_local_datetime(&dt).single());
    match t {
        Some(t) => Ok(Some(rfc3339(&t)?)),
        None => none,
    }
}

fn yamldecode(src: &str) -> Result<Json> {
    use super::libyaml::Event;
    // Where this libyaml (0.2.5) accepts what go-yaml's port (0.1) rejects.
    if src.contains("\\/") {
        return Err(unsupported("yamldecode: the `\\/` escape is not supported"));
    }
    for line in src.lines() {
        if let Some(v) = line.strip_prefix("%YAML") {
            if v.trim() != "1.1" {
                bail!("found incompatible YAML document");
            }
        }
    }
    let input = if src.is_empty() { "\n" } else { src };
    let events = super::libyaml::parse(input)?;
    let mut it = events.into_iter().peekable();
    if it.next() != Some(Event::StreamStart) {
        bail!("missing stream start token");
    }
    if it.next() != Some(Event::DocumentStart) {
        bail!("missing start of document");
    }
    let mut anchors: BTreeMap<String, Option<Json>> = BTreeMap::new();
    let v = yaml_value(&mut it, &mut anchors, 0)?;
    match it.next() {
        Some(Event::DocumentEnd) => {}
        Some(Event::DocumentStart) => bail!("only a single document is allowed"),
        _ => bail!("unexpected extra content after value"),
    }
    if it.next() != Some(Event::StreamEnd) {
        bail!("unexpected extra content after value");
    }
    Ok(v)
}

type Events = std::iter::Peekable<std::vec::IntoIter<super::libyaml::Event>>;

fn yaml_value(
    it: &mut Events,
    anchors: &mut BTreeMap<String, Option<Json>>,
    depth: usize,
) -> Result<Json> {
    use super::libyaml::Event;
    if depth > 500 {
        return Err(unsupported(
            "yamldecode: nesting deeper than 500 is not supported",
        ));
    }
    let begin = |anchors: &mut BTreeMap<String, Option<Json>>, a: &str| {
        if !a.is_empty() {
            anchors.insert(a.to_string(), None);
        }
    };
    let done = |anchors: &mut BTreeMap<String, Option<Json>>, a: &str, v: &Json| {
        if !a.is_empty() {
            anchors.insert(a.to_string(), Some(v.clone()));
        }
    };
    match it.next() {
        Some(Event::Scalar {
            anchor,
            tag,
            value,
            style,
        }) => {
            begin(anchors, &anchor);
            // The merge key as a value is the string "<<".
            let v = yaml_scalar(&tag, &value, style)?.unwrap_or_else(|| string("<<"));
            done(anchors, &anchor, &v);
            Ok(v)
        }
        Some(Event::Alias(name)) => match anchors.get(&name) {
            Some(Some(v)) => Ok(v.clone()),
            Some(None) => bail!("cannot refer to anchor {name:?} from inside its own definition"),
            None => bail!("reference to undefined anchor {name:?}"),
        },
        Some(Event::MappingStart { anchor, tag }) => {
            if !tag.is_empty() && tag != format!("{YAML_TAG}map") {
                bail!("can't interpret mapping as {tag}");
            }
            begin(anchors, &anchor);
            let mut m = serde_json::Map::new();
            loop {
                match it.next() {
                    Some(Event::MappingEnd) => break,
                    Some(Event::Scalar {
                        tag, value, style, ..
                    }) => {
                        use unicode_normalization::{is_nfc_quick, IsNormalized};
                        if is_nfc_quick(value.chars()) != IsNormalized::Yes {
                            return Err(unsupported(
                                "yamldecode: mapping keys not in Unicode NFC are not supported",
                            ));
                        }
                        let key = match yaml_scalar(&tag, &value, style)? {
                            None => {
                                match yaml_value(it, anchors, depth + 1)? {
                                    Json::Object(o) => m.extend(o),
                                    other => {
                                        bail!("cannot merge {} into mapping", type_name(&other))
                                    }
                                }
                                continue;
                            }
                            Some(Json::Null) => bail!("mapping key cannot be null"),
                            Some(Json::String(s)) => s,
                            Some(Json::Number(n)) => number::to_text(&n)?,
                            Some(Json::Bool(b)) => b.to_string(),
                            Some(_) => bail!("only strings are allowed as mapping keys"),
                        };
                        let v = yaml_value(it, anchors, depth + 1)?;
                        m.insert(key, v);
                    }
                    _ => bail!("only strings are allowed as mapping keys"),
                }
            }
            let v = Json::Object(m);
            done(anchors, &anchor, &v);
            Ok(v)
        }
        Some(Event::SequenceStart { anchor, tag }) => {
            if !tag.is_empty() && tag != format!("{YAML_TAG}seq") {
                bail!("can't interpret sequence as {tag}");
            }
            begin(anchors, &anchor);
            let mut items = Vec::new();
            while it.peek() != Some(&Event::SequenceEnd) {
                if it.peek().is_none() {
                    bail!("expecting value but found end of stream");
                }
                items.push(yaml_value(it, anchors, depth + 1)?);
            }
            it.next();
            let v = Json::Array(items);
            done(anchors, &anchor, &v);
            Ok(v)
        }
        Some(Event::DocumentStart) => bail!("only a single document is allowed"),
        Some(Event::StreamEnd) | None => bail!("expecting value but found end of stream"),
        Some(e) => bail!("unexpected parser event {e:?}"),
    }
}

// ─── Dispatch ───────────────────────────────────────────────────────────────

/// Calls the function `name` (without `core::`) on known arguments.
pub fn call(name: &str, a: &[Json], env: &FnEnv) -> Result<Json> {
    let s = |i: usize, what: &str| str_arg(&a[i], what);
    Ok(match name {
        // Numbers
        "abs" => {
            arity(name, a, 1)?;
            let n = num_arg(&a[0], "num")?;
            match number::ambiguous(&n) {
                // Exact negation of what oxid holds.
                true => number::float_json(n.as_f64().unwrap_or_default().abs())?,
                false => Dec::from_json(&n).abs().to_json()?,
            }
        }
        "ceil" | "floor" => {
            arity(name, a, 1)?;
            let n = num_arg(&a[0], "num")?;
            if number::ambiguous(&n) {
                let f = n.as_f64().unwrap_or_default();
                let r = if name == "ceil" { f.ceil() } else { f.floor() };
                // Near a whole number the digits oxid lacks decide.
                if (f - f.round()).abs() < 1e-9 * f.abs().max(1.0) {
                    return Err(unsupported(format!(
                        "{name}: the number {n} is not held exactly"
                    )));
                }
                number::float_json(r)?
            } else {
                let d = Dec::from_json(&n);
                let i = if name == "ceil" { d.ceil() } else { d.floor() };
                big_dec(i).to_json()?
            }
        }
        "log" => {
            arity(name, a, 2)?;
            let x = float_arg(&a[0], "num")?;
            let b = float_arg(&a[1], "base")?;
            // Go's math.Log is a polynomial whose rounding (and fused multiply-adds) oxid does
            // not reproduce: only log(1, b) = 0 and log(b, b) = 1 are certain.
            // log(1, b) for b < 1 is 0 / negative, a negative zero oxid does not hold.
            if b > 0.0 && b != 1.0 && b.is_finite() && ((x == 1.0 && b > 1.0) || x == b) {
                int(i64::from(x == b))
            } else {
                return Err(unsupported(format!(
                    "log({x}, {b}): oxid does not reproduce Go's math.Log"
                )));
            }
        }
        "pow" => {
            arity(name, a, 2)?;
            let x = float_arg(&a[0], "num")?;
            let p = float_arg(&a[1], "power")?;
            float_result(go_pow(x, p)?)?
        }
        "signum" => {
            arity(name, a, 1)?;
            int(int_arg(&a[0], "num")?.signum())
        }
        "parseint" => {
            arity(name, a, 2)?;
            let Json::String(text) = not_null(&a[0], "number")? else {
                bail!(
                    "invalid value for \"number\": first argument must be a string, not {}",
                    type_name(&a[0])
                );
            };
            let base = int_arg(&a[1], "base")?;
            if !(2..=62).contains(&base) {
                bail!("invalid value for \"base\": base must be a whole number between 2 and 62 inclusive");
            }
            let parsed = parse_big_int(text, base as u32)
                .ok_or_else(|| anyhow!("cannot parse {text:?} as a base {base} integer"))?;
            big_dec(parsed).to_json()?
        }
        "range" => range(a)?,
        // Text
        "chomp" => {
            arity(name, a, 1)?;
            string(chomp(&s(0, "str")?))
        }
        "indent" => {
            arity(name, a, 2)?;
            string(indent(int_arg(&a[0], "spaces")?, &s(1, "str")?)?)
        }
        "strrev" => {
            arity(name, a, 1)?;
            let t = s(0, "str")?;
            string(graphemes(&t)?.into_iter().rev().collect::<String>())
        }
        "title" => {
            arity(name, a, 1)?;
            string(title(&s(0, "str")?)?)
        }
        "trimprefix" | "trimsuffix" => {
            arity(name, a, 2)?;
            let (t, x) = (s(0, "str")?, s(1, "prefix")?);
            let r = match name {
                "trimprefix" => t.strip_prefix(x.as_str()),
                _ => t.strip_suffix(x.as_str()),
            };
            string(r.unwrap_or(&t))
        }
        "urlencode" => {
            arity(name, a, 1)?;
            string(query_escape(&s(0, "str")?))
        }
        "urldecode" => {
            arity(name, a, 1)?;
            let t = s(0, "str")?;
            string(query_unescape(&t).context("failed to decode URL")?)
        }
        "format" => {
            if a.is_empty() {
                bail!("format() needs a format string");
            }
            string(format(&s(0, "format")?, &a[1..])?)
        }
        "formatlist" => {
            if a.is_empty() {
                bail!("formatlist() needs a format string");
            }
            formatlist(&s(0, "format")?, &a[1..])?
        }
        // Encoding
        "base64encode" => {
            arity(name, a, 1)?;
            string(base64_encode(s(0, "str")?.as_bytes()))
        }
        "base64decode" => {
            arity(name, a, 1)?;
            let t = s(0, "str")?;
            let bytes = base64_decode(&t)?;
            string(String::from_utf8(bytes).map_err(|_| {
                anyhow!("the result of decoding the provided string is not valid UTF-8")
            })?)
        }
        "base64gzip" => {
            arity(name, a, 1)?;
            s(0, "str")?;
            return Err(unsupported(
                "base64gzip: oxid cannot reproduce Go's gzip output byte for byte",
            ));
        }
        "base64gunzip" => {
            arity(name, a, 1)?;
            gunzip(&s(0, "str")?)?
        }
        "textencodebase64" => {
            arity(name, a, 2)?;
            textencode(&s(0, "string")?, &s(1, "encoding")?)?
        }
        "textdecodebase64" => {
            arity(name, a, 2)?;
            textdecode(&s(0, "source")?, &s(1, "encoding")?)?
        }
        "csvdecode" => {
            arity(name, a, 1)?;
            csvdecode(&s(0, "str")?)?
        }
        "yamlencode" => {
            arity(name, a, 1)?;
            yamlencode(&a[0])?
        }
        "yamldecode" => {
            arity(name, a, 1)?;
            yamldecode(&s(0, "src")?)?
        }
        // Hashes and crypto
        "md5" | "sha1" | "sha256" | "sha512" => {
            arity(name, a, 1)?;
            string(hex::encode(hash(name, s(0, "str")?.as_bytes())))
        }
        "base64sha256" | "base64sha512" => {
            arity(name, a, 1)?;
            string(base64_encode(&hash(&name[6..], s(0, "str")?.as_bytes())))
        }
        "uuidv5" => {
            arity(name, a, 2)?;
            uuidv5(&s(0, "namespace")?, &s(1, "name")?)?
        }
        "uuid" => {
            arity(name, a, 0)?;
            match env.phase(name)? {
                Phase::Plan => unknown(),
                Phase::Apply => string(uuid::Uuid::new_v4().hyphenated().to_string()),
            }
        }
        "bcrypt" => {
            if a.is_empty() || a.len() > 2 {
                bail!("bcrypt() takes one or two arguments");
            }
            let t = s(0, "str")?;
            let cost = a.get(1).map(|c| int_arg(c, "cost")).transpose()?;
            match env.phase(name)? {
                Phase::Plan => unknown(),
                Phase::Apply => bcrypt_hash(&t, cost)?,
            }
        }
        "rsadecrypt" => {
            arity(name, a, 2)?;
            rsadecrypt(&s(0, "ciphertext")?, &s(1, "privatekey")?)?
        }
        // Time
        "timestamp" => {
            arity(name, a, 0)?;
            match env.phase(name)? {
                Phase::Plan => unknown(),
                Phase::Apply => string(rfc3339(&Utc::now().fixed_offset())?),
            }
        }
        "plantimestamp" => {
            arity(name, a, 0)?;
            match (env.plan_timestamp, env.phase) {
                (Some(t), _) => string(rfc3339(&t.fixed_offset())?),
                (None, Some(_)) => unknown(),
                (None, None) => return Err(unsupported(
                    "plantimestamp() needs the plan's start time, which this evaluation does not have",
                )),
            }
        }
        "formatdate" => {
            arity(name, a, 2)?;
            string(formatdate(&s(0, "format")?, &s(1, "time")?)?)
        }
        "timeadd" => {
            arity(name, a, 2)?;
            timeadd(&s(0, "timestamp")?, &s(1, "duration")?)?
        }
        "timecmp" => {
            arity(name, a, 2)?;
            let x = parse_go_rfc3339(&s(0, "timestamp_a")?)?;
            let y = parse_go_rfc3339(&s(1, "timestamp_b")?)?;
            int(match x.cmp(&y) {
                Ordering::Less => -1,
                Ordering::Equal => 0,
                Ordering::Greater => 1,
            })
        }
        // Collections
        "coalescelist" => {
            if a.is_empty() {
                bail!("at least one argument is required");
            }
            if a.iter().any(|v| !v.is_array()) {
                bail!("coalescelist arguments must be lists or tuples");
            }
            a.iter()
                .find(|v| v.as_array().is_some_and(|l| !l.is_empty()))
                .cloned()
                .ok_or_else(|| anyhow!("no non-null arguments"))?
        }
        "chunklist" => {
            arity(name, a, 2)?;
            let list = list_arg(&a[0], "list")?;
            let size = int_arg(&a[1], "size").context("invalid size")?;
            if size < 0 {
                bail!("the size argument must be positive");
            }
            if list.is_empty() {
                Json::Array(Vec::new())
            } else if size == 0 {
                Json::Array(vec![Json::Array(list.clone())])
            } else {
                Json::Array(
                    list.chunks(size as usize)
                        .map(|c| Json::Array(c.to_vec()))
                        .collect(),
                )
            }
        }
        "index" => {
            arity(name, a, 2)?;
            let Json::Array(list) = &a[0] else {
                bail!("argument must be a list or tuple");
            };
            if a[1].is_null() {
                bail!("invalid value for \"value\": argument must not be null");
            }
            if list.is_empty() {
                bail!("cannot search an empty list");
            }
            let i = list
                .iter()
                .position(|v| strict_equal(v, &a[1]))
                .ok_or_else(|| anyhow!("item not found"))?;
            int(i as i64)
        }
        "matchkeys" => {
            arity(name, a, 3)?;
            let values = list_arg(&a[0], "values")?;
            let keys = list_arg(&a[1], "keys")?;
            let search = list_arg(&a[2], "searchset")?;
            if values.len() != keys.len() {
                bail!("length of keys and values should be equal");
            }
            // keys and searchset convert to one element type.
            let all: Vec<Json> = keys.iter().chain(search).cloned().collect();
            let all =
                super::eval::unify(&all).context("keys and searchset must be of the same type")?;
            let (k, sset) = all.split_at(keys.len());
            Json::Array(
                k.iter()
                    .zip(values)
                    .filter(|(key, _)| sset.iter().any(|x| strict_equal(key, x)))
                    .map(|(_, v)| v.clone())
                    .collect(),
            )
        }
        "setproduct" => setproduct(a)?,
        "setunion" | "setintersection" | "setsubtract" => {
            if name == "setsubtract" {
                arity(name, a, 2)?;
            }
            set_op(name, a)?
        }
        "sort" => {
            arity(name, a, 1)?;
            let list = list_arg(&a[0], "list")?;
            let mut out = list
                .iter()
                .enumerate()
                .map(|(i, v)| match v {
                    Json::Null => {
                        bail!("given list element {i} is null; a null string cannot be sorted")
                    }
                    v => str_arg(v, "list"),
                })
                .collect::<Result<Vec<String>>>()?;
            out.sort();
            Json::Array(out.into_iter().map(string).collect())
        }
        "transpose" => {
            arity(name, a, 1)?;
            let Json::Object(m) = not_null(&a[0], "values")? else {
                bail!("invalid value for \"values\": map of list of string required");
            };
            let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (k, v) in m {
                let Json::Array(items) = v else {
                    bail!("invalid value for \"values\": element {k:?}: list of string required");
                };
                for item in items {
                    let x = match item {
                        Json::Null => bail!("cannot use null string for [{k:?}]"),
                        v => str_arg(v, "values")?,
                    };
                    let e = out.entry(x).or_default();
                    e.push(k.clone());
                    e.sort();
                }
            }
            Json::Object(
                out.into_iter()
                    .map(|(k, v)| (k, Json::Array(v.into_iter().map(string).collect())))
                    .collect(),
            )
        }
        // Network
        "cidrhost" => {
            arity(name, a, 2)?;
            cidrhost(&s(0, "prefix")?, big_int_arg(&a[1], "hostnum")?)?
        }
        "cidrsubnet" => {
            arity(name, a, 3)?;
            cidrsubnet(
                &s(0, "prefix")?,
                int_arg(&a[1], "newbits")?,
                big_int_arg(&a[2], "netnum")?,
            )?
        }
        "cidrnetmask" => {
            arity(name, a, 1)?;
            cidrnetmask(&s(0, "prefix")?)?
        }
        "cidrsubnets" => {
            if a.is_empty() {
                bail!("cidrsubnets() needs a prefix");
            }
            let prefix = s(0, "prefix")?;
            let bits = a[1..]
                .iter()
                .map(|b| int_arg(b, "newbits"))
                .collect::<Result<Vec<_>>>()?;
            cidrsubnets(&prefix, &bits)?
        }
        "cidrcontains" => {
            arity(name, a, 2)?;
            cidrcontains(
                &s(0, "containing_prefix")?,
                &s(1, "contained_ip_or_prefix")?,
            )?
        }
        // Filesystem
        "file" => {
            arity(name, a, 1)?;
            let p = s(0, "path")?;
            let bytes = read_file(&p)?;
            string(String::from_utf8(bytes).map_err(|_| {
                anyhow!(
                    "contents of {p} are not valid UTF-8; use the filebase64 function to obtain \
                     the Base64 encoded contents"
                )
            })?)
        }
        "filebase64" => {
            arity(name, a, 1)?;
            string(base64_encode(&read_file(&s(0, "path")?)?))
        }
        "filemd5" | "filesha1" | "filesha256" | "filesha512" => {
            arity(name, a, 1)?;
            string(hex::encode(hash(&name[4..], &read_file(&s(0, "path")?)?)))
        }
        "filebase64sha256" | "filebase64sha512" => {
            arity(name, a, 1)?;
            let bytes = read_file(&s(0, "path")?)?;
            string(base64_encode(&hash(&name[10..], &bytes)))
        }
        "fileexists" => {
            arity(name, a, 1)?;
            fileexists(&s(0, "path")?)?
        }
        "fileset" => {
            arity(name, a, 2)?;
            fileset(&s(0, "path")?, &s(1, "pattern")?)?
        }
        "basename" => {
            arity(name, a, 1)?;
            string(basename(&s(0, "path")?))
        }
        "dirname" => {
            arity(name, a, 1)?;
            string(dirname(&s(0, "path")?))
        }
        "abspath" => {
            arity(name, a, 1)?;
            string(abspath(&s(0, "path")?)?)
        }
        "pathexpand" => {
            arity(name, a, 1)?;
            string(expand_home(&s(0, "path")?)?)
        }
        // Values
        "ephemeralasnull" => {
            arity(name, a, 1)?;
            a[0].clone()
        }
        "templatefile" | "templatestring" | "issensitive" => {
            return Err(unsupported(format!("{name}() is not supported yet")))
        }
        other => bail!("call to unknown function `{other}()` (not supported by oxid)"),
    })
}

/// Go's `math.Pow` for whole powers (repeated squaring of the mantissa, as Go does it) and
/// powers of ±1/2 (square roots, correctly rounded in both); other powers go through Go's
/// `Exp` and `Log`, which oxid does not reproduce.
fn go_pow(x: f64, y: f64) -> Result<f64> {
    let refuse = || {
        unsupported(format!(
            "pow({x}, {y}): oxid does not reproduce Go's math.Pow"
        ))
    };
    if y == 0.0 || x == 1.0 {
        return Ok(1.0);
    }
    if y == 1.0 {
        return Ok(x);
    }
    if x == 0.0 || !x.is_normal() || !y.is_finite() {
        // Zero, infinities and subnormals take Go's special cases.
        if x == 0.0 && y > 0.0 && y.fract() == 0.0 && y % 2.0 != 0.0 {
            return Ok(x);
        }
        if x == 0.0 && y > 0.0 {
            return Ok(0.0);
        }
        return Err(refuse());
    }
    if y == 0.5 {
        return Ok(x.sqrt());
    }
    if y == -0.5 {
        return Ok(1.0 / x.sqrt());
    }
    let yi = y.abs().trunc();
    if y.abs().fract() != 0.0 {
        if x < 0.0 {
            return Ok(f64::NAN);
        }
        return Err(refuse());
    }
    if yi >= (1u64 << 63) as f64 {
        return Err(refuse());
    }
    // frexp: x = x1 * 2^xe, x1 in [0.5, 1)
    let frexp = |v: f64| -> (f64, i64) {
        let bits = v.to_bits();
        let e = ((bits >> 52) & 0x7ff) as i64 - 1022;
        (f64::from_bits((bits & !(0x7ff << 52)) | (1022 << 52)), e)
    };
    let (mut x1, mut xe) = frexp(x);
    let (mut a1, mut ae) = (1.0f64, 0i64);
    let mut i = yi as i64;
    while i != 0 {
        if !(-(1 << 12)..=(1 << 12)).contains(&xe) {
            // Go's catastrophic over- or underflow: an infinity or zero.
            return Err(refuse());
        }
        if i & 1 == 1 {
            a1 *= x1;
            ae += xe;
        }
        x1 *= x1;
        xe <<= 1;
        if x1 < 0.5 {
            x1 += x1;
            xe -= 1;
        }
        i >>= 1;
    }
    if y < 0.0 {
        a1 = 1.0 / a1;
        ae = -ae;
    }
    // ldexp, within the normal range only (Go's subnormal rounding is not reproduced).
    let (m, e) = frexp(a1);
    let e = e + ae;
    if !(-1021..=1024).contains(&e) {
        return Err(refuse());
    }
    Ok(m * 2f64.powi(e as i32))
}

/// A number for a function OpenTofu computes in float64 (`log`, `pow`).
fn float_arg(v: &Json, what: &str) -> Result<f64> {
    let n = num_arg(v, what)?;
    Ok(n.as_f64().unwrap_or_default())
}

/// A float64 result, which cty holds with 53 bits: a whole number past 2^53 prints differently
/// from its exact value, and NaN is an error.
fn float_result(f: f64) -> Result<Json> {
    if f.is_nan() {
        bail!("panic in function implementation: Float.SetFloat64(NaN)");
    }
    if f.is_finite() && f.fract() == 0.0 && f.abs() > 9_007_199_254_740_992.0 {
        return Err(unsupported(format!(
            "the result {f} is past the 53 bits oxid holds a float result to"
        )));
    }
    // cty holds the float64 itself: its exact binary value, which oxid can hold only when it
    // is a short decimal (`0.5`, not `0.1000000000000000055…`).
    if f.is_finite() && f.fract() != 0.0 {
        let exact = Dec::parse(&format!("{f:.1100}")).unwrap_or_else(Dec::zero);
        if exact.digits() > 15 {
            return Err(unsupported(format!(
                "the float result {f} is not a decimal oxid holds exactly"
            )));
        }
    }
    number::float_json(f)
}

fn big_dec(i: num_bigint_dig::BigInt) -> Dec {
    Dec::parse(&i.to_string()).unwrap_or_else(Dec::zero)
}

/// Go's `big.Int.SetString(s, base)` for bases 2 to 62.
fn parse_big_int(s: &str, base: u32) -> Option<num_bigint_dig::BigInt> {
    let (neg, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut v = num_bigint_dig::BigInt::from(0u8);
    for c in digits.bytes() {
        let d = match c {
            b'0'..=b'9' => u32::from(c - b'0'),
            b'a'..=b'z' => u32::from(c - b'a') + 10,
            b'A'..=b'Z' if base <= 36 => u32::from(c - b'A') + 10,
            b'A'..=b'Z' => u32::from(c - b'A') + 36,
            _ => return None,
        };
        if d >= base {
            return None;
        }
        v = v * base + d;
    }
    Some(if neg { -v } else { v })
}

/// cty's `range`.
fn range(a: &[Json]) -> Result<Json> {
    let nums = a
        .iter()
        .map(|v| dec_arg(v, "params"))
        .collect::<Result<Vec<_>>>()?;
    let one = Dec::from_i128(1);
    let (start, end, step) = match nums.as_slice() {
        [e] if e.is_negative() => (Dec::zero(), e.clone(), one.neg()),
        [e] => (Dec::zero(), e.clone(), one),
        [s, e] if e.cmp(s) == Ordering::Less => (s.clone(), e.clone(), one.neg()),
        [s, e] => (s.clone(), e.clone(), one),
        [s, e, st] => (s.clone(), e.clone(), st.clone()),
        _ => bail!("must have one, two, or three arguments"),
    };
    let down = step.is_negative();
    if down && end.cmp(&start) == Ordering::Greater {
        bail!("end must be less than start when step is negative");
    }
    if !down && end.cmp(&start) == Ordering::Less {
        bail!("end must be greater than start when step is positive");
    }
    let mut out = Vec::new();
    let mut n = number::Sum::from_dec(&start);
    loop {
        let stop = match down {
            true => n.cmp_dec(&end) != Ordering::Greater,
            false => n.cmp_dec(&end) != Ordering::Less,
        };
        if stop {
            break;
        }
        if out.len() >= 1024 {
            bail!(
                "more than 1024 values were generated; either decrease the difference between \
                 start and end or use a smaller step"
            );
        }
        out.push(n.value()?);
        n.add_dec(&step);
    }
    Ok(Json::Array(out))
}

/// cty's `Equals` without conversion: values of different types are not equal.
fn strict_equal(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Number(x), Json::Number(y)) => number::compare(x, y) == Ordering::Equal,
        (Json::Array(x), Json::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| strict_equal(p, q))
        }
        (Json::Object(x), Json::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| strict_equal(v, w)))
        }
        _ => a == b,
    }
}

// ─── Regular expressions (Go's RE2 syntax on Rust's regex) ──────────────────

/// A Go `Regexp.Expand` template for `re` in Rust's syntax. Go reads `$name` and `${name}`
/// with `name` the longest run of letters (category L), decimal digits (Nd) and `_`; a name of
/// ASCII digits without a leading zero is a group number, any other names a group (or
/// nothing); a `$` that starts no valid name is itself. Each reference becomes `${index}` (or
/// nothing), so Rust's own name rules never apply.
pub(crate) fn go_template(t: &str, re: &regex::Regex) -> String {
    use super::unicode15::{contains, DIGIT, LETTER};
    let c: Vec<char> = t.chars().collect();
    let word = |ch: char| ch == '_' || contains(LETTER, ch) || contains(DIGIT, ch);
    let mut out = String::new();
    let mut i = 0;
    while i < c.len() {
        if c[i] != '$' {
            out.push(c[i]);
            i += 1;
            continue;
        }
        if c.get(i + 1) == Some(&'$') {
            out.push_str("$$");
            i += 2;
            continue;
        }
        let brace = c.get(i + 1) == Some(&'{');
        let start = i + 1 + usize::from(brace);
        let end = (start..c.len()).find(|&j| !word(c[j])).unwrap_or(c.len());
        let closed = !brace || c.get(end) == Some(&'}');
        if end == start || !closed {
            // Not a reference: the `$` is itself.
            out.push_str("$$");
            i += 1;
            continue;
        }
        let name: String = c[start..end].iter().collect();
        let number = name.bytes().all(|b| b.is_ascii_digit())
            && name.len() <= 8
            && !(name.starts_with('0') && name.len() > 1);
        if number {
            out.push_str(&format!("${{{}}}", name.parse::<u32>().unwrap_or(0)));
        } else if let Some(k) = re.capture_names().position(|n| n == Some(name.as_str())) {
            out.push_str(&format!("${{{k}}}"));
        }
        i = end + usize::from(brace);
    }
    out
}

/// regexp/syntax's `canonicalName`: the first letter upper case, the rest lower case, without
/// spaces, underscores or hyphens (bytes; other bytes unchanged).
fn go_canonical_name(name: &str) -> String {
    let mut out = Vec::new();
    let mut first = true;
    for &c in name.as_bytes() {
        if matches!(c, b'_' | b'-' | b' ') {
            continue;
        }
        out.push(if first {
            first = false;
            c.to_ascii_uppercase()
        } else {
            c.to_ascii_lowercase()
        });
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A Go `regexp` pattern compiled with Rust's `regex`, translated where the two differ: Go's
/// `\d`, `\w`, `\s` and `\b` are ASCII-only, `\Q...\E` quotes, and `[` inside a class is a
/// literal. Rust-only syntax Go rejects (`(?x)`, repetition counts past 1000) errors as in Go;
/// class set operations (`&&`, `--`, `~~`), which Go reads as literals, are refused.
pub(crate) fn go_regex(pattern: &str) -> Result<regex::Regex> {
    check_unicode15(pattern)?;
    let invalid = |what: &str| anyhow!("invalid regexp pattern: {what}");
    let c: Vec<char> = pattern.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    let mut in_class = false;
    let mut class_start = 0;
    // After a repetition operator: 1, or 2 once its lazy `?` follows.
    let mut after_rep = 0u8;
    // Go reads a count only without leading zeros (`a{01}` is literal text).
    let counted = regex::Regex::new(r"^\{(0|[1-9][0-9]*)(,(0|[1-9][0-9]*)?)?\}")?;
    let mut names: Vec<String> = Vec::new();
    // regexp/syntax's repeatIsValid: nested counted repetitions may not exceed 1000 copies.
    // Per open group: the largest need of its finished items, and the need of the last item
    // (what a repetition would repeat), where a repetition {m} of an item of need k needs
    // max(m, k * m).
    let mut frames: Vec<(u64, u64)> = vec![(0, 0)];
    while i < c.len() {
        let ch = c[i];
        if !in_class {
            let top = frames.len() - 1;
            let fold = |f: &mut (u64, u64)| {
                f.0 = f.0.max(f.1);
                f.1 = 0;
            };
            match ch {
                '(' => {
                    fold(&mut frames[top]);
                    frames.push((0, 0));
                }
                ')' if frames.len() > 1 => {
                    let f = frames.pop().unwrap_or_default();
                    let t = frames.len() - 1;
                    frames[t].1 = f.0.max(f.1);
                }
                '|' => fold(&mut frames[top]),
                '*' | '+' | '?' => {}
                '{' => {
                    let rest: String = c[i..].iter().take(30).collect();
                    match counted.captures(&rest) {
                        Some(m) => {
                            let num =
                                |g: usize| m.get(g).and_then(|x| x.as_str().parse::<u64>().ok());
                            let lo = num(1).unwrap_or(0);
                            let hi = match m.get(2) {
                                None => Some(lo),
                                Some(_) => num(3),
                            };
                            let eff = hi.unwrap_or(lo);
                            let need = match eff {
                                0 if hi == Some(0) => 0,
                                e => e.max(frames[top].1.saturating_mul(e)),
                            };
                            if (lo >= 2 || hi.unwrap_or(0) >= 2) && need > 1000 {
                                return Err(invalid("invalid repeat count"));
                            }
                            frames[top].1 = need;
                        }
                        None => fold(&mut frames[top]),
                    }
                }
                _ => fold(&mut frames[top]),
            }
            let rep_op = matches!(ch, '*' | '+' | '?')
                || ch == '{' && counted.is_match(&c[i..].iter().take(30).collect::<String>());
            after_rep = match (rep_op, after_rep, ch) {
                (true, 1, '?') => 2,
                (true, 0, _) => 1,
                (true, _, _) => return Err(invalid("invalid nested repetition operator")),
                (false, ..) => 0,
            };
        }
        if ch == '\\' {
            let Some(&e) = c.get(i + 1) else {
                return Err(invalid("trailing backslash at end of expression"));
            };
            i += 2;
            let ascii = |neg: bool, set: &str, in_class: bool| -> String {
                match (in_class, neg) {
                    (false, false) => format!("[{set}]"),
                    (_, true) => format!("[^{set}]"),
                    (true, false) => set.to_string(),
                }
            };
            match e {
                'd' => out.push_str(&ascii(false, "0-9", in_class)),
                'D' => out.push_str(&ascii(true, "0-9", in_class)),
                'w' => out.push_str(&ascii(false, "0-9A-Za-z_", in_class)),
                'W' => out.push_str(&ascii(true, "0-9A-Za-z_", in_class)),
                's' => out.push_str(&ascii(false, "\\t\\n\\x0C\\r ", in_class)),
                'S' => out.push_str(&ascii(true, "\\t\\n\\x0C\\r ", in_class)),
                'b' if !in_class => out.push_str("(?-u:\\b)"),
                'B' if !in_class => out.push_str("(?-u:\\B)"),
                'Q' if !in_class => {
                    let mut lit = String::new();
                    while i < c.len() {
                        if c[i] == '\\' && c.get(i + 1) == Some(&'E') {
                            i += 2;
                            break;
                        }
                        lit.push(c[i]);
                        i += 1;
                    }
                    out.push_str(&regex::escape(&lit));
                }
                '0'..='7' => {
                    // Up to three octal digits.
                    let mut code = e.to_digit(8).unwrap_or(0);
                    for _ in 0..2 {
                        match c.get(i).and_then(|d| d.to_digit(8)) {
                            Some(d) => {
                                code = code * 8 + d;
                                i += 1;
                            }
                            None => break,
                        }
                    }
                    out.push_str(&format!("\\x{{{code:x}}}"));
                }
                'p' | 'P' => {
                    // A Unicode class: Go knows general categories and scripts (by name, `^`
                    // negating); Rust knows more, which Go rejects.
                    let (mut neg, name) = match c.get(i) {
                        Some('{') => {
                            let end = (i..c.len())
                                .find(|&j| c[j] == '}')
                                .ok_or_else(|| invalid("invalid character class range"))?;
                            let name: String = c[i + 1..end].iter().collect();
                            i = end + 1;
                            (e == 'P', name)
                        }
                        Some(&n) => {
                            i += 1;
                            (e == 'P', n.to_string())
                        }
                        None => return Err(invalid("invalid character class range")),
                    };
                    let name = match name.strip_prefix('^') {
                        Some(n) => {
                            neg = !neg;
                            n.to_string()
                        }
                        None => name,
                    };
                    // Go's lookup: its canonical name, then categories, scripts and category
                    // aliases (regexp_classes.rs); Rust is given the class by its plain name.
                    let canonical = go_canonical_name(&name);
                    let Ok(k) = super::regexp_classes::GO_REGEXP_CLASSES
                        .binary_search_by(|(n, _)| n.cmp(&canonical.as_str()))
                    else {
                        return Err(invalid("invalid character class range"));
                    };
                    let class = match super::regexp_classes::GO_REGEXP_CLASSES[k].1 {
                        "any" => "Any".to_string(),
                        "assigned" => "Assigned".to_string(),
                        "ascii" => "ASCII".to_string(),
                        t => match t.split_once(':') {
                            Some(("sc", n)) => format!("sc={n}"),
                            Some((_, n)) => n.to_string(),
                            None => t.to_string(),
                        },
                    };
                    let frag = format!("\\{}{{{class}}}", if neg { 'P' } else { 'p' });
                    if regex::Regex::new(&frag).is_err() {
                        return Err(unsupported(format!(
                            "regex: the class {name:?} is not supported"
                        )));
                    }
                    out.push_str(&frag);
                }
                'x' if c.get(i) == Some(&'{') => {
                    let end = (i..c.len())
                        .find(|&j| c[j] == '}')
                        .ok_or_else(|| invalid("invalid escape sequence"))?;
                    let hex: String = c[i + 1..end].iter().collect();
                    let code = u32::from_str_radix(&hex, 16)
                        .map_err(|_| invalid("invalid escape sequence"))?;
                    if (0xD800..=0xDFFF).contains(&code) {
                        return Err(unsupported(
                            "regex: a surrogate code point is not supported",
                        ));
                    }
                    out.push_str(&format!("\\x{{{hex}}}"));
                    i = end + 1;
                }
                'a' | 'f' | 't' | 'n' | 'r' | 'v' | 'x' | 'A' | 'z' => {
                    out.push('\\');
                    out.push(e);
                }
                'b' | 'B' => {
                    out.push('\\');
                    out.push(e);
                }
                e if e.is_ascii_alphanumeric() => {
                    return Err(invalid(&format!("invalid escape sequence: `\\{e}`")))
                }
                // Go escapes only ASCII punctuation.
                e if !e.is_ascii() => {
                    return Err(invalid(&format!("invalid escape sequence: `\\{e}`")))
                }
                // Any other character escaped is itself (Rust reads `\<` and `\>` as word
                // boundaries).
                e => out.push_str(&regex::escape(&e.to_string())),
            }
            continue;
        }
        if in_class {
            match ch {
                ']' if i > class_start => in_class = false,
                '[' if c.get(i + 1) == Some(&':') => {
                    // A POSIX class: copy through its closing `:]`.
                    let end = (i + 2..c.len().saturating_sub(1))
                        .find(|&j| c[j] == ':' && c[j + 1] == ']');
                    match end {
                        Some(j) => {
                            let name: String = c[i + 2..j].iter().collect();
                            const POSIX: &[&str] = &[
                                "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph",
                                "lower", "print", "punct", "space", "upper", "word", "xdigit",
                            ];
                            if !POSIX.contains(&name.trim_start_matches('^')) {
                                return Err(invalid("invalid character class range"));
                            }
                            out.extend(&c[i..j + 2]);
                            i = j + 2;
                            continue;
                        }
                        None => {
                            out.push_str("\\[");
                            i += 1;
                            continue;
                        }
                    }
                }
                '[' => {
                    out.push_str("\\[");
                    i += 1;
                    continue;
                }
                '&' | '-' | '~' if c.get(i + 1) == Some(&ch) => {
                    return Err(unsupported(format!(
                        "regex: `{ch}{ch}` in a character class is not supported"
                    )))
                }
                _ => {}
            }
            out.push(ch);
            i += 1;
            continue;
        }
        match ch {
            '[' => {
                in_class = true;
                out.push('[');
                i += 1;
                if c.get(i) == Some(&'^') {
                    out.push('^');
                    i += 1;
                }
                // A `]` first in the class is a literal.
                class_start = i + 1;
                if c.get(i) == Some(&']') {
                    out.push_str("\\]");
                    i += 1;
                }
                continue;
            }
            '(' if c.get(i + 1) == Some(&'?') => {
                // `(?` opens a group: its `?` is no repetition.
                out.push_str("(?");
                i += 2;
                after_rep = 0;
                // Named groups: Go takes names of letters, digits and `_` (repeats too); Rust
                // takes no leading digit and no repeat. Flag groups hold only Go's flags.
                let named = match (c.get(i), c.get(i + 1)) {
                    (Some('P'), Some('<')) => Some(i + 2),
                    (Some('<'), _) => Some(i + 1),
                    _ => None,
                };
                if let Some(start) = named {
                    let end = (start..c.len())
                        .find(|&j| c[j] == '>')
                        .ok_or_else(|| invalid("invalid named capture"))?;
                    let name: String = c[start..end].iter().collect();
                    if name.is_empty()
                        || !name
                            .chars()
                            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                    {
                        return Err(invalid("invalid named capture"));
                    }
                    if name.starts_with(|ch: char| ch.is_ascii_digit()) || names.contains(&name) {
                        return Err(unsupported(format!(
                            "regex: the group name {name:?} is not supported"
                        )));
                    }
                    names.push(name);
                }
                if named.is_none() {
                    let mut j = i;
                    while j < c.len() && c[j] != ')' && c[j] != ':' {
                        if !"imsU-".contains(c[j]) {
                            return Err(invalid("invalid or unsupported Perl syntax"));
                        }
                        j += 1;
                    }
                }
                continue;
            }
            '{' => {
                // Go caps repetition counts at 1000.
                let rest: String = c[i..].iter().take(30).collect();
                if let Some(m) = counted.captures(&rest) {
                    let too_big = |g: usize| {
                        m.get(g)
                            .and_then(|x| x.as_str().parse::<u64>().ok())
                            .is_some_and(|n| n > 1000)
                    };
                    if too_big(1) || too_big(3) {
                        return Err(invalid("invalid repeat count"));
                    }
                    // The whole count at once, so what follows it is seen after a repetition.
                    let text = m.get(0).map_or("", |x| x.as_str());
                    out.push_str(text);
                    i += text.chars().count();
                    continue;
                } else {
                    // Not a repetition (`a{,3}`): a literal brace in Go.
                    out.push_str("\\{");
                    i += 1;
                    continue;
                }
            }
            _ => {}
        }
        out.push(ch);
        i += 1;
    }
    // What the translation passed is Go syntax: if Rust still rejects it, oxid cannot run it
    // (and must not let try/can take it for Go's rejection).
    regex::Regex::new(&out).map_err(|e| {
        let msg = e.to_string();
        unsupported(format!(
            "regex: not supported: {}",
            msg.lines().last().unwrap_or(&msg)
        ))
    })
}
