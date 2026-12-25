//! OpenTofu's built-in functions on typed values.
//!
//! Each function follows OpenTofu 1.11.5 (cty's stdlib and OpenTofu's own `lang/funcs`): the
//! same value, type and marks, or an error where OpenTofu errors. Every call goes through the
//! wrapper in `funcspec.rs` (go-cty's `Function.Call`), which converts the arguments to their
//! parameters' types and decides what nulls, unknowns and marks do, so an implementation here
//! sees an unknown or a marked argument only where its parameter allows one. What oxid cannot
//! reproduce exactly raises [`Unsupported`], which `try` and `can` do not catch.
//! tests/functions_test.rs compares every function with values captured from `tofu console`
//! (tests/fixtures/functions/corpus.json).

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
use crate::cty::json::json_text;
use crate::cty::number::{dyadic, float_text};
pub(crate) use crate::cty::set::{check_unicode15, go_quote, set_order};
use crate::cty::{convert, unify, Marks, Number, Type, Value};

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
#[derive(Debug, Default, Clone)]
pub struct FnEnv {
    /// `plantimestamp()`: when the plan started (kept in a saved plan for apply).
    pub plan_timestamp: Option<DateTime<Utc>>,
    pub phase: Option<Phase>,
    /// The files functions read (path as read, SHA-256 of the contents), when kept: a saved
    /// plan records those its plan read, and apply checks them before changing anything.
    pub reads: Option<std::sync::Arc<std::sync::Mutex<BTreeMap<String, String>>>>,
    /// What `provider::…` functions are called with; `None` where no provider runs.
    pub functions: Option<std::sync::Arc<super::provider_functions::ProviderFunctions>>,
    /// The deprecation warnings evaluation met in this run (design 0007, 4.6), each once;
    /// `None`: not collected.
    pub deprecations: Option<std::sync::Arc<std::sync::Mutex<Vec<Deprecation>>>>,
}

/// A deprecation warning met while the configuration is evaluated, with OpenTofu's summary
/// and detail: a module call setting a deprecated variable, or a reference to a deprecated
/// output of a module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deprecation {
    pub summary: String,
    pub detail: String,
    /// The module call it comes from has a relative-path source (`-deprecation=module:local`
    /// keeps only these).
    pub local: bool,
}

impl FnEnv {
    pub fn new(phase: Phase, plan_timestamp: DateTime<Utc>) -> Self {
        Self {
            plan_timestamp: Some(plan_timestamp),
            phase: Some(phase),
            reads: None,
            functions: None,
            deprecations: Some(std::sync::Arc::default()),
        }
    }

    /// Record `d`, unless it is recorded already.
    pub fn note_deprecation(&self, d: Deprecation) {
        if let Some(all) = &self.deprecations {
            let mut all = all.lock().unwrap_or_else(|p| p.into_inner());
            if !all.contains(&d) {
                all.push(d);
            }
        }
    }

    /// The deprecation warnings recorded, in the order met.
    pub fn deprecations(&self) -> Vec<Deprecation> {
        (self.deprecations.iter())
            .flat_map(|all| all.lock().unwrap_or_else(|p| p.into_inner()).clone())
            .collect()
    }

    fn phase(&self, name: &str) -> Result<Phase> {
        self.phase.ok_or_else(|| {
            unsupported(format!(
                "{name}() needs the plan/apply phase, which this evaluation does not have"
            ))
        })
    }
}

// ─── Arguments ──────────────────────────────────────────────────────────────

/// A string argument (the wrapper converted it, and it is known and not null).
fn text(v: &Value) -> Result<&str> {
    match v.unmarked() {
        Value::String(s) => Ok(s),
        v => bail!("a string is required, got {}", v.ty().friendly_name()),
    }
}

fn num(v: &Value) -> Result<&Number> {
    match v.unmarked() {
        Value::Number(n) => Ok(n),
        v => bail!("a number is required, got {}", v.ty().friendly_name()),
    }
}

/// A number as gocty converts it to a Go `int`.
fn whole(v: &Value) -> Result<i64> {
    let n = num(v)?;
    match n.is_int().then(|| n.as_i64()).flatten() {
        Some(i) => Ok(i),
        None => bail!(
            "value must be a whole number, between -9223372036854775808 and 9223372036854775807"
        ),
    }
}

/// A whole number of any size (gocty to `*big.Int`), as far as oxid holds it.
fn big_whole(v: &Value, what: &str) -> Result<i128> {
    use num_traits::ToPrimitive;
    let d = num(v)?
        .to_dec()
        .filter(Dec::is_int)
        .ok_or_else(|| anyhow!("value must be a whole number"))?;
    d.trunc().to_i128().ok_or_else(|| {
        unsupported(format!(
            "{what}: numbers of 128 bits or more are not supported"
        ))
    })
}

/// A number as gocty converts it to a Go `float64`: the nearest one.
fn float(v: &Value) -> Result<f64> {
    let n = num(v)?;
    let f = match n.as_f64() {
        Some(f) => f,
        None => n.text().parse::<f64>()?,
    };
    // gocty refuses a finite number past f64's range (one too small becomes 0).
    if f.is_infinite() && !n.is_infinite() {
        let max = format!("{:.6}", f64::MAX);
        bail!("value must be between -{max} and {max} inclusive.");
    }
    Ok(f)
}

/// An error about one argument (go-cty's `ArgError`), as hclsyntax prints it: named by its
/// parameter. `Unsupported` stays as it is.
fn arg_error(param: &str, e: anyhow::Error) -> anyhow::Error {
    match e.downcast_ref::<Unsupported>() {
        Some(_) => e,
        None => anyhow!("Invalid value for {param:?} parameter: {e}."),
    }
}

fn vstr(s: impl AsRef<str>) -> Value {
    Value::string(s.as_ref())
}

/// cty's `NumberIntVal`: 64 bits.
fn vint(i: i64) -> Value {
    Value::Number(Number::int(i))
}

// `format` reads its arguments as JSON.

fn not_null<'a>(v: &'a Json, what: &str) -> Result<&'a Json> {
    match v {
        Json::Null => bail!("invalid value for \"{what}\": argument must not be null"),
        v => Ok(v),
    }
}

/// A `number` argument of `format`: numbers, and strings that are decimal numbers.
fn num_arg(v: &Json, what: &str) -> Result<serde_json::Number> {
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

fn bool_arg(v: &Json, what: &str) -> Result<bool> {
    match not_null(v, what)? {
        Json::Bool(b) => Ok(*b),
        Json::String(s) if s == "true" || s == "1" => Ok(true),
        Json::String(s) if s == "false" || s == "0" => Ok(false),
        _ => bail!("invalid value for \"{what}\": bool required"),
    }
}

fn string(s: impl Into<String>) -> Json {
    Json::String(s.into())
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

/// Path separators: Go's `filepath` also takes `\\` on Windows.
const SEPARATORS: &[char] = if cfg!(windows) { &['/', '\\'] } else { &['/'] };

/// Go's `filepath.Base`.
fn basename(path: &str) -> String {
    if path.is_empty() {
        return ".".into();
    }
    let trimmed = path.trim_end_matches(SEPARATORS);
    let trimmed = &trimmed[volume_len(trimmed)..];
    let base = trimmed.rsplit(SEPARATORS).next().unwrap_or(trimmed);
    match base.is_empty() {
        true => std::path::MAIN_SEPARATOR_STR.into(),
        false => base.to_string(),
    }
}

/// Go's `filepath.Dir`: the volume (Windows) as it is, then the rest up to its last separator,
/// cleaned.
fn dirname(path: &str) -> String {
    let vol = volume_len(path);
    let rest = &path[vol..];
    let end = rest.rfind(SEPARATORS).map_or(0, |i| i + 1);
    let dir = to_native(clean(&to_slash(&rest[..end])));
    match dir == "." && vol > 2 {
        true => path[..vol].to_string(),
        false => format!("{}{dir}", &path[..vol]),
    }
}

/// The length of the volume name at the start of `path` (Go's `volumeNameLen`): `C:`, or
/// `\\host\share` (either separator) on Windows; 0 elsewhere.
// shortcut: device paths (`\\?\`, `\\.\UNC\`) are read as UNC names; Go names their
// volume a little differently.
fn volume_len(path: &str) -> usize {
    if !cfg!(windows) {
        return 0;
    }
    let b = path.as_bytes();
    let sep = |c: u8| c == b'/' || c == b'\\';
    if b.len() >= 2 && b[1] == b':' {
        return 2;
    }
    if b.len() < 2 || !sep(b[0]) || !sep(b[1]) {
        return 0;
    }
    // `\\host\share`: up to the second separator after the leading two.
    (2..b.len())
        .filter(|&i| sep(b[i]))
        .nth(1)
        .unwrap_or(b.len())
}

/// A cleaned `/` path in the platform's form, as Go's `filepath.Clean` returns it: `\\` on
/// Windows.
fn to_native(path: String) -> String {
    match cfg!(windows) {
        true => path.replace('/', "\\"),
        false => path,
    }
}

/// `path` with the platform's separator as `/` (Go's `filepath.ToSlash`).
pub(crate) fn to_slash(path: &str) -> String {
    path.replace(std::path::MAIN_SEPARATOR, "/")
}

fn home() -> Result<String> {
    // Windows: go-homedir's `HOME`, then `USERPROFILE`.
    let home = match cfg!(windows) {
        true => crate::svchost::home().map(|h| to_slash(&h.to_string_lossy())),
        false => std::env::var("HOME").ok(),
    };
    home.ok_or_else(|| anyhow!("failed to expand ~: $HOME is not set"))
}

/// go-homedir's `Expand`.
fn expand_home(path: &str) -> Result<String> {
    if !path.starts_with('~') {
        return Ok(path.to_string());
    }
    if path.len() > 1 && !path[1..].starts_with(['/', '\\']) {
        bail!("cannot expand user-specific home dir");
    }
    Ok(to_native(clean(&format!(
        "{}/{}",
        home()?,
        to_slash(&path[1..])
    ))))
}

/// A path a file function reads: `~` expanded, relative to the working directory, cleaned.
fn file_path(path: &str) -> Result<PathBuf> {
    let p = expand_home(path).context("failed to expand ~")?;
    Ok(PathBuf::from(clean(&p)))
}

/// The text of the file at `path`, as `file()` reads it.
pub(crate) fn read_text_file(path: &str, env: &FnEnv) -> Result<String> {
    String::from_utf8(read_file(path, env)?).map_err(|_| {
        anyhow!(
            "contents of {path} are not valid UTF-8; use the filebase64 function to obtain the \
             Base64 encoded contents"
        )
    })
}

fn read_file(path: &str, env: &FnEnv) -> Result<Vec<u8>> {
    use std::io::Read;
    let p = file_path(path)?;
    let failed = |e: std::io::Error| match e.kind() {
        std::io::ErrorKind::NotFound => anyhow!(
            "no file exists at {path}; this function works only with files that are \
             distributed as part of the configuration source code"
        ),
        _ => anyhow!("failed to read {path}: {e}"),
    };
    // A device or a FIFO (`/dev/zero`) may never end; a directory fails to read, as before.
    // Checked before opening too: opening a FIFO waits for a writer. Unix opens without
    // blocking, so one swapped in after the check fails the check below instead of hanging.
    let special = |m: &std::fs::Metadata| !m.is_file() && !m.is_dir();
    if std::fs::metadata(&p)
        .map_err(failed)
        .as_ref()
        .is_ok_and(special)
    {
        bail!("failed to read {path}: not a regular file");
    }
    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut open, libc::O_NONBLOCK);
    let file = open.open(&p).map_err(failed)?;
    let meta = file.metadata().map_err(failed)?;
    if !meta.is_file() && !meta.is_dir() {
        bail!("failed to read {path}: not a regular file");
    }
    let cap = crate::provider::registry::MAX_LARGE as u64;
    if meta.len() > cap {
        bail!("failed to read {path}: larger than {} MiB", cap >> 20);
    }
    let mut data = Vec::with_capacity(meta.len() as usize);
    file.take(cap + 1).read_to_end(&mut data).map_err(failed)?;
    if data.len() as u64 > cap {
        bail!("failed to read {path}: larger than {} MiB", cap >> 20);
    }
    if let Some(reads) = &env.reads {
        use sha2::Digest;
        let digest = hex::encode(sha2::Sha256::digest(&data));
        let mut reads = reads.lock().unwrap_or_else(|e| e.into_inner());
        reads.insert(p.to_string_lossy().into_owned(), digest);
    }
    Ok(data)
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
    // Go's `filepath.Abs` (GetFullPathNameW), in `/` form as OpenTofu returns it.
    #[cfg(windows)]
    return Ok(to_slash(&std::path::absolute(path)?.to_string_lossy()));
    #[cfg(not(windows))]
    {
        if path.starts_with('/') {
            return Ok(clean(path));
        }
        Ok(clean(&format!("{}/{path}", go_getwd()?)))
    }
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
    // `/` form on Windows, as OpenTofu's `path.cwd` (filepath.ToSlash).
    Ok(to_slash(&std::env::current_dir()?.to_string_lossy()))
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

/// The largest text `base64gunzip` makes: a few KiB of gzip can expand a thousandfold.
const MAX_GUNZIP: usize = 256 << 20;

fn gunzip(s: &str) -> Result<Json> {
    use std::io::Read;
    let bytes = base64_decode(s)?;
    let mut out = Vec::new();
    flate2::read::MultiGzDecoder::new(bytes.as_slice())
        .take(MAX_GUNZIP as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| anyhow!("failed to gunzip bytestream: {e}"))?;
    if out.len() > MAX_GUNZIP {
        return Err(unsupported(
            "base64gunzip: a result larger than 256 MiB is not supported",
        ));
    }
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
    let v = yaml_value(&mut it, &mut anchors, 0, &mut 0)?;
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

/// The most values a yamldecode result may hold, each alias counting every value it repeats:
/// nested aliases otherwise expand a small document exponentially.
const YAML_MAX_NODES: usize = 1_000_000;

/// The values in `v`, itself included.
fn json_nodes(v: &Json) -> usize {
    1 + match v {
        Json::Array(a) => a.iter().map(json_nodes).sum(),
        Json::Object(o) => o.values().map(json_nodes).sum(),
        _ => 0,
    }
}

/// `nodes`: the values produced so far (see [`YAML_MAX_NODES`]).
fn yaml_value(
    it: &mut Events,
    anchors: &mut BTreeMap<String, Option<Json>>,
    depth: usize,
    nodes: &mut usize,
) -> Result<Json> {
    use super::libyaml::Event;
    if depth > 500 {
        return Err(unsupported(
            "yamldecode: nesting deeper than 500 is not supported",
        ));
    }
    let mut count = |n: usize| match nodes.checked_add(n).filter(|t| *t <= YAML_MAX_NODES) {
        Some(t) => {
            *nodes = t;
            Ok(())
        }
        None => Err(unsupported(
            "yamldecode: a document holding more than 1000000 values (aliases repeat theirs) \
             is not supported",
        )),
    };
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
            count(1)?;
            begin(anchors, &anchor);
            // The merge key as a value is the string "<<".
            let v = yaml_scalar(&tag, &value, style)?.unwrap_or_else(|| string("<<"));
            done(anchors, &anchor, &v);
            Ok(v)
        }
        Some(Event::Alias(name)) => match anchors.get(&name) {
            Some(Some(v)) => count(json_nodes(v)).map(|_| v.clone()),
            Some(None) => bail!("cannot refer to anchor {name:?} from inside its own definition"),
            None => bail!("reference to undefined anchor {name:?}"),
        },
        Some(Event::MappingStart { anchor, tag }) => {
            if !tag.is_empty() && tag != format!("{YAML_TAG}map") {
                bail!("can't interpret mapping as {tag}");
            }
            count(1)?;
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
                                match yaml_value(it, anchors, depth + 1, nodes)? {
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
                        let v = yaml_value(it, anchors, depth + 1, nodes)?;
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
            count(1)?;
            begin(anchors, &anchor);
            let mut items = Vec::new();
            while it.peek() != Some(&Event::SequenceEnd) {
                if it.peek().is_none() {
                    bail!("expecting value but found end of stream");
                }
                items.push(yaml_value(it, anchors, depth + 1, nodes)?);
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

/// Calls the built-in function `name` (without `core::`) as OpenTofu does: through the wrapper
/// of `funcspec.rs`, which converts the arguments to their parameters' types and applies
/// go-cty's rules for nulls, unknowns and marks before [`implementation`] runs.
pub fn call(name: &str, args: &[Value], env: &FnEnv) -> Result<Value> {
    super::funcspec::call(name, args, env)
}

/// Whether `name` (without `core::`) is a built-in function.
pub fn is_function(name: &str) -> bool {
    super::funcspec::spec(name).is_some()
}

/// The return type of `name` for `a` (go-cty's `Spec.Type`, which may refuse the arguments),
/// where it depends on them; else `declared`, the type the specification gives. The arguments
/// are converted, and unmarked where their parameters do not allow marks.
pub(crate) fn return_type(name: &str, a: &[Value], declared: &Type) -> Result<Type> {
    let want = |t: Type| to_type_check(&a[0], &t).map(|_| t);
    Ok(match name {
        "length" => match a[0].unmarked() {
            Value::Bool(_)
            | Value::Number(_)
            | Value::Unknown(Type::Bool | Type::Number, _)
            | Value::Null(Type::Bool | Type::Number) => {
                bail!("argument must be a string, a collection type, or a structural type")
            }
            _ => Type::Number,
        },
        "contains" | "issensitive" => Type::Bool,
        "index" | "sum" => Type::Number,
        "concat" => concat_type(a)?,
        "element" => element_type(a)?,
        "coalesce" => {
            unify(&types(a)).ok_or_else(|| anyhow!("all arguments must have the same type"))?
        }
        "coalescelist" => coalescelist_type(a)?,
        "distinct" => a[0].ty(),
        "chunklist" => Type::list(a[0].ty()),
        "flatten" => flatten_type(&a[0])?,
        "keys" => keys_type(&a[0])?,
        "values" => values_type(&a[0])?,
        "lookup" => lookup_type(a)?,
        "matchkeys" => {
            unify(&[a[1].ty(), a[2].ty()])
                .ok_or_else(|| anyhow!("keys and searchset must be of the same type"))?;
            a[0].ty()
        }
        "merge" => merge_type(a)?,
        "one" => one_type(&a[0])?,
        "reverse" => reverse_type(&a[0])?,
        "setproduct" => setproduct_type(a)?,
        "setunion" | "setintersection" | "setsubtract" => set_op_type(a)?,
        "slice" => slice_type(a)?,
        "zipmap" => zipmap_type(a)?,
        "regex" | "regexall" => {
            let ty = match a[0].unmarked() {
                Value::String(p) => go_regex(p)
                    .and_then(|re| regex_type(&re))
                    .map_err(|e| arg_error("pattern", e))?,
                _ => Type::Dynamic,
            };
            match name {
                "regex" => ty,
                _ => Type::list(ty),
            }
        }
        "parseint" => match a[0].ty() {
            Type::String => Type::Number,
            t => bail!(
                "Invalid value for \"number\" parameter: first argument must be a string, not {}.",
                t.friendly_name()
            ),
        },
        "tostring" => want(Type::String)?,
        "tonumber" => want(Type::Number)?,
        "tobool" => want(Type::Bool)?,
        "tolist" => want(Type::list(Type::Dynamic))?,
        "toset" => want(Type::set(Type::Dynamic))?,
        "tomap" => want(Type::map(Type::Dynamic))?,
        "sensitive" | "nonsensitive" | "ephemeralasnull" => a[0].ty(),
        _ => declared.clone(),
    })
}

/// Runs the function `name` on `a`, its arguments as the wrapper prepared them (converted,
/// unmarked where the parameter does not allow marks, known where it does not allow unknowns),
/// with `ret` from [`return_type`].
pub(crate) fn implementation(name: &str, a: &[Value], ret: &Type, env: &FnEnv) -> Result<Value> {
    Ok(match name {
        // Types and marks.
        "tostring" | "tonumber" | "tobool" | "tolist" | "toset" | "tomap" => to_type(&a[0], ret)?,
        "sensitive" => {
            // Provider diagnostics and log lines are masked with it (see `RUN_SECRETS`).
            let mut secrets = Vec::new();
            super::eval::value_string_leaves(&a[0], &mut secrets);
            super::eval::note_run_secrets(&secrets);
            a[0].clone().mark(Marks::SENSITIVE)
        }
        // Removes the sensitive mark on the value itself only.
        "nonsensitive" => a[0].clone().unmark_only(Marks::SENSITIVE),
        "issensitive" => match a[0].is_known() {
            true => Value::Bool(a[0].marks().contains(Marks::SENSITIVE)),
            false => Value::unknown(Type::Bool),
        },
        "ephemeralasnull" => ephemeral_as_null(&a[0]),
        // Collections.
        "length" => length(&a[0])?,
        "concat" => concat(a, ret)?,
        "element" => element(a, ret)?,
        "index" => index(a)?,
        "keys" => keys(&a[0], ret)?,
        "values" => values(&a[0], ret)?,
        "lookup" => lookup(a, ret)?,
        "merge" => merge(a, ret)?,
        "flatten" => flatten(&a[0], ret)?,
        "distinct" => distinct(&a[0], ret)?,
        "contains" => contains(a)?,
        "coalesce" => coalesce(a, ret)?,
        "coalescelist" => coalescelist(a, ret)?,
        "compact" => compact(&a[0])?,
        "one" => one(&a[0], ret)?,
        "reverse" => reverse(&a[0], ret)?,
        "sort" => sort(&a[0])?,
        "transpose" => transpose(&a[0])?,
        "chunklist" => chunklist(a)?,
        "matchkeys" => matchkeys(a, ret)?,
        "range" => range(a)?,
        "zipmap" => zipmap(a, ret)?,
        "slice" => slice(a, ret)?,
        "alltrue" | "anytrue" => all_any(name == "alltrue", &a[0])?,
        "setunion" | "setintersection" | "setsubtract" => set_op(name, a, ret)?,
        "setproduct" => setproduct(a, ret)?,
        // Numbers, at the precision go-cty gives each result.
        "sum" => sum(&a[0])?,
        "min" | "max" => min_max(name == "min", a)?,
        "abs" => {
            let (v, marks) = a[0].clone().unmark();
            let n = num(&v)?;
            let n = match n.is_negative() {
                true => n.neg(),
                false => n.clone(),
            };
            Value::Number(n).mark(marks)
        }
        "ceil" | "floor" => Value::Number(num(&a[0])?.round_whole(name == "ceil")),
        // go-cty: math.Log(num) / math.Log(base), with no rounding of its own.
        "log" => float_value(go_log(float(&a[0])?) / go_log(float(&a[1])?))?,
        "pow" => float_value(go_pow(float(&a[0])?, float(&a[1])?)?)?,
        "signum" => vint(whole(&a[0])?.signum()),
        "parseint" => {
            let text = self::text(&a[0])?;
            let base = whole(&a[1]).map_err(|e| arg_error("base", e))?;
            if !(2..=62).contains(&base) {
                bail!(
                    "Invalid value for \"base\" parameter: base must be a whole number between \
                     2 and 62 inclusive."
                );
            }
            let parsed = parse_big_int(text, base as u32).ok_or_else(|| {
                anyhow!(
                    "Invalid value for \"number\" parameter: cannot parse {} as a base {base} \
                     integer.",
                    go_quote(text)
                )
            })?;
            Value::Number(Number::big_int(parsed))
        }
        // Encoders and decoders.
        "jsonencode" => match &a[0] {
            v if !v.is_wholly_known() => Value::unknown(Type::String),
            v if v.is_null() => vstr("null"),
            v => vstr(crate::cty::json::encode(v, &v.ty())?),
        },
        "jsondecode" => {
            let s = text(&a[0])?;
            let ty = crate::cty::json::implied_type(s)?;
            nfc_attributes(&ty)?;
            crate::cty::json::decode(s, &ty)?
        }
        "yamlencode" => match &a[0] {
            v if !v.is_wholly_known() => Value::unknown(Type::String),
            v => json_value(&yamlencode(&arg_json(name, v)?)?, &Type::String)?,
        },
        "yamldecode" => json_value(&yamldecode(text(&a[0])?)?, &Type::Dynamic)?,
        "csvdecode" => csvdecode(text(&a[0])?)?,
        // Text with typed results or unknowns.
        "format" => match a[1..].iter().all(Value::is_wholly_known) {
            true => vstr(format(text(&a[0])?, &args_json(name, &a[1..])?)?),
            false => Value::unknown(Type::String),
        },
        "formatlist" => formatlist(text(&a[0])?, &a[1..])?,
        "join" => join(a)?,
        "split" => {
            let (sep, s) = (text(&a[0])?, text(&a[1])?);
            // Go's strings.Split: an empty separator splits into characters.
            let parts: Vec<Value> = match sep.is_empty() {
                true => s.chars().map(|c| vstr(c.to_string())).collect(),
                false => s.split(sep).map(vstr).collect(),
            };
            Value::list(Type::String, parts)?
        }
        "startswith" => match &a[0] {
            _ if text(&a[1])?.is_empty() => Value::Bool(true),
            v if !v.is_known() => Value::unknown(Type::Bool),
            v => Value::Bool(text(v)?.starts_with(text(&a[1])?)),
        },
        "regex" | "regexall" => regex(name == "regexall", a, ret)?,
        _ => {
            // The rest take and give primitives. A parameter that allows marks (a file path)
            // gives its marks to the result, as each Go implementation does itself.
            let marks = a.iter().fold(Marks::NONE, |m, v| m.union(v.marks()));
            primitive(name, a, ret, env)?.mark(marks)
        }
    })
}

/// The functions that take and give primitives (`ret`, a string, number, bool or a collection
/// of strings).
fn primitive(name: &str, a: &[Value], ret: &Type, env: &FnEnv) -> Result<Value> {
    let s = |i: usize| text(&a[i]);
    let json = |j: Json| json_value(&j, ret);
    Ok(match name {
        // Text
        "chomp" => vstr(chomp(s(0)?)),
        "indent" => vstr(indent(whole(&a[0])?, s(1)?)?),
        "strrev" => vstr(graphemes(s(0)?)?.into_iter().rev().collect::<String>()),
        "title" => vstr(title(s(0)?)?),
        "lower" => vstr(simple_case(s(0)?, false)?),
        "upper" => vstr(simple_case(s(0)?, true)?),
        "trimspace" => vstr(s(0)?.trim()),
        "trim" => {
            let cutset = s(1)?;
            vstr(s(0)?.trim_matches(|c| cutset.contains(c)))
        }
        "trimprefix" => vstr(s(0)?.strip_prefix(s(1)?).unwrap_or(s(0)?)),
        "trimsuffix" => vstr(s(0)?.strip_suffix(s(1)?).unwrap_or(s(0)?)),
        "endswith" => Value::Bool(s(0)?.ends_with(s(1)?)),
        "strcontains" => Value::Bool(s(0)?.contains(s(1)?)),
        "substr" => vstr(substr(s(0)?, whole(&a[1])?, whole(&a[2])?)?),
        "replace" => {
            let (t, old, new) = (s(0)?, s(1)?, s(2)?);
            if old.len() > 1 && old.starts_with('/') && old.ends_with('/') {
                let re = go_regex(&old[1..old.len() - 1])?;
                check_unicode15(t)?;
                let template = go_template(new, &re);
                vstr(re.replace_all(t, template.as_str()))
            } else {
                vstr(t.replace(old, new))
            }
        }
        "urlencode" => vstr(query_escape(s(0)?)),
        "urldecode" => vstr(query_unescape(s(0)?).context("failed to decode URL")?),
        // Encoding
        "base64encode" => vstr(base64_encode(s(0)?.as_bytes())),
        "base64decode" => {
            let bytes = base64_decode(s(0)?)?;
            vstr(String::from_utf8(bytes).map_err(|_| {
                anyhow!("the result of decoding the provided string is not valid UTF-8")
            })?)
        }
        "base64gzip" => {
            return Err(unsupported(
                "base64gzip: oxid cannot reproduce Go's gzip output byte for byte",
            ))
        }
        "base64gunzip" => json(gunzip(s(0)?)?)?,
        "textencodebase64" => json(textencode(s(0)?, s(1)?)?)?,
        "textdecodebase64" => json(textdecode(s(0)?, s(1)?)?)?,
        // Hashes and crypto
        "md5" | "sha1" | "sha256" | "sha512" => vstr(hex::encode(hash(name, s(0)?.as_bytes()))),
        "base64sha256" | "base64sha512" => vstr(base64_encode(&hash(&name[6..], s(0)?.as_bytes()))),
        "uuidv5" => json(uuidv5(s(0)?, s(1)?)?)?,
        "uuid" => match env.phase(name)? {
            Phase::Plan => Value::unknown(Type::String),
            Phase::Apply => vstr(uuid::Uuid::new_v4().hyphenated().to_string()),
        },
        "bcrypt" => {
            if a.len() > 2 {
                bail!("bcrypt() takes one or two arguments");
            }
            let t = s(0)?;
            let cost = a.get(1).map(whole).transpose()?;
            match env.phase(name)? {
                Phase::Plan => Value::unknown(Type::String),
                Phase::Apply => json(bcrypt_hash(t, cost)?)?,
            }
        }
        "rsadecrypt" => json(rsadecrypt(s(0)?, s(1)?)?)?,
        // Time
        "timestamp" => match env.phase(name)? {
            Phase::Plan => Value::unknown(Type::String),
            Phase::Apply => vstr(rfc3339(&Utc::now().fixed_offset())?),
        },
        "plantimestamp" => match (env.plan_timestamp, env.phase) {
            (Some(t), _) => vstr(rfc3339(&t.fixed_offset())?),
            (None, Some(_)) => Value::unknown(Type::String),
            (None, None) => {
                return Err(unsupported(
                    "plantimestamp() needs the plan's start time, which this evaluation does \
                     not have",
                ))
            }
        },
        "formatdate" => vstr(formatdate(s(0)?, s(1)?)?),
        "timeadd" => json(timeadd(s(0)?, s(1)?)?)?,
        "timecmp" => {
            let x = parse_go_rfc3339(s(0)?)?;
            let y = parse_go_rfc3339(s(1)?)?;
            vint(match x.cmp(&y) {
                Ordering::Less => -1,
                Ordering::Equal => 0,
                Ordering::Greater => 1,
            })
        }
        // Network
        "cidrhost" => json(cidrhost(s(0)?, big_whole(&a[1], "hostnum")?)?)?,
        "cidrsubnet" => json(cidrsubnet(
            s(0)?,
            whole(&a[1])?,
            big_whole(&a[2], "netnum")?,
        )?)?,
        "cidrnetmask" => json(cidrnetmask(s(0)?)?)?,
        "cidrsubnets" => {
            let bits = a[1..]
                .iter()
                .map(|v| whole(v).map_err(|e| arg_error("newbits", e)))
                .collect::<Result<Vec<_>>>()?;
            json(cidrsubnets(s(0)?, &bits)?)?
        }
        "cidrcontains" => json(cidrcontains(s(0)?, s(1)?)?)?,
        // Filesystem
        "file" => vstr(read_text_file(s(0)?, env)?),
        "filebase64" => vstr(base64_encode(&read_file(s(0)?, env)?)),
        "filemd5" | "filesha1" | "filesha256" | "filesha512" => {
            vstr(hex::encode(hash(&name[4..], &read_file(s(0)?, env)?)))
        }
        "filebase64sha256" | "filebase64sha512" => {
            vstr(base64_encode(&hash(&name[10..], &read_file(s(0)?, env)?)))
        }
        "fileexists" => json(fileexists(s(0)?)?)?,
        "fileset" => json(fileset(s(0)?, s(1)?)?)?,
        "basename" => vstr(basename(s(0)?)),
        "dirname" => vstr(dirname(s(0)?)),
        "abspath" => vstr(abspath(s(0)?)?),
        "pathexpand" => vstr(expand_home(s(0)?)?),
        "templatefile" | "templatestring" => return super::eval::render_template(name, a, env),
        other => bail!("call to unknown function `{other}()` (not supported by oxid)"),
    })
}

// ─── Type conversion functions ──────────────────────────────────────────────

/// OpenTofu's `MakeToFunc` type check: whether go-cty has an (unsafe) conversion of `v`'s type
/// to `want`, with OpenTofu's messages.
fn to_type_check(v: &Value, want: &Type) -> Result<()> {
    let got = v.ty();
    if got == *want || convert(&Value::unknown(got.clone()), want).is_ok() {
        return Ok(());
    }
    bail!(
        "Invalid value for \"v\" parameter: {}.",
        match (&got, want) {
            (Type::Tuple(_), Type::Tuple(_)) => format!(
                "incompatible tuple type for conversion: {}",
                crate::cty::convert::mismatch_message(&got, want)
            ),
            (Type::Object(_), Type::Object(_)) => format!(
                "incompatible object type for conversion: {}",
                crate::cty::convert::mismatch_message(&got, want)
            ),
            _ => format!(
                "cannot convert {} to {}",
                got.friendly_name(),
                want.friendly_name_for_constraint()
            ),
        }
    )
}

/// OpenTofu's `MakeToFunc`: `v` (known, maybe null) converted to `want`, its marks kept where
/// they were.
fn to_type(v: &Value, want: &Type) -> Result<Value> {
    let got = v.ty();
    let bad = |what: String| anyhow!("Invalid value for \"v\" parameter: {what}.");
    convert(v, want).map_err(|_| {
        let (val, _) = v.clone().unmark_deep();
        // A decimal whose exponent oxid's numbers do not reach (`1e100000`) is a number to
        // OpenTofu.
        if let (Value::String(s), Type::Number) = (&val, want) {
            if is_decimal(s) {
                return unsupported(format!(
                    "the number {s} is not supported (exponent too large)"
                ));
            }
        }
        bad(match (&got, want) {
            (Type::String, Type::Bool) => format!(
                "cannot convert {} to bool; only the strings \"true\" or \"false\" are allowed",
                match &val {
                    Value::String(s) => go_quote(s),
                    _ => "string".into(),
                }
            ),
            (Type::String, Type::Number) => format!(
                "cannot convert {} to number; given string must be a decimal representation of a \
                 number",
                match &val {
                    Value::String(s) => go_quote(s),
                    _ => "string".into(),
                }
            ),
            _ => format!(
                "cannot convert {} to {}",
                got.friendly_name(),
                want.friendly_name_for_constraint()
            ),
        })
    })
}

/// Whether `s` is decimal number text: digits with an optional point, sign and exponent.
fn is_decimal(s: &str) -> bool {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mant, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], Some(&s[i + 1..])),
        None => (s, None),
    };
    let digits = mant.replacen('.', "", 1);
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && exp.is_none_or(|e| {
            let e = e.strip_prefix(['+', '-']).unwrap_or(e);
            !e.is_empty() && e.bytes().all(|b| b.is_ascii_digit())
        })
}

// ─── Collections (go-cty's stdlib and OpenTofu's lang/funcs, on typed values) ─

/// The elements of a known list, set or tuple (none for anything else).
fn elements(v: &Value) -> &[Value] {
    match v.unmarked() {
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => items,
        _ => &[],
    }
}

/// The elements of a known collection or structural value, as cty's `ElementIterator` gives
/// them (a map's or object's in key order).
fn members(v: &Value) -> Vec<Value> {
    match v.unmarked() {
        Value::Map(_, m) | Value::Object(m) => m.values().cloned().collect(),
        v => elements(v).to_vec(),
    }
}

fn types(a: &[Value]) -> Vec<Type> {
    a.iter().map(Value::ty).collect()
}

/// The element type of a list, set or map type (`Dynamic` for anything else).
fn element_of(t: &Type) -> Type {
    t.element_type().cloned().unwrap_or(Type::Dynamic)
}

/// `true` when `v` is known to equal `w` (cty's `Equals(...).True()` after `IsKnown`).
fn equal(v: &Value, w: &Value) -> Option<bool> {
    match v.equals(w).unmarked() {
        Value::Bool(b) => Some(*b),
        _ => None,
    }
}

/// OpenTofu's `ephemeralasnull`: every ephemeral part of `v` a null of its type, its other
/// marks kept (a set holds its elements' marks, so an ephemeral element nulls the set).
pub(crate) fn ephemeral_as_null(v: &Value) -> Value {
    let (inner, own) = v.clone().unmark();
    if own.contains(Marks::EPHEMERAL) {
        return Value::null(inner.ty()).mark(own.without(Marks::EPHEMERAL));
    }
    let items = |xs: &[Value]| xs.iter().map(ephemeral_as_null).collect();
    let entries = |m: &BTreeMap<String, Value>| {
        std::sync::Arc::new(
            m.iter()
                .map(|(k, x)| (k.clone(), ephemeral_as_null(x)))
                .collect(),
        )
    };
    match inner {
        Value::List(e, xs) => Value::List(e, items(&xs)),
        Value::Tuple(xs) => Value::Tuple(items(&xs)),
        Value::Map(e, m) => Value::Map(e, entries(&m)),
        Value::Object(m) => Value::Object(entries(&m)),
        other => other,
    }
    .mark(own)
}

/// OpenTofu's `length`: a string's grapheme clusters, a collection's elements, a structural
/// type's members (known from the type); the value's own marks on the result.
fn length(v: &Value) -> Result<Value> {
    let marks = v.marks();
    let n = match v.unmarked() {
        Value::Tuple(items) => items.len(),
        Value::Object(m) => m.len(),
        Value::String(s) => grapheme_count(s)?,
        Value::Unknown(Type::Tuple(ts), _) => ts.len(),
        Value::Unknown(Type::Object(o), _) => o.attrs.len(),
        Value::Unknown(Type::String | Type::Dynamic, _) => {
            return Ok(Value::unknown(Type::Number).mark(marks))
        }
        _ => return v.length(),
    };
    Ok(vint(n as i64).mark(marks))
}

fn concat_type(a: &[Value]) -> Result<Type> {
    if a.is_empty() {
        bail!("at least one argument is required");
    }
    let tys = types(a);
    if tys.iter().all(|t| matches!(t, Type::List(_))) {
        if let Some(t) = unify(&tys) {
            return Ok(t);
        }
    }
    let mut etys = Vec::new();
    for (v, t) in a.iter().zip(tys) {
        match t {
            Type::Tuple(ts) => etys.extend(ts.iter().cloned()),
            Type::List(e) if v.is_known() => {
                etys.extend(std::iter::repeat_n((*e).clone(), elements(v).len()))
            }
            Type::List(_) => return Ok(Type::Dynamic),
            t => bail!(
                "Invalid value for \"seqs\" parameter: all arguments must be lists or tuples; got \
                 {}.",
                t.friendly_name()
            ),
        }
    }
    Ok(Type::tuple(etys))
}

/// go-cty's `concat`: lists converted to their unified type, else a tuple; each argument's own
/// marks on the result, its elements' marks kept.
fn concat(a: &[Value], ret: &Type) -> Result<Value> {
    let mut marks = Marks::NONE;
    let mut vals = Vec::new();
    for v in a {
        let v = match ret {
            Type::List(_) => convert(v, ret)?,
            _ => v.clone(),
        };
        let (v, m) = v.unmark();
        marks = marks.union(m);
        vals.extend(elements(&v).iter().cloned());
    }
    Ok(match ret {
        Type::List(e) => Value::list((**e).clone(), vals)?,
        _ => Value::tuple(vals),
    }
    .mark(marks))
}

fn element_type(a: &[Value]) -> Result<Type> {
    match a[0].ty() {
        Type::List(e) => Ok((*e).clone()),
        Type::Tuple(ts) => {
            if !a[1].is_known() {
                return Ok(Type::Dynamic);
            }
            let i = whole(&a[1]).map_err(|e| anyhow!("invalid index: {e}"))?;
            if ts.is_empty() {
                bail!("cannot use element function with an empty list");
            }
            Ok(ts[i.rem_euclid(ts.len() as i64) as usize].clone())
        }
        t => bail!("cannot read elements from {}", t.friendly_name()),
    }
}

/// go-cty's `element`: the index wraps around; the list's own marks on the element.
fn element(a: &[Value], ret: &Type) -> Result<Value> {
    let i = whole(&a[1]).map_err(|e| anyhow!("invalid index: {e}"))?;
    let (list, marks) = a[0].clone().unmark();
    if !list.is_known() {
        return Ok(Value::unknown(ret.clone()));
    }
    let items = elements(&list);
    if items.is_empty() {
        bail!("cannot use element function with an empty list");
    }
    Ok(items[i.rem_euclid(items.len() as i64) as usize]
        .clone()
        .mark(marks))
}

/// OpenTofu's `index`: the first element equal to the value; unknown when an element before it
/// may be.
fn index(a: &[Value]) -> Result<Value> {
    if !matches!(a[0].ty(), Type::List(_) | Type::Tuple(_)) {
        bail!("argument must be a list or tuple");
    }
    if !a[0].is_known() {
        return Ok(Value::unknown(Type::Number));
    }
    let items = elements(&a[0]);
    if items.is_empty() {
        bail!("cannot search an empty list");
    }
    for (i, v) in items.iter().enumerate() {
        match equal(v, &a[1]) {
            None => return Ok(Value::unknown(Type::Number)),
            Some(true) => return Ok(vint(i as i64)),
            Some(false) => {}
        }
    }
    bail!("item not found")
}

fn keys_type(v: &Value) -> Result<Type> {
    match v.ty() {
        Type::Map(_) => Ok(Type::list(Type::String)),
        Type::Object(o) => Ok(Type::tuple(vec![Type::String; o.attrs.len()])),
        _ => bail!("Invalid value for \"inputMap\" parameter: must have map or object type."),
    }
}

/// go-cty's `keys`: an object's attribute names come from its type, so an unknown object has
/// known keys.
fn keys(v: &Value, ret: &Type) -> Result<Value> {
    let (m, marks) = v.clone().unmark();
    Ok(match m.ty() {
        Type::Object(o) => Value::tuple(o.attrs.keys().map(vstr).collect()),
        _ => match &m {
            Value::Map(_, entries) => {
                Value::list(Type::String, entries.keys().map(vstr).collect())?
            }
            _ => Value::unknown(ret.clone()),
        },
    }
    .mark(marks))
}

fn values_type(v: &Value) -> Result<Type> {
    match v.ty() {
        Type::Map(e) => Ok(Type::list((*e).clone())),
        Type::Object(o) => Ok(Type::tuple(o.attrs.values().cloned().collect())),
        _ => bail!("values() requires a map as the first argument"),
    }
}

/// go-cty's `values`: in key order; the map's own marks on the result.
fn values(v: &Value, ret: &Type) -> Result<Value> {
    let (m, marks) = v.clone().unmark();
    let vals: Vec<Value> = match &m {
        Value::Map(_, entries) | Value::Object(entries) => entries.values().cloned().collect(),
        _ => Vec::new(),
    };
    Ok(match ret {
        Type::Tuple(_) => Value::tuple(vals),
        t => Value::list(element_of(t), vals)?,
    }
    .mark(marks))
}

fn lookup_type(a: &[Value]) -> Result<Type> {
    if a.len() > 3 {
        bail!("lookup() takes two or three arguments, got {}", a.len());
    }
    match a[0].ty() {
        Type::Object(o) => {
            let Value::String(key) = a[1].unmarked() else {
                return Ok(Type::Dynamic);
            };
            match (o.attrs.get(&**key), a.get(2)) {
                (Some(t), _) => Ok(t.clone()),
                (None, Some(default)) => Ok(default.ty()),
                (None, None) => bail!(
                    "Invalid value for \"inputMap\" parameter: the given object has no attribute \
                     {}.",
                    go_quote(key)
                ),
            }
        }
        Type::Map(e) => {
            if let Some(default) = a.get(2) {
                convert(default, &e).map_err(|_| {
                    anyhow!(
                        "Invalid value for \"default\" parameter: the default value must have \
                         the same type as the map elements."
                    )
                })?;
            }
            Ok((*e).clone())
        }
        _ => bail!(
            "Invalid value for \"inputMap\" parameter: lookup() requires a map as the first \
             argument."
        ),
    }
}

/// OpenTofu's `lookup`: the map's and the key's own marks on the result.
fn lookup(a: &[Value], ret: &Type) -> Result<Value> {
    let (m, map_marks) = a[0].clone().unmark();
    let key_marks = a[1].marks();
    let marks = map_marks.union(key_marks);
    let key = text(&a[1])?;
    if !m.is_known() {
        return Ok(Value::unknown(ret.clone()).mark(marks));
    }
    if let Value::Map(_, entries) | Value::Object(entries) = &m {
        if let Some(v) = entries.get(key) {
            return Ok(v.clone().mark(marks));
        }
    }
    match a.get(2) {
        Some(default) => Ok(convert(default, ret)?.mark(marks)),
        None => bail!(
            "lookup failed to find key {}",
            match key_marks.is_empty() {
                true => go_quote(key),
                false => "(sensitive value)".into(),
            }
        ),
    }
}

fn merge_type(a: &[Value]) -> Result<Type> {
    let mut attrs = BTreeMap::new();
    let mut first: Option<Type> = None;
    let mut matching = true;
    let mut attrs_known = true;
    for v in a {
        let ty = v.ty();
        match &ty {
            Type::Dynamic => return Ok(Type::Dynamic),
            Type::Object(o) if !v.is_null() => {
                attrs.extend(o.attrs.iter().map(|(k, t)| (k.clone(), t.clone())))
            }
            Type::Object(_) => {}
            Type::Map(e) => match v.unmarked() {
                Value::Null(_) => {}
                Value::Map(_, entries) => {
                    attrs.extend(entries.keys().map(|k| (k.clone(), (**e).clone())))
                }
                _ => attrs_known = false,
            },
            t => bail!(
                "arguments must be maps or objects, got {:?}",
                t.friendly_name()
            ),
        }
        match &first {
            None => first = Some(ty),
            Some(f) => matching &= *f == ty,
        }
    }
    Ok(match (first, matching, attrs_known) {
        (None, ..) => Type::object(BTreeMap::new()),
        (Some(f), true, _) => f,
        (_, false, false) => Type::Dynamic,
        (_, false, true) => Type::object(attrs),
    })
}

/// go-cty's `merge`: later arguments win; each argument's own marks on the result.
fn merge(a: &[Value], ret: &Type) -> Result<Value> {
    let mut out = BTreeMap::new();
    let mut marks = Marks::NONE;
    for v in a.iter().filter(|v| !v.is_null()) {
        let (v, m) = v.clone().unmark();
        marks = marks.union(m);
        if let Value::Map(_, entries) | Value::Object(entries) = &v {
            out.extend(entries.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
    }
    Ok(match ret {
        Type::Map(e) => Value::map((**e).clone(), out)?,
        _ => Value::object(out),
    }
    .mark(marks))
}

/// Whether `v` is a list, set or tuple (of any known-ness).
fn is_sequence(v: &Value) -> bool {
    match v.unmarked() {
        Value::List(..) | Value::Set(..) | Value::Tuple(_) => true,
        Value::Null(t) | Value::Unknown(t, _) => {
            matches!(t, Type::List(_) | Type::Set(_) | Type::Tuple(_))
        }
        _ => false,
    }
}

/// go-cty's `flattener`: the elements, nested sequences flattened; the marks of every sequence
/// flattened; `false` when a sequence's length is not known.
fn flattener(v: &Value) -> Result<(Vec<Value>, Marks, bool)> {
    let (list, mut marks) = v.clone().unmark();
    if !list.is_known() || (matches!(list, Value::Set(..)) && !list.length()?.is_known()) {
        return Ok((Vec::new(), marks, false));
    }
    let mut out = Vec::new();
    let mut known = true;
    for item in &members(&list) {
        if matches!(item, Value::Unknown(Type::Dynamic, _)) {
            known = false;
        }
        if !item.is_null() && is_sequence(item) {
            if !item.is_known() {
                known = false;
                marks = marks.union(item.marks());
                continue;
            }
            let (inner, m, k) = flattener(item)?;
            marks = marks.union(m);
            match k {
                true => out.extend(inner),
                false => known = false,
            }
        } else {
            out.push(item.clone());
        }
    }
    Ok((out, marks, known))
}

fn flatten_type(v: &Value) -> Result<Type> {
    if !v.is_wholly_known() {
        return Ok(Type::Dynamic);
    }
    if !is_sequence(v) {
        bail!("can only flatten lists, sets and tuples");
    }
    Ok(match flattener(v)? {
        (items, _, true) => Type::tuple(types(&items)),
        _ => Type::Dynamic,
    })
}

/// go-cty's `flatten`: a tuple of the elements of nested lists, sets and tuples.
fn flatten(v: &Value, ret: &Type) -> Result<Value> {
    if members(v).is_empty() {
        return Ok(Value::tuple(Vec::new()).mark(v.marks()));
    }
    let (items, marks, known) = flattener(v)?;
    Ok(match known {
        true => Value::tuple(items),
        false => Value::unknown(ret.clone()),
    }
    .mark(marks))
}

/// go-cty's `distinct`: the first of each set of equal elements.
fn distinct(v: &Value, ret: &Type) -> Result<Value> {
    if !v.is_wholly_known() {
        return Ok(Value::unknown(ret.clone()));
    }
    let mut out: Vec<Value> = Vec::new();
    for item in elements(v) {
        if !out.iter().any(|o| equal(o, item) == Some(true)) {
            out.push(item.clone());
        }
    }
    Value::list(element_of(ret), out)
}

/// go-cty's `contains`: true when an element is known to equal the value, unknown when one may.
fn contains(a: &[Value]) -> Result<Value> {
    if !matches!(a[0].ty(), Type::List(_) | Type::Set(_) | Type::Tuple(_)) {
        bail!("argument must be list, tuple, or set");
    }
    if a[0].is_null() {
        bail!("cannot search a nil list or set");
    }
    if a[0].is_known() && elements(&a[0]).is_empty() {
        return Ok(Value::Bool(false));
    }
    if !a[0].is_known() || !a[1].is_known() {
        return Ok(Value::unknown(Type::Bool));
    }
    let mut unknown = false;
    for v in elements(&a[0]) {
        match equal(&a[1], v) {
            Some(true) => return Ok(Value::Bool(true)),
            Some(false) => {}
            None => unknown = true,
        }
    }
    Ok(match unknown {
        true => Value::unknown(Type::Bool),
        false => Value::Bool(false),
    })
}

/// OpenTofu's `coalesce`: the first argument, converted to the unified type, that is not null
/// (nor `""` for a string); unknown when an argument before it is.
fn coalesce(a: &[Value], ret: &Type) -> Result<Value> {
    for v in a {
        let v = convert(v, ret).unwrap_or_else(|_| v.clone());
        if !v.is_known() {
            return Ok(Value::unknown(ret.clone()));
        }
        if v.is_null() || (*ret == Type::String && matches!(&v, Value::String(s) if s.is_empty())) {
            continue;
        }
        return Ok(v);
    }
    bail!("no non-null, non-empty-string arguments")
}

fn coalescelist_type(a: &[Value]) -> Result<Type> {
    if a.is_empty() {
        bail!("at least one argument is required");
    }
    let mut tys = Vec::new();
    for v in a {
        if !v.is_known() {
            return Ok(Type::Dynamic);
        }
        let t = v.ty();
        if !matches!(t, Type::List(_) | Type::Tuple(_)) {
            bail!("coalescelist arguments must be lists or tuples");
        }
        tys.push(t);
    }
    Ok(match tys.iter().all(|t| *t == tys[0]) {
        true => tys.swap_remove(0),
        false => Type::Dynamic,
    })
}

/// go-cty's `coalescelist`: the first list or tuple that is not empty.
fn coalescelist(a: &[Value], ret: &Type) -> Result<Value> {
    for v in a {
        if !v.is_known() {
            return Ok(Value::unknown(ret.clone()));
        }
        if !v.is_null() && !elements(v).is_empty() {
            return Ok(v.clone());
        }
    }
    bail!("no non-null arguments")
}

/// go-cty's `compact`: the strings that are neither null nor empty.
fn compact(v: &Value) -> Result<Value> {
    if !v.is_wholly_known() {
        return Ok(Value::unknown(Type::list(Type::String)));
    }
    let out = elements(v)
        .iter()
        .filter(|s| matches!(s, Value::String(s) if !s.is_empty()))
        .cloned()
        .collect();
    Value::list(Type::String, out)
}

fn one_type(v: &Value) -> Result<Type> {
    match v.ty() {
        Type::List(e) | Type::Set(e) => Ok((*e).clone()),
        Type::Tuple(ts) if ts.is_empty() => Ok(Type::Dynamic),
        Type::Tuple(ts) if ts.len() == 1 => Ok(ts[0].clone()),
        _ => bail!(
            "Invalid value for \"list\" parameter: must be a list, set, or tuple value with \
             either zero or one elements."
        ),
    }
}

/// OpenTofu's `one`: null for no element, the element for one.
fn one(v: &Value, ret: &Type) -> Result<Value> {
    if !v.length()?.is_known() {
        return Ok(Value::unknown(ret.clone()));
    }
    match elements(v) {
        [] => Ok(Value::null(ret.clone())),
        [x] => Ok(x.clone()),
        _ => bail!(
            "Invalid value for \"list\" parameter: must be a list, set, or tuple value with \
             either zero or one elements."
        ),
    }
}

fn reverse_type(v: &Value) -> Result<Type> {
    match v.ty() {
        Type::Tuple(ts) => Ok(Type::tuple(ts.iter().rev().cloned().collect())),
        Type::List(e) | Type::Set(e) => Ok(Type::list((*e).clone())),
        t => bail!(
            "Invalid value for \"list\" parameter: can only reverse list or tuple values, not {}.",
            t.friendly_name()
        ),
    }
}

/// go-cty's `reverse`: a set reversed in its order, as a list; the list's own marks on the
/// result.
fn reverse(v: &Value, ret: &Type) -> Result<Value> {
    let (v, marks) = v.clone().unmark();
    let out: Vec<Value> = elements(&v).iter().rev().cloned().collect();
    Ok(match ret {
        Type::Tuple(_) => Value::tuple(out),
        t => Value::list(element_of(t), out)?,
    }
    .mark(marks))
}

/// go-cty's `sort`, by bytes. A list with unknown elements has a known length, so the result
/// is that many unknown strings (go-cty refines its length, which makes it known).
fn sort(v: &Value) -> Result<Value> {
    let ty = Type::list(Type::String);
    if !v.is_known() {
        return Ok(Value::unknown(ty));
    }
    let items = elements(v);
    if !v.is_wholly_known() {
        return Value::list(
            Type::String,
            vec![Value::unknown(Type::String); items.len()],
        );
    }
    let mut out = Vec::with_capacity(items.len());
    for (i, s) in items.iter().enumerate() {
        match s {
            Value::String(s) => out.push(s.clone()),
            _ => bail!("given list element {i} is null; a null string cannot be sorted"),
        }
    }
    out.sort();
    Value::list(Type::String, out.into_iter().map(Value::String).collect())
}

/// OpenTofu's `transpose`.
fn transpose(v: &Value) -> Result<Value> {
    let ty = Type::list(Type::String);
    if !v.is_wholly_known() {
        return Ok(Value::unknown(Type::map(ty)));
    }
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if let Value::Map(_, m) = v {
        for (k, list) in m.iter() {
            if list.is_null() {
                bail!(
                    "Invalid value for \"values\" parameter: cannot use null list for [{}].",
                    go_quote(k)
                );
            }
            for (i, item) in elements(list).iter().enumerate() {
                let Value::String(x) = item else {
                    bail!(
                        "Invalid value for \"values\" parameter: cannot use null string for \
                         [{}][{i}].",
                        go_quote(k)
                    );
                };
                let e = out.entry(x.to_string()).or_default();
                e.push(k.clone());
                e.sort();
            }
        }
    }
    let out = out
        .into_iter()
        .map(|(k, v)| Ok((k, Value::list(Type::String, v.iter().map(vstr).collect())?)))
        .collect::<Result<_>>()?;
    Value::map(ty, out)
}

/// go-cty's `chunklist`: the list's and the size's own marks on the result.
fn chunklist(a: &[Value]) -> Result<Value> {
    let (list, list_marks) = a[0].clone().unmark();
    let marks = list_marks.union(a[1].marks());
    let size = whole(&a[1]).map_err(|e| anyhow!("invalid size: {e}"))?;
    if size < 0 {
        bail!("the size argument must be positive");
    }
    let list_ty = list.ty();
    let items = elements(&list);
    let out = if items.is_empty() {
        Vec::new()
    } else if size == 0 {
        vec![list.clone()]
    } else {
        items
            .chunks(size as usize)
            .map(|c| Value::list(element_of(&list_ty), c.to_vec()))
            .collect::<Result<_>>()?
    };
    Ok(Value::list(list_ty, out)?.mark(marks))
}

/// OpenTofu's `matchkeys`: an unknown comparison gives an empty list, as OpenTofu does.
fn matchkeys(a: &[Value], ret: &Type) -> Result<Value> {
    let ety = element_of(ret);
    if !a[0].is_known() {
        return Ok(Value::unknown(ret.clone()));
    }
    if elements(&a[0]).len() != elements(&a[1]).len() {
        bail!("length of keys and values should be equal");
    }
    let ty = unify(&[a[1].ty(), a[2].ty()]).unwrap_or(Type::Dynamic);
    let keys = convert(&a[1], &ty)?;
    let search = convert(&a[2], &ty)?;
    if elements(&search).is_empty() {
        return Value::list(ety, Vec::new());
    }
    if !a[0].is_wholly_known() || !keys.is_wholly_known() {
        return Ok(Value::unknown(ret.clone()));
    }
    let mut out = Vec::new();
    for (key, v) in elements(&keys).iter().zip(elements(&a[0])) {
        for s in elements(&search) {
            match equal(key, s) {
                None => return Value::list(ety, Vec::new()),
                Some(true) => {
                    out.push(v.clone());
                    break;
                }
                Some(false) => {}
            }
        }
    }
    Value::list(ety, out)
}

/// go-cty's `range`, with go-cty's number arithmetic.
fn range(a: &[Value]) -> Result<Value> {
    let nums = a.iter().map(num).collect::<Result<Vec<_>>>()?;
    let zero = Number::int(0);
    let (one, minus_one) = (Number::int(1), Number::int(-1));
    let less = |x: &Number, y: &Number| x.cmp_value(y) == Ordering::Less;
    let (start, end, step) = match nums.as_slice() {
        [e] if less(e, &zero) => (zero.clone(), (*e).clone(), minus_one),
        [e] => (zero.clone(), (*e).clone(), one),
        [s, e] if less(e, s) => ((*s).clone(), (*e).clone(), minus_one),
        [s, e] => ((*s).clone(), (*e).clone(), one),
        [s, e, st] => ((*s).clone(), (*e).clone(), (*st).clone()),
        _ => bail!("must have one, two, or three arguments"),
    };
    let down = less(&step, &zero);
    if down && less(&start, &end) {
        bail!("end must be less than start when step is negative");
    }
    if !down && less(&end, &start) {
        bail!("end must be greater than start when step is positive");
    }
    let mut out = Vec::new();
    let mut n = start;
    loop {
        let stop = match down {
            true => !less(&end, &n),
            false => !less(&n, &end),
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
        let next = n.add(&step)?;
        out.push(Value::Number(n));
        n = next;
    }
    Value::list(Type::Number, out)
}

fn zipmap_type(a: &[Value]) -> Result<Type> {
    match a[1].ty() {
        Type::List(e) => Ok(Type::map((*e).clone())),
        Type::Tuple(ts) => {
            if !a[0].is_wholly_known() {
                return Ok(Type::Dynamic);
            }
            let keys = elements(&a[0]);
            if keys.len() != ts.len() {
                bail!(
                    "number of keys ({}) does not match number of values ({})",
                    keys.len(),
                    ts.len()
                );
            }
            let mut attrs = BTreeMap::new();
            for (i, (k, t)) in keys.iter().zip(ts.iter()).enumerate() {
                let Value::String(k) = k.unmarked() else {
                    bail!("keys list has null value at index {i}");
                };
                attrs.insert(k.to_string(), t.clone());
            }
            Ok(Type::object(attrs))
        }
        _ => bail!("values argument must be a list or tuple value"),
    }
}

/// go-cty's `zipmap`: a repeated key takes its last value; the lists' and the keys' marks on
/// the result.
fn zipmap(a: &[Value], ret: &Type) -> Result<Value> {
    let (keys, km) = a[0].clone().unmark();
    let (vals, vm) = a[1].clone().unmark();
    let mut marks = km.union(vm);
    if !keys.is_wholly_known() {
        return Ok(Value::unknown(ret.clone()).mark(marks));
    }
    let (keys, vals) = (elements(&keys), elements(&vals));
    if keys.len() != vals.len() {
        bail!(
            "number of keys ({}) does not match number of values ({})",
            keys.len(),
            vals.len()
        );
    }
    let mut out = BTreeMap::new();
    for (k, v) in keys.iter().zip(vals) {
        marks = marks.union(k.marks());
        out.insert(text(k)?.to_string(), v.clone());
    }
    Ok(match ret {
        Type::Map(e) => Value::map((**e).clone(), out)?,
        _ => Value::object(out),
    }
    .mark(marks))
}

/// go-cty's `sliceIndexes`: the indexes when both are known, checked against the length when
/// that is.
fn slice_indexes(a: &[Value]) -> Result<Option<(usize, usize)>> {
    let list = a[0].unmarked();
    let len = match list.ty() {
        Type::Tuple(ts) => Some(ts.len()),
        _ if list.is_known() => Some(elements(list).len()),
        _ => None,
    };
    let index = |v: &Value, what: &str| -> Result<Option<usize>> {
        if !v.is_known() {
            return Ok(None);
        }
        let param = format!("{what}_index");
        let i = whole(v).map_err(|e| arg_error(&param, anyhow!("invalid {what} index: {e}")))?;
        if i < 0 {
            return Err(arg_error(
                &param,
                anyhow!("{what} index must not be less than zero"),
            ));
        }
        if len.is_some_and(|l| i as u64 > l as u64) {
            return Err(arg_error(
                &param,
                anyhow!("{what} index must not be greater than the length of the list"),
            ));
        }
        Ok(Some(i as usize))
    };
    let (start, end) = (index(&a[1], "start")?, index(&a[2], "end")?);
    Ok(match (start, end) {
        (Some(s), Some(e)) if s > e => {
            return Err(arg_error(
                "start_index",
                anyhow!("start index must not be greater than end index"),
            ))
        }
        (Some(s), Some(e)) => Some((s, e)),
        _ => None,
    })
}

fn slice_type(a: &[Value]) -> Result<Type> {
    let ty = a[0].ty();
    match &ty {
        Type::Set(_) => bail!(
            "Invalid value for \"list\" parameter: cannot slice a set, because its elements do \
             not have indices; explicitly convert to a list if the ordering of the result is not \
             important."
        ),
        Type::List(_) | Type::Tuple(_) => {}
        _ => bail!("Invalid value for \"list\" parameter: must be a list or tuple value."),
    }
    let idx = slice_indexes(a)?;
    Ok(match (&ty, idx) {
        (Type::Tuple(ts), Some((s, e))) => Type::tuple(ts[s..e].to_vec()),
        (Type::Tuple(_), None) => Type::Dynamic,
        _ => ty,
    })
}

/// go-cty's `slice`: the list's own marks on the result.
fn slice(a: &[Value], ret: &Type) -> Result<Value> {
    let (list, marks) = a[0].clone().unmark();
    if *ret == Type::Dynamic {
        return Ok(Value::unknown(Type::Dynamic).mark(marks));
    }
    let (s, e) = slice_indexes(a)?.unwrap_or_default();
    let out = elements(&list)[s..e].to_vec();
    Ok(match ret {
        Type::Tuple(_) => Value::tuple(out),
        t => Value::list(element_of(t), out)?,
    }
    .mark(marks))
}

/// OpenTofu's `alltrue` and `anytrue`: a null element counts as false.
fn all_any(all: bool, v: &Value) -> Result<Value> {
    let mut unknown = false;
    for b in elements(v) {
        match b {
            Value::Bool(b) if *b != all => return Ok(Value::Bool(!all)),
            Value::Null(_) if all => return Ok(Value::Bool(false)),
            Value::Unknown(..) if all => return Ok(Value::unknown(Type::Bool)),
            Value::Unknown(..) => unknown = true,
            _ => {}
        }
    }
    Ok(match unknown {
        true => Value::unknown(Type::Bool),
        false => Value::Bool(all),
    })
}

/// OpenTofu's `sum`: go-cty's addition, so the precision of the operands.
fn sum(v: &Value) -> Result<Value> {
    let ty = v.ty();
    let bad = || {
        anyhow!(
            "Invalid value for \"list\" parameter: argument must be list, set, or tuple of number \
             values."
        )
    };
    let items: &[Value] = match v {
        Value::List(..) | Value::Set(..) | Value::Tuple(_) => elements(v),
        Value::Map(_, m) | Value::Object(m) if m.is_empty() => &[],
        Value::Map(..) | Value::Object(_) => bail!(
            "Invalid value for \"list\" parameter: argument must be list, set, or tuple. \
             Received {}.",
            ty.friendly_name()
        ),
        _ => bail!("Invalid value for \"list\" parameter: cannot sum noniterable."),
    };
    if items.is_empty() {
        bail!("Invalid value for \"list\" parameter: cannot sum an empty list.");
    }
    if !v.is_wholly_known() {
        return Ok(Value::unknown(Type::Number));
    }
    let mut total: Option<Number> = None;
    for item in items {
        if item.is_null() {
            return Err(bad());
        }
        let n = match convert(item, &Type::Number).map_err(|_| bad())? {
            Value::Number(n) => n,
            _ => return Err(bad()),
        };
        total = Some(match total {
            None => n,
            Some(t) => t.add(&n)?,
        });
    }
    Ok(Value::Number(total.ok_or_else(bad)?))
}

/// go-cty's `min` and `max`: the first of the least (greatest) numbers, at its own precision.
fn min_max(min: bool, a: &[Value]) -> Result<Value> {
    if a.is_empty() {
        bail!("must pass at least one number");
    }
    let want = if min {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let mut best: Option<&Number> = None;
    for v in a {
        let n = num(v)?;
        if best.is_none_or(|b| n.cmp_value(b) == want) {
            best = Some(n);
        }
    }
    Ok(Value::Number(best.expect("one number").clone()))
}

// ─── Sets ───────────────────────────────────────────────────────────────────

/// Whether the set elements `items` have one known to equal `v` (go-cty's `ValueSet.Has`).
fn has(items: &[Value], v: &Value) -> bool {
    let key = crate::cty::set::bucket_key(v).ok();
    items
        .iter()
        .any(|w| crate::cty::set::bucket_key(w).ok() == key && equal(v, w) == Some(true))
}

/// go-cty's `setOperationReturnType`: the sets' element types unified, empty sets of dynamic
/// element type left out.
fn set_op_type(a: &[Value]) -> Result<Type> {
    let mut etys = Vec::new();
    for v in a {
        let e = element_of(&v.ty());
        if v.is_known() && elements(v).is_empty() && e == Type::Dynamic {
            continue;
        }
        etys.push(e);
    }
    if etys.is_empty() {
        return Ok(Type::set(Type::Dynamic));
    }
    let e =
        unify(&etys).ok_or_else(|| anyhow!("given sets must all have compatible element types"))?;
    Ok(Type::set(e))
}

/// go-cty's `setunion`, `setintersection` and `setsubtract`: only a union keeps unknown
/// elements.
fn set_op(name: &str, a: &[Value], ret: &Type) -> Result<Value> {
    let mut acc: Option<Vec<Value>> = None;
    for (i, v) in a.iter().enumerate() {
        let param = if i == 0 { "first_set" } else { "other_sets" };
        let param = if name == "setsubtract" {
            ["a", "b"][i.min(1)]
        } else {
            param
        };
        let v = convert(v, ret).map_err(|e| arg_error(param, e.into()))?;
        if name != "setunion" && !v.is_wholly_known() {
            return Ok(Value::unknown(ret.clone()));
        }
        let items = elements(&v);
        acc = Some(match acc {
            None => items.to_vec(),
            Some(mut acc) => match name {
                "setunion" => {
                    acc.extend(items.iter().cloned());
                    acc
                }
                "setintersection" => acc.into_iter().filter(|x| has(items, x)).collect(),
                _ => acc.into_iter().filter(|x| !has(items, x)).collect(),
            },
        });
    }
    Value::set(element_of(ret), acc.unwrap_or_default())
}

fn setproduct_type(a: &[Value]) -> Result<Type> {
    if a.len() < 2 {
        bail!("at least two arguments are required");
    }
    let mut lists = 0;
    let mut etys = Vec::with_capacity(a.len());
    for v in a {
        etys.push(match v.ty() {
            Type::Set(e) => (*e).clone(),
            Type::List(e) => {
                lists += 1;
                (*e).clone()
            }
            Type::Tuple(ts) => {
                lists += 1;
                match ts.is_empty() {
                    true => Type::Dynamic,
                    false => unify(&ts).ok_or_else(|| {
                        anyhow!(
                            "Invalid value for \"sets\" parameter: all elements must be of the \
                             same type."
                        )
                    })?,
                }
            }
            _ => bail!("Invalid value for \"sets\" parameter: a set or a list is required."),
        });
    }
    let tuple = Type::tuple(etys);
    Ok(match lists == a.len() {
        true => Type::list(tuple),
        false => Type::set(tuple),
    })
}

/// go-cty's `setproduct`: every combination, in the order of the arguments' elements (a set's
/// in set order); each argument's own marks on the result.
fn setproduct(a: &[Value], ret: &Type) -> Result<Value> {
    let ety = element_of(ret);
    let Type::Tuple(sub) = &ety else {
        bail!("setproduct: unexpected return type {}", ret.friendly_name());
    };
    let mut marks = Marks::NONE;
    let mut args = Vec::with_capacity(a.len());
    let mut unknown_length = false;
    for v in a {
        let (v, m) = v.clone().unmark();
        marks = marks.union(m);
        unknown_length |= !(v.is_known() && v.length()?.is_known());
        args.push(v);
    }
    let empty = |marks| -> Result<Value> {
        Ok(match ret {
            Type::List(_) => Value::list(ety.clone(), Vec::new())?,
            _ => Value::set(ety.clone(), Vec::new())?,
        }
        .mark(marks))
    };
    if unknown_length {
        // go-cty refines the result's length from the arguments' upper bounds (an unknown
        // collection, or a set whose length is not known, has none); a product of 0 makes it a
        // known empty collection.
        let mut max = 1usize;
        for v in &args {
            let bound = match (v.ty(), v.length()) {
                (Type::Tuple(ts), _) => ts.len(),
                (_, Ok(Value::Number(n))) => n.as_i64().unwrap_or(i64::MAX) as usize,
                _ => return Ok(Value::unknown(ret.clone()).mark(marks)),
            };
            max *= bound;
            if bound > 1024 || max > 2048 {
                return Ok(Value::unknown(ret.clone()).mark(marks));
            }
        }
        // Bounds of exactly 1 make it one unknown element (go-cty's `NewValue`).
        let one = vec![Value::unknown(ety.clone())];
        return match (max, ret) {
            (0, _) => empty(marks),
            (1, Type::List(_)) => Ok(Value::list(ety, one)?.mark(marks)),
            (1, _) => Ok(Value::set(ety, one)?.mark(marks)),
            _ => Ok(Value::unknown(ret.clone()).mark(marks)),
        };
    }
    if args.iter().any(|v| elements(v).is_empty()) {
        return empty(marks);
    }
    let mut product: Vec<Vec<Value>> = vec![Vec::new()];
    for (v, t) in args.iter().zip(sub.iter()) {
        let items = elements(v)
            .iter()
            .map(|x| Ok(convert(x, t)?))
            .collect::<Result<Vec<_>>>()?;
        product = product
            .into_iter()
            .flat_map(|p| {
                items.iter().map(move |x| {
                    let mut p = p.clone();
                    p.push(x.clone());
                    p
                })
            })
            .collect();
    }
    let tuples = product.into_iter().map(Value::tuple).collect();
    Ok(match ret {
        Type::List(_) => Value::list(ety, tuples)?,
        _ => Value::set(ety, tuples)?,
    }
    .mark(marks))
}

// ─── Typed encoders, decoders and text ──────────────────────────────────────

/// The `{name}`'s argument `v` (known) as today's JSON, for the implementations that still read
/// JSON (`format`, `formatlist`, `yamlencode`): sets as arrays in set order. A number a JSON
/// number does not hold is refused, as those implementations would round it.
fn arg_json(name: &str, v: &Value) -> Result<Json> {
    if let Some(n) = inexact_number(v) {
        return Err(unsupported(format!(
            "{name}() of the number {} is not supported yet (it has more digits than oxid's \
             implementation of {name}() holds)",
            n.text()
        )));
    }
    Ok(crate::cty::json::to_oxid_json(v, &v.ty())?.0)
}

fn args_json(name: &str, a: &[Value]) -> Result<Vec<Json>> {
    a.iter().map(|v| arg_json(name, v)).collect()
}

/// A number in `v` that a JSON number does not hold exactly.
fn inexact_number(v: &Value) -> Option<&Number> {
    match v.unmarked() {
        // `-0` is a JSON number, but those implementations would print it as `0`.
        Value::Number(n) => {
            let neg_zero = n.is_negative() && n.as_i64() == Some(0);
            (neg_zero || crate::cty::json::json_number(n).is_none()).then_some(n)
        }
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
            items.iter().find_map(inexact_number)
        }
        Value::Map(_, m) | Value::Object(m) => m.values().find_map(inexact_number),
        _ => None,
    }
}

/// The JSON an implementation built, read as cty reads JSON text (with `ty`, or its implied
/// type for `Dynamic`): text that equals oxid's unknown marker or a typed wrapper is just text.
fn json_value(j: &Json, ty: &Type) -> Result<Value> {
    let text = serde_json::to_string(j)?;
    let ty = match ty {
        Type::Dynamic => crate::cty::json::implied_type(&text)?,
        t => t.clone(),
    };
    crate::cty::json::decode(&text, &ty)
}

/// cty's `formatlist`: lists, sets and tuples are iterated together and other arguments
/// repeated; a row holding an unknown gives an unknown string.
fn formatlist(fmt: &str, args: &[Value]) -> Result<Value> {
    if args.is_empty() {
        return Value::list(Type::String, vec![vstr(format(fmt, &[])?)]);
    }
    let mut len: Option<(usize, usize)> = None;
    let mut unknown = false;
    let mut seqs = vec![false; args.len()];
    for (i, a) in args.iter().enumerate() {
        let ty = a.ty();
        if !matches!(ty, Type::List(_) | Type::Set(_) | Type::Tuple(_)) || a.is_null() {
            unknown |= matches!(a, Value::Unknown(Type::Dynamic, _));
            continue;
        }
        let n = match &ty {
            Type::Tuple(ts) => ts.len(),
            _ if a.is_known() && a.length()?.is_known() => elements(a).len(),
            _ => {
                unknown = true;
                continue;
            }
        };
        match len {
            None => len = Some((n, i)),
            Some((l, j)) if l != n => bail!(
                "Invalid value for \"args\" parameter: argument {} has length {n}, which is \
                 inconsistent with argument {} of length {l}.",
                i + 1,
                j + 1
            ),
            _ => {}
        }
        unknown |= !a.is_known();
        seqs[i] = true;
    }
    if unknown {
        return Ok(Value::unknown(Type::list(Type::String)));
    }
    let n = len.map_or(1, |(l, _)| l);
    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        let row: Vec<Value> = args
            .iter()
            .zip(&seqs)
            .map(|(a, seq)| match seq {
                true => elements(a)[k].clone(),
                false => a.clone(),
            })
            .collect();
        if !row.iter().all(Value::is_wholly_known) {
            out.push(Value::unknown(Type::String));
            continue;
        }
        let s = format(fmt, &args_json("formatlist", &row)?)
            .with_context(|| format!("error on format iteration {k}"))?;
        out.push(vstr(s));
    }
    Value::list(Type::String, out)
}

/// go-cty's `join`.
fn join(a: &[Value]) -> Result<Value> {
    let sep = text(&a[0])?;
    let lists = &a[1..];
    if lists.is_empty() {
        bail!("at least one list is required");
    }
    if !lists.iter().all(Value::is_wholly_known) {
        return Ok(Value::unknown(Type::String));
    }
    let mut parts = Vec::new();
    for (li, list) in lists.iter().enumerate() {
        for (i, v) in elements(list).iter().enumerate() {
            match v {
                Value::String(s) => parts.push(&**s),
                _ if lists.len() > 1 => bail!(
                    "Invalid value for \"lists\" parameter: element {i} of list {} is null; \
                     cannot concatenate null values.",
                    li + 1
                ),
                _ => bail!(
                    "Invalid value for \"lists\" parameter: element {i} is null; cannot \
                     concatenate null values."
                ),
            }
        }
    }
    Ok(vstr(parts.join(sep)))
}

/// The type of what `regex` gives for a pattern (go-cty's `regexPatternResultType`).
fn regex_type(re: &regex::Regex) -> Result<Type> {
    let names: Vec<Option<&str>> = re.capture_names().skip(1).collect();
    let named = names.iter().filter(|n| n.is_some()).count();
    Ok(match (names.len() - named, named) {
        (0, 0) => Type::String,
        (_, 0) => Type::tuple(vec![Type::String; names.len()]),
        (0, _) => Type::object(
            names
                .iter()
                .flatten()
                .map(|n| (n.to_string(), Type::String))
                .collect(),
        ),
        _ => bail!("invalid regexp pattern: cannot mix both named and unnamed capture groups"),
    })
}

/// go-cty's `regex` and `regexall`: a group that did not take part in a match is a null
/// string.
fn regex(all: bool, a: &[Value], ret: &Type) -> Result<Value> {
    let ety = match all {
        true => element_of(ret),
        false => ret.clone(),
    };
    if ety == Type::Dynamic {
        return Ok(Value::unknown(ret.clone()));
    }
    let re = go_regex(text(&a[0])?)?;
    let s = text(&a[1])?;
    check_unicode15(s)?;
    let result = |caps: regex::Captures| -> Value {
        let group = |i: usize| match caps.get(i) {
            Some(m) => vstr(m.as_str()),
            None => Value::null(Type::String),
        };
        match &ety {
            Type::Tuple(ts) => Value::tuple((1..=ts.len()).map(group).collect()),
            Type::Object(_) => Value::object(
                re.capture_names()
                    .enumerate()
                    .filter_map(|(i, n)| Some((n?.to_string(), group(i))))
                    .collect(),
            ),
            _ => group(0),
        }
    };
    match all {
        true => Value::list(ety.clone(), re.captures_iter(s).map(result).collect()),
        false => Ok(result(re.captures(s).ok_or_else(|| {
            anyhow!("pattern did not match any part of the given string")
        })?)),
    }
}

/// go-cty's `csvdecode`: a list of objects whose attributes are the header's names.
fn csvdecode(s: &str) -> Result<Value> {
    let records = csv_records(s)?;
    let Some((header, rows)) = records.split_first() else {
        bail!("missing header line");
    };
    let mut attrs = BTreeMap::new();
    for h in header {
        if attrs.insert(h.clone(), Type::String).is_some() {
            bail!("duplicate column name {}", go_quote(h));
        }
    }
    let mut out = Vec::with_capacity(rows.len());
    for (n, row) in rows.iter().enumerate() {
        if row.len() != header.len() {
            bail!(
                "CSV parse error on record {}: wrong number of fields",
                n + 2
            );
        }
        out.push(Value::object(
            header.iter().cloned().zip(row.iter().map(vstr)).collect(),
        ));
    }
    Value::list(Type::object(attrs), out)
}

/// Refuses object keys not in Unicode NFC, as go-cty's JSON decoder does: cty holds attribute
/// names in NFC, so such a key names no attribute of the type the text implies.
fn nfc_attributes(t: &Type) -> Result<()> {
    match t {
        Type::Object(o) => o.attrs.iter().try_for_each(|(k, t)| {
            if !unicode_normalization::is_nfc(k) {
                bail!(
                    "jsondecode: unsupported attribute {} (keys must be in Unicode NFC)",
                    go_quote(k)
                );
            }
            nfc_attributes(t)
        }),
        Type::Tuple(ts) => ts.iter().try_for_each(nfc_attributes),
        Type::List(e) | Type::Set(e) | Type::Map(e) => nfc_attributes(e),
        _ => Ok(()),
    }
}

// ─── Numbers ────────────────────────────────────────────────────────────────

/// A float64 result, which cty holds with 53 bits (`NumberFloatVal`); NaN is an error.
fn float_value(f: f64) -> Result<Value> {
    Number::float(f)
        .map(Value::Number)
        .ok_or_else(|| anyhow!("panic in function implementation: Float.SetFloat64(NaN)"))
}

/// Go's `math.Log`, bit for bit with the OpenTofu built for the same CPU. On arm64 Go runs
/// the FreeBSD algorithm in `log.go` with the multiply-adds its compiler fuses (read from the
/// compiled code); on amd64 it runs `log_amd64.s`, unfused and without normalizing a
/// subnormal. The two differ in the last bit for about 1 input in 1000 (`log(176, 2)`).
/// shortcut: other CPUs take the amd64 path, though Go fuses on ppc64le, riscv64 and loong64
/// and has its own assembly on s390x; follow them if oxid ships for those CPUs.
fn go_log(x: f64) -> f64 {
    // Go's constants, by the bits its decimals round to (given in its comments).
    const LN2_HI: f64 = f64::from_bits(0x3fe6_2e42_fee0_0000);
    const LN2_LO: f64 = f64::from_bits(0x3dea_39ef_3579_3c76);
    const L1: f64 = f64::from_bits(0x3fe5_5555_5555_5593);
    const L2: f64 = f64::from_bits(0x3fd9_9999_9997_fa04);
    const L3: f64 = f64::from_bits(0x3fd2_4924_9422_9359);
    const L4: f64 = f64::from_bits(0x3fcc_71c5_1d8e_78af);
    const L5: f64 = f64::from_bits(0x3fc7_4664_96cb_03de);
    const L6: f64 = f64::from_bits(0x3fc3_9a09_d078_c69f);
    const L7: f64 = f64::from_bits(0x3fc2_f112_df3e_5244);
    const FUSED: bool = cfg!(target_arch = "aarch64");
    if x.is_nan() || x == f64::INFINITY {
        return x;
    }
    if x < 0.0 {
        return f64::NAN;
    }
    if x == 0.0 {
        return f64::NEG_INFINITY;
    }
    // Frexp: x = f1 * 2^ki, f1 in [1/2, 1); arm64's normalizes a subnormal first.
    let (x, e) = match FUSED && !x.is_normal() {
        true => (x * (1u64 << 52) as f64, -52),
        false => (x, 0),
    };
    let bits = x.to_bits();
    let mut f1 = f64::from_bits((bits & ((1 << 52) - 1)) | (0x3fe << 52));
    let mut ki = ((bits >> 52) & 0x7ff) as i32 - 0x3fe + e;
    if f1 < std::f64::consts::SQRT_2 / 2.0 {
        f1 *= 2.0;
        ki -= 1;
    }
    let f = f1 - 1.0;
    let k = f64::from(ki);
    // a + x*y, fused where Go's arm64 build fuses it.
    let ma = |x: f64, y: f64, a: f64| if FUSED { x.mul_add(y, a) } else { x * y + a };
    let s = f / (2.0 + f);
    let s2 = s * s;
    let s4 = s2 * s2;
    let p1 = ma(s4, ma(s4, ma(s4, L7, L5), L3), L1);
    let p2 = ma(s4, ma(s4, L6, L4), L2);
    let r = ma(s2, p1, s4 * p2);
    let hf = 0.5 * f;
    let inner = ma(s, ma(hf, f, r), k * LN2_LO);
    let y = ma(hf, f, -inner);
    ma(k, LN2_HI, -(y - f))
}

/// Go's `math.Pow` for whole powers (repeated squaring of the mantissa, as Go does it) and
/// powers of ±1/2 (square roots, correctly rounded in both); other powers go through Go's
/// `Exp(yf * Log(x))`, and oxid does not reproduce Go's `Exp`.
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
    // In two steps: 2^1024 itself is past f64.
    Ok(m * 2.0 * 2f64.powi(e as i32 - 1))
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

// ─── Regular expressions (Go's RE2 syntax on Rust's regex) ──────────────────

/// A Go `Regexp.Expand` template for `re` in Rust's syntax. Go reads `$name` and `${name}`
/// with `name` the longest run of letters (category L), decimal digits (Nd) and `_`; a name of
/// ASCII digits without a leading zero is a group number, any other names a group (or
/// nothing); a `$` that starts no valid name is itself. Each reference becomes `${index}` (or
/// nothing), so Rust's own name rules never apply.
pub(crate) fn go_template(t: &str, re: &regex::Regex) -> String {
    use crate::cty::unicode15::{contains, DIGIT, LETTER};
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
                // A `]` first in the class is a literal; any later `]` closes it.
                class_start = i;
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
