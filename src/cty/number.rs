//! Numbers as OpenTofu computes with them.
//!
//! [`Number`] holds a number as go-cty does: a binary float with its precision. The functions
//! on JSON numbers below serve the evaluator until it computes on typed values:
//!
//! cty parses numbers to 512-bit binary floats and computes with them. Oxid does the same
//! arithmetic (`Bf`) and stores the result in JSON as its shortest decimal: an integer, or an
//! f64 that prints the same digits. A JSON f64 is read back as the decimal it prints as ([`Dec`]).
//! What oxid cannot hold that way is refused rather than approximated: a result whose shortest
//! decimal an f64 would print differently (`0.3 - 0.1` is `0.2000…0002` in cty), and arithmetic
//! on, or text of, an [`ambiguous`] f64 (an inexact quotient such as `1 / 3`, or a float
//! function's result) raise `Unsupported`; such an f64 is still the value a provider receives.

use std::cmp::Ordering;

use anyhow::{bail, Result};
use num_bigint_dig::BigInt;
use num_integer::Integer;
use num_traits::{One, Signed, ToPrimitive, Zero};
use serde_json::Value as Json;

use super::Unsupported;

/// Significant digits up to which every decimal survives a round trip through f64.
const F64_DIGITS: usize = 15;
/// Beyond this many digits a result is not one oxid can carry; cty keeps 512 bits (~154 digits).
const MAX_DIGITS: usize = 150;

fn unsupported(msg: impl Into<String>) -> anyhow::Error {
    Unsupported(msg.into()).into()
}

impl Ord for Dec {
    fn cmp(&self, o: &Dec) -> Ordering {
        let (a, b, _) = self.align(o);
        a.cmp(&b)
    }
}

impl PartialOrd for Dec {
    fn partial_cmp(&self, o: &Dec) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// An exact decimal `m * 10^e`, normalized: `m` has no trailing zero digits (zero is `0e0`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dec {
    m: BigInt,
    e: i64,
}

fn pow10(n: u64) -> BigInt {
    num_traits::pow(BigInt::from(10u8), n as usize)
}

impl Dec {
    fn new(mut m: BigInt, mut e: i64) -> Dec {
        if m.is_zero() {
            return Dec { m, e: 0 };
        }
        let ten = BigInt::from(10u8);
        loop {
            let (q, r) = m.div_rem(&ten);
            if !r.is_zero() {
                break;
            }
            m = q;
            e += 1;
        }
        Dec { m, e }
    }

    pub fn from_i128(i: i128) -> Dec {
        Dec::new(BigInt::from(i), 0)
    }

    pub fn zero() -> Dec {
        Dec::from_i128(0)
    }

    /// A decimal number as cty parses a string (`big.ParseFloat` in base 10): an optional sign,
    /// digits with an optional point, an optional exponent; nothing else, no spaces.
    pub fn parse(s: &str) -> Option<Dec> {
        let b = s.as_bytes();
        let mut i = 0;
        let neg = match b.first() {
            Some(b'-') => {
                i += 1;
                true
            }
            Some(b'+') => {
                i += 1;
                false
            }
            _ => false,
        };
        let mut digits = String::new();
        let mut frac = 0i64;
        let mut seen_point = false;
        let mut any = false;
        while i < b.len() {
            match b[i] {
                c @ b'0'..=b'9' => {
                    digits.push(c as char);
                    any = true;
                    if seen_point {
                        frac += 1;
                    }
                }
                b'.' if !seen_point => seen_point = true,
                _ => break,
            }
            i += 1;
        }
        if !any {
            return None;
        }
        let mut exp = 0i64;
        if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
            let rest = &s[i + 1..];
            let digits_start = rest.trim_start_matches(['+', '-']);
            if rest.len() - digits_start.len() > 1
                || digits_start.is_empty()
                || !digits_start.bytes().all(|c| c.is_ascii_digit())
            {
                return None;
            }
            exp = rest.parse::<i64>().ok().filter(|e| e.abs() < 100_000)?;
            i = b.len();
        }
        if i != b.len() {
            return None;
        }
        let mut m: BigInt = digits.parse().ok()?;
        if neg {
            m = -m;
        }
        Some(Dec::new(m, exp - frac))
    }

    /// The exact value of a JSON number (an f64 as the shortest decimal that prints it).
    pub fn from_json(n: &serde_json::Number) -> Dec {
        if let Some(i) = n.as_i64() {
            return Dec::from_i128(i.into());
        }
        if let Some(u) = n.as_u64() {
            return Dec::from_i128(u.into());
        }
        let f = n.as_f64().unwrap_or_default();
        Dec::parse(&format!("{f}")).unwrap_or_else(Dec::zero)
    }

    pub fn is_zero(&self) -> bool {
        self.m.is_zero()
    }

    pub fn is_negative(&self) -> bool {
        self.m.is_negative()
    }

    pub fn is_int(&self) -> bool {
        self.e >= 0
    }

    pub fn neg(&self) -> Dec {
        Dec {
            m: -self.m.clone(),
            e: self.e,
        }
    }

    pub fn abs(&self) -> Dec {
        Dec {
            m: self.m.abs(),
            e: self.e,
        }
    }

    /// Significant digits.
    pub fn digits(&self) -> usize {
        self.m.abs().to_string().len()
    }

    /// Both mantissas at the smaller exponent.
    fn align(&self, o: &Dec) -> (BigInt, BigInt, i64) {
        let e = self.e.min(o.e);
        (
            &self.m * pow10((self.e - e) as u64),
            &o.m * pow10((o.e - e) as u64),
            e,
        )
    }

    pub fn add(&self, o: &Dec) -> Dec {
        let (a, b, e) = self.align(o);
        Dec::new(a + b, e)
    }

    pub fn sub(&self, o: &Dec) -> Dec {
        self.add(&o.neg())
    }

    pub fn mul(&self, o: &Dec) -> Dec {
        Dec::new(&self.m * &o.m, self.e + o.e)
    }

    /// The integer part, rounded toward zero.
    pub fn trunc(&self) -> BigInt {
        if self.e >= 0 {
            &self.m * pow10(self.e as u64)
        } else {
            // BigInt division truncates toward zero.
            &self.m / pow10((-self.e) as u64)
        }
    }

    pub fn floor(&self) -> BigInt {
        let t = self.trunc();
        if self.is_negative() && !self.is_int() {
            t - BigInt::one()
        } else {
            t
        }
    }

    pub fn ceil(&self) -> BigInt {
        let t = self.trunc();
        if !self.is_negative() && !self.is_int() && !self.is_zero() {
            t + BigInt::one()
        } else {
            t
        }
    }

    /// Plain decimal text, never an exponent (`big.Float.Text('f', -1)` of the same value).
    pub fn text(&self) -> String {
        let neg = self.is_negative();
        let digits = self.m.abs().to_string();
        let body = if self.e >= 0 {
            if self.is_zero() {
                "0".to_string()
            } else {
                format!("{digits}{}", "0".repeat(self.e as usize))
            }
        } else {
            let point = digits.len() as i64 + self.e;
            if point > 0 {
                let (int, frac) = digits.split_at(point as usize);
                format!("{int}.{frac}")
            } else {
                format!("0.{}{digits}", "0".repeat((-point) as usize))
            }
        };
        match neg {
            true => format!("-{body}"),
            false => body,
        }
    }

    /// The JSON number of an exact result: an integer when it fits 64 bits, else the nearest
    /// f64. A fraction past f64's 15 digits, or a whole number past 64 bits that no f64 holds
    /// exactly, is refused: its f64 would print other digits.
    pub fn to_json(&self) -> Result<Json> {
        if self.is_int() {
            let i = self.trunc();
            if let Some(n) = i.to_i64() {
                return Ok(Json::from(n));
            }
            if let Some(n) = i.to_u64() {
                return Ok(Json::from(n));
            }
            // Read back as its shortest digits (see `ambiguous`), which must be these.
            let f: f64 = self.text().parse().unwrap_or(f64::INFINITY);
            if f.is_finite() && Dec::parse(&format!("{f}")).as_ref() != Some(self) {
                return Err(unsupported(format!(
                    "the number {} is past what oxid holds exactly",
                    self.text()
                )));
            }
        } else if self.digits() > F64_DIGITS || self.text().parse::<f64>().is_ok_and(|f| f == 0.0) {
            return Err(unsupported(format!(
                "the number {} has more significant digits than oxid can hold exactly",
                self.text()
            )));
        }
        float_json(self.text().parse::<f64>().unwrap_or(f64::INFINITY))
    }

    /// cty's `%`: `x - y * trunc(x / y)`, and `x % 0` is `x`.
    pub fn rem(&self, o: &Dec) -> Result<Dec> {
        if o.is_zero() {
            return Ok(self.clone());
        }
        let (a, b, _) = self.align(o);
        // trunc(a / b), in integers.
        let q = Dec::new(&a / &b, 0);
        Ok(self.sub(&o.mul(&q)))
    }
}

/// An f64 result as JSON: whole numbers in the 64-bit range as integers; infinities, which cty
/// keeps but JSON cannot, refused.
pub fn float_json(f: f64) -> Result<Json> {
    if !f.is_finite() {
        return Err(unsupported(
            "an infinite number (as from a division by zero) is not supported",
        ));
    }
    if f.fract() == 0.0 && (-9_223_372_036_854_775_808.0..18_446_744_073_709_551_616.0).contains(&f)
    {
        if let Some(n) = serde_json::Number::from_i128(f as i128) {
            return Ok(Json::Number(n));
        }
    }
    Ok(serde_json::Number::from_f64(f).map_or(Json::Null, Json::Number))
}

/// Whether the decimal digits OpenTofu holds for `n` are not known from its f64: a fraction
/// with more than 15 significant digits (an inexact quotient or a float function's result,
/// which cty holds to 512 bits or prints from 53).
pub fn ambiguous(n: &serde_json::Number) -> bool {
    let Some(f) = n.as_f64().filter(|_| n.is_f64()) else {
        return false;
    };
    // A whole f64 is read as its shortest digits, as a literal (`1e23`) or a provider's float
    // gives them; an exact result whose digits differ is refused when it is made (`to_json`).
    f.fract() != 0.0 && Dec::from_json(n).digits() > F64_DIGITS
}

fn refuse_ambiguous(n: &serde_json::Number) -> Result<Dec> {
    if ambiguous(n) {
        return Err(unsupported(format!(
            "the number {n} is not held exactly by oxid (OpenTofu computes with 512-bit numbers)"
        )));
    }
    Ok(Dec::from_json(n))
}

/// Refuses `v` when it holds an [`ambiguous`] number (before comparing it).
pub fn check_exact(v: &Json) -> Result<()> {
    match v {
        Json::Number(n) => refuse_ambiguous(n).map(drop),
        Json::Array(items) => items.iter().try_for_each(check_exact),
        Json::Object(m) => m.values().try_for_each(check_exact),
        _ => Ok(()),
    }
}

/// A string as cty converts it to a number: `None` when it is not one; unsupported for what
/// cty holds and oxid cannot (`-0`, infinities).
pub fn parse_text(s: &str) -> Result<Option<Dec>> {
    let t = s.strip_prefix(['+', '-']).unwrap_or(s);
    if t.eq_ignore_ascii_case("inf") || t.eq_ignore_ascii_case("infinity") {
        return Err(unsupported("infinite numbers are not supported"));
    }
    let d = Dec::parse(s);
    // What big.ParseFloat also reads: a binary exponent (`1p3`), an exponent past oxid's cap.
    let numeric = !t.is_empty()
        && t.bytes().all(|b| {
            b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'p' | b'P' | b'+' | b'-')
        })
        && t.bytes()
            .next()
            .is_some_and(|b| b.is_ascii_digit() || b == b'.');
    if d.is_none() && numeric {
        return Err(unsupported(format!("the number {s:?} is not supported")));
    }
    if d.as_ref().is_some_and(Dec::is_zero) && s.starts_with('-') {
        return Err(unsupported("negative zero is not supported"));
    }
    Ok(d)
}

/// Refuses JSON text holding a number that f64 does not keep (cty decodes JSON numbers
/// exactly): `-0`, digits past what an f64 holds, out-of-range magnitudes.
pub fn check_json_numbers(text: &str) -> Result<()> {
    let b = text.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < b.len() && matches!(b[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                let tok = &text[start..i];
                let Some(d) = parse_text(tok)? else {
                    continue;
                };
                let held = tok
                    .parse::<f64>()
                    .ok()
                    .and_then(|f| float_json(f).ok())
                    .and_then(|j| match j {
                        Json::Number(n) => Some(Dec::from_json(&n)),
                        _ => None,
                    });
                if held.as_ref() != Some(&d) || (!d.is_int() && d.digits() > F64_DIGITS) {
                    return Err(unsupported(format!(
                        "jsondecode: the number {tok} is not one oxid holds exactly"
                    )));
                }
            }
            _ => i += 1,
        }
    }
    Ok(())
}

/// The exact decimal of `n` for arithmetic, refusing an [`ambiguous`] one.
pub fn exact(n: &serde_json::Number) -> Result<Dec> {
    refuse_ambiguous(n)
}

/// A number as OpenTofu writes it as a string (`tostring`, templates, `join`, ...).
pub fn to_text(n: &serde_json::Number) -> Result<String> {
    Ok(refuse_ambiguous(n)?.text())
}

/// Whether cty holds `d` exactly (a binary fraction of at most 512 significant bits).
pub fn held_exactly(d: &Dec) -> bool {
    let b = Bf::from_dec(d);
    Bf::exact(&b.m, b.e) == *d
}

/// Exact comparison.
pub fn compare(a: &serde_json::Number, b: &serde_json::Number) -> Ordering {
    Dec::from_json(a).cmp(&Dec::from_json(b))
}

/// A number as OpenTofu writes it as a string: all digits, never an exponent (`1e20` is
/// `100000000000000000000`).
pub fn number_string(n: &serde_json::Number) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() => {
            let shortest = f.to_string();
            // Whole numbers print their exact value (2^64 is 18446744073709551616, not
            // ...552000). Up to 15 significant digits a float is that decimal exactly as
            // written (1e23), which OpenTofu keeps, so it prints those digits instead.
            let digits = shortest.trim_start_matches('-').trim_end_matches('0').len();
            if f.fract() == 0.0 && digits > 15 {
                format!("{f:.0}")
            } else {
                shortest
            }
        }
        _ => n.to_string(),
    }
}

/// A number parsed from a string as cty converts one (decimal only, no spaces): `None` when the
/// string is no number; an error when oxid cannot hold it.
pub(crate) fn parse_number(s: &str) -> Result<Option<Json>> {
    parse_text(s)?.map(|d| d.to_json()).transpose()
}

// ─── Go's big.Float.Text ────────────────────────────────────────────────────

/// Whether `d` is a binary fraction: then cty holds it exactly, and a halfway case at a rounding
/// position is a true tie (rounded to even) rather than decided by digits past 512 bits.
pub(crate) fn dyadic(d: &Dec) -> bool {
    held_exactly(d)
}

/// Go's `big.Float.Text(mode, prec)` of a non-negative number for `e`, `f` and `g`; `prec: None`
/// is the shortest form.
pub(crate) fn float_text(d: &Dec, mode: char, prec: Option<usize>) -> Result<String> {
    let (mut mant, mut exp) = decimal_parts(&d.abs());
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
            round_digits(&mut mant, &mut exp, n as usize, None);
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

// ─── cty's 512-bit binary floats ────────────────────────────────────────────

/// cty parses numbers to, and computes with, 512-bit binary floats.
const PREC: usize = 512;

/// A binary float `m * 2^e` with `|m|` of at most [`PREC`] bits.
#[derive(Clone, Debug)]
struct Bf {
    m: BigInt,
    e: i64,
}

impl Bf {
    /// `m * 2^e` (plus a nonzero remainder below its last bit when `sticky`), rounded to
    /// [`PREC`] bits, to nearest, ties to even. A sticky caller gives `m` more than PREC bits.
    fn round(m: BigInt, e: i64, sticky: bool) -> Bf {
        Bf::round_to(m, e, sticky, PREC)
    }

    /// [`Bf::round`] to `prec` bits.
    fn round_to(m: BigInt, e: i64, sticky: bool, prec: usize) -> Bf {
        let neg = m.is_negative();
        let mag = m.abs();
        let bits = mag.bits();
        if bits <= prec {
            return Bf { m, e };
        }
        let shift = bits - prec;
        let q: BigInt = &mag >> shift;
        let rem: BigInt = &mag - (&q << shift);
        let half: BigInt = BigInt::one() << (shift - 1);
        let up = match rem.cmp(&half) {
            Ordering::Greater => true,
            Ordering::Equal => sticky || q.is_odd(),
            Ordering::Less => false,
        };
        let mut q = if up { q + BigInt::one() } else { q };
        let mut e = e + shift as i64;
        if q.bits() > prec {
            q >>= 1;
            e += 1;
        }
        Bf {
            m: if neg { -q } else { q },
            e,
        }
    }

    /// The float nearest a decimal (as `big.ParseFloat` rounds it).
    fn from_dec(d: &Dec) -> Bf {
        if d.e >= 0 {
            return Bf::round(&d.m * pow10(d.e as u64), 0, false);
        }
        Bf::quotient(d.m.clone(), pow10((-d.e) as u64), 0)
    }

    /// `n / den * 2^e`, rounded.
    fn quotient(n: BigInt, den: BigInt, e: i64) -> Bf {
        Bf::quotient_to(n, den, e, PREC)
    }

    /// [`Bf::quotient`] rounded to `prec` bits.
    fn quotient_to(n: BigInt, den: BigInt, e: i64, prec: usize) -> Bf {
        let s = (prec as i64 + 2 + den.abs().bits() as i64 - n.abs().bits() as i64).max(0);
        let (q, r) = (n << s as usize).div_rem(&den);
        Bf::round_to(q, e - s, !r.is_zero(), prec)
    }

    fn add(&self, o: &Bf) -> Bf {
        let e = self.e.min(o.e);
        let a = &self.m << (self.e - e) as usize;
        let b = &o.m << (o.e - e) as usize;
        Bf::round(a + b, e, false)
    }

    fn mul(&self, o: &Bf) -> Bf {
        Bf::round(&self.m * &o.m, self.e + o.e, false)
    }

    fn quo(&self, o: &Bf) -> Bf {
        let neg = self.m.is_negative() != o.m.is_negative();
        let q = Bf::quotient(self.m.abs(), o.m.abs(), self.e - o.e);
        Bf {
            m: if neg { -q.m } else { q.m },
            e: q.e,
        }
    }

    fn neg(&self) -> Bf {
        Bf {
            m: -self.m.clone(),
            e: self.e,
        }
    }

    /// The integer part (`big.Float.Int`, toward zero).
    fn trunc(&self) -> BigInt {
        if self.e >= 0 {
            &self.m << self.e as usize
        } else {
            let mag = self.m.abs() >> (-self.e) as usize;
            if self.m.is_negative() {
                -mag
            } else {
                mag
            }
        }
    }

    /// The exact decimal value.
    fn exact(m: &BigInt, e: i64) -> Dec {
        if e >= 0 {
            Dec::new(m << e as usize, 0)
        } else {
            let k = (-e) as usize;
            Dec::new(m * num_traits::pow(BigInt::from(5u8), k), e)
        }
    }

    /// The shortest decimal that rounds back to this float (`big.Float.Text('f', -1)`, Go's
    /// `roundShortest` over the half-ulp interval at [`PREC`] bits).
    fn shortest(&self) -> Dec {
        self.shortest_at(PREC)
    }

    /// [`Bf::shortest`] for a float of `prec` bits.
    fn shortest_at(&self, prec: usize) -> Dec {
        if self.m.is_zero() {
            return Dec::zero();
        }
        let neg = self.m.is_negative();
        let mag = self.m.abs();
        // Normalized to prec+1 bits, so its last bit is half an ulp.
        let s = prec as i64 + 1 - mag.bits() as i64;
        let (mant, exp) = if s >= 0 {
            (&mag << s as usize, self.e - s)
        } else {
            (&mag >> (-s) as usize, self.e - s)
        };
        let digits = |d: &Dec| decimal_parts(d);
        let (mut dm, mut dexp) = digits(&Bf::exact(&mag, self.e));
        let (lm, _) = digits(&Bf::exact(&(&mant - BigInt::one()), exp));
        let (um, _) = digits(&Bf::exact(&(&mant + BigInt::one()), exp));
        let inclusive = (&mant & BigInt::from(2u8)).is_zero();
        let at = |v: &[u8], i: usize| v.get(i).copied().unwrap_or(b'0');
        for i in 0..dm.len() {
            let (m, l, u) = (dm[i], at(&lm, i), at(&um, i));
            let okdown = l != m || inclusive && i + 1 == lm.len();
            let okup = m != u && (inclusive || m + 1 < u || i + 1 < um.len());
            if okdown && okup {
                round_digits(&mut dm, &mut dexp, i + 1, None);
                break;
            } else if okdown {
                round_digits(&mut dm, &mut dexp, i + 1, Some(false));
                break;
            } else if okup {
                round_digits(&mut dm, &mut dexp, i + 1, Some(true));
                break;
            }
        }
        let d = from_parts(&dm, dexp);
        if neg {
            d.neg()
        } else {
            d
        }
    }
}

/// `|d|` as Go's big decimal: digits `0.mant × 10^exp`, no leading or trailing zeros.
pub(crate) fn decimal_parts(d: &Dec) -> (Vec<u8>, i64) {
    if d.is_zero() {
        return (Vec::new(), 0);
    }
    let digits = d.m.abs().to_string().into_bytes();
    let exp = digits.len() as i64 + d.e;
    (digits, exp)
}

fn from_parts(mant: &[u8], exp: i64) -> Dec {
    if mant.is_empty() {
        return Dec::zero();
    }
    let m: BigInt = std::str::from_utf8(mant)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_default();
    Dec::new(m, exp - mant.len() as i64)
}

/// Go's `decimal.round` (`up: None`, half to even), `roundUp` and `roundDown` at `n` digits.
pub(crate) fn round_digits(mant: &mut Vec<u8>, exp: &mut i64, n: usize, up: Option<bool>) {
    if n >= mant.len() {
        return;
    }
    let up = up.unwrap_or_else(|| {
        if mant[n] == b'5' && n + 1 == mant.len() {
            n > 0 && (mant[n - 1] - b'0') & 1 != 0
        } else {
            mant[n] >= b'5'
        }
    });
    if up {
        let mut k = n;
        while k > 0 && mant[k - 1] >= b'9' {
            k -= 1;
        }
        if k == 0 {
            *mant = vec![b'1'];
            *exp += 1;
        } else {
            mant[k - 1] += 1;
            mant.truncate(k);
        }
    } else {
        mant.truncate(n);
        while mant.last() == Some(&b'0') {
            mant.pop();
        }
        if mant.is_empty() {
            *exp = 0;
        }
    }
}

/// The JSON number of a computed result: its shortest decimal, exactly when oxid can hold it.
/// A result whose decimal is longer than an f64 keeps (an inexact quotient) is stored as the
/// nearest f64, which later text and arithmetic refuse ([`ambiguous`]); one whose f64 would
/// pass for a shorter decimal is refused now.
fn result_json(r: &Bf) -> Result<Json> {
    let d = r.shortest();
    if d.digits() > MAX_DIGITS + 10 {
        return Err(unsupported(
            "a number with more significant digits than oxid holds",
        ));
    }
    if d.is_int() || d.digits() <= F64_DIGITS {
        return d.to_json();
    }
    let f: f64 = d.text().parse().unwrap_or(f64::INFINITY);
    let j = float_json(f)?;
    if let Json::Number(n) = &j {
        if !ambiguous(n) {
            return Err(unsupported(format!(
                "the result {}... has more digits than oxid holds",
                &d.text()[..20.min(d.text().len())]
            )));
        }
    }
    Ok(j)
}

/// The arithmetic operators, as cty computes them.
pub fn arith(op: char, a: &serde_json::Number, b: &serde_json::Number) -> Result<Json> {
    let (dx, dy) = (exact(a)?, exact(b)?);
    let negative_zero = match op {
        '*' => (dx.is_zero() || dy.is_zero()) && (dx.is_negative() || dy.is_negative()),
        '/' => dx.is_zero() && dy.is_negative(),
        _ => false,
    };
    if negative_zero {
        return Err(unsupported("negative zero is not supported"));
    }
    let (x, y) = (Bf::from_dec(&dx), Bf::from_dec(&dy));
    let r = match op {
        '+' => x.add(&y),
        '-' => x.add(&y.neg()),
        '*' => x.mul(&y),
        '/' | '%' if y.m.is_zero() => {
            return match (op, x.m.is_zero()) {
                ('%', _) => exact(a)?.to_json(),
                (_, true) => bail!("can't divide zero by zero or infinity by infinity"),
                _ => float_json(f64::INFINITY),
            }
        }
        '/' => {
            // Integers may come from a function (`length`, `parseint`, `count.index`), which cty
            // holds to 64 bits, or from the configuration (512): a quotient of two integers that
            // is not exact in 64 bits depends on which, so it is refused.
            let q = x.quo(&y);
            if dx.is_int() && dy.is_int() {
                let mag = q.m.abs();
                let significant = mag.bits() - mag.trailing_zeros().unwrap_or(0);
                if Bf::exact(&q.m, q.e).mul(&dy) != dx || significant > 64 {
                    return Err(unsupported(format!(
                        "{dx} / {dy}: the quotient depends on whether the integers came from \
                         the configuration or a function, which oxid does not track",
                        dx = dx.text(),
                        dy = dy.text()
                    )));
                }
            }
            q
        }
        '%' => {
            let q = x.quo(&y).trunc();
            let qy = y.mul(&Bf::round(q, 0, false));
            x.add(&qy.neg())
        }
        _ => bail!("unknown operator {op}"),
    };
    // Likewise a sum, difference or product of integers that 64 bits do not hold.
    if dx.is_int() && dy.is_int() && matches!(op, '+' | '-' | '*') {
        let mag = r.m.abs();
        if mag.bits() - mag.trailing_zeros().unwrap_or(0) > 64 {
            return Err(unsupported(format!(
                "the integer result {} depends on whether its operands came from the \
                 configuration or a function, which oxid does not track",
                Bf::exact(&r.m, r.e).text()
            )));
        }
    }
    result_json(&r)
}

/// A running sum, as cty adds a list (`sum`) and steps a range.
pub struct Sum(Bf);

impl Sum {
    pub fn new(first: &serde_json::Number) -> Result<Sum> {
        Ok(Sum(Bf::from_dec(&exact(first)?)))
    }

    pub fn from_dec(d: &Dec) -> Sum {
        Sum(Bf::from_dec(d))
    }

    pub fn add(&mut self, n: &serde_json::Number) -> Result<()> {
        self.0 = self.0.add(&Bf::from_dec(&exact(n)?));
        Ok(())
    }

    pub fn add_dec(&mut self, d: &Dec) {
        self.0 = self.0.add(&Bf::from_dec(d));
    }

    pub fn value(&self) -> Result<Json> {
        result_json(&self.0)
    }

    /// Exact comparison with a decimal.
    pub fn cmp_dec(&self, d: &Dec) -> Ordering {
        // As cty compares: with the bound rounded to 512 bits too.
        let b = Bf::from_dec(d);
        Bf::exact(&self.0.m, self.0.e).cmp(&Bf::exact(&b.m, b.e))
    }
}

// ─── Numbers with their precision ───────────────────────────────────────────

/// Integers of smaller magnitude are exact at every precision cty gives a number (53 bits or
/// more).
const SMALL: i64 = 1 << 53;

/// A cty number: a binary float and its precision in bits, as go-cty holds a `big.Float`. The
/// precision decides how results round and how the number prints: 512 bits for what is parsed
/// from text, 64 for integers and 53 for floats from functions and providers, and what
/// arithmetic makes of them (docs/design/0003-typed-values.md, 4.5). Equality and order compare
/// values only, with `-0` equal to `0`.
#[derive(Clone, Debug)]
pub struct Number {
    prec: u32,
    kind: Kind,
}

#[derive(Clone, Debug)]
enum Kind {
    /// An integer of magnitude below 2^53, zero included: no `BigInt` for the common case.
    Small(i64),
    NegZero,
    Inf {
        neg: bool,
    },
    /// Any other finite value, `m * 2^e` with `m` odd and of at most `prec` bits.
    Big(Bf),
}

/// A finite or infinite value apart from its precision, for arithmetic.
enum Parts {
    Zero { neg: bool },
    Inf { neg: bool },
    Fin(Bf),
}

impl Number {
    /// cty's `NumberIntVal`: 64 bits.
    pub fn int(i: i64) -> Number {
        Number::exact(Parts::Fin(Bf { m: i.into(), e: 0 }), 64)
    }

    /// cty's `NumberUIntVal`: 64 bits.
    pub fn uint(u: u64) -> Number {
        Number::exact(Parts::Fin(Bf { m: u.into(), e: 0 }), 64)
    }

    /// `big.Float.SetInt` on a new float (`parseint`): as many bits as the integer has, and at
    /// least 64.
    pub fn big_int(i: BigInt) -> Number {
        let prec = (i.bits() as u32).max(64);
        Number::exact(Parts::Fin(Bf { m: i, e: 0 }), prec)
    }

    /// cty's `NumberFloatVal`: 53 bits. `None` for NaN, which cty has no value for.
    pub fn float(f: f64) -> Option<Number> {
        if f.is_nan() {
            return None;
        }
        let neg = f.is_sign_negative();
        let parts = if f.is_infinite() {
            Parts::Inf { neg }
        } else if f == 0.0 {
            Parts::Zero { neg }
        } else {
            let bits = f.to_bits();
            let exp = ((bits >> 52) & 0x7ff) as i64;
            let frac = bits & ((1 << 52) - 1);
            let (m, e) = match exp {
                0 => (frac, -1074),
                _ => (frac | 1 << 52, exp - 1075),
            };
            let m = BigInt::from(m);
            Parts::Fin(Bf {
                m: if neg { -m } else { m },
                e,
            })
        };
        Some(Number::exact(parts, 53))
    }

    /// cty's `ParseNumberVal`: `big.ParseFloat(s, 10, 512, ToNearestEven)`. A sign, then
    /// `inf` or `Inf`, or decimal digits with an optional point and an optional exponent
    /// (`e` for a power of ten, `p` for a power of two); nothing else, no spaces.
    pub fn parse(s: &str) -> Option<Number> {
        let (neg, body) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        if body == "inf" || body == "Inf" {
            return Some(Number::exact(Parts::Inf { neg }, 512));
        }
        if body.starts_with(['+', '-']) {
            return None;
        }
        let (mant, shift) = match body.find(['p', 'P']) {
            Some(i) if !body[..i].contains(['e', 'E']) => {
                let x = &body[i + 1..];
                let digits = x.strip_prefix(['+', '-']).unwrap_or(x);
                if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
                    return None;
                }
                (
                    &body[..i],
                    // As `Dec::parse` caps decimal exponents (10^100000 is about 2^332193).
                    x.parse::<i64>().ok().filter(|x| x.abs() < 332_193)?,
                )
            }
            Some(_) => return None,
            None => (body, 0),
        };
        let d = Dec::parse(mant)?;
        if d.is_zero() {
            return Some(Number::exact(Parts::Zero { neg }, 512));
        }
        let mut b = Bf::from_dec(&if neg { d.neg() } else { d });
        b.e += shift;
        Some(Number::exact(Parts::Fin(b), 512))
    }

    /// `parts`, already held in `prec` bits.
    fn exact(parts: Parts, prec: u32) -> Number {
        let kind = match parts {
            Parts::Zero { neg: false } => Kind::Small(0),
            Parts::Zero { neg: true } => Kind::NegZero,
            Parts::Inf { neg } => Kind::Inf { neg },
            Parts::Fin(Bf { mut m, mut e }) => {
                let tz = m.trailing_zeros().unwrap_or(0);
                m >>= tz;
                e += tz as i64;
                if e >= 0 && m.bits() as i64 + e <= 53 {
                    // At most 53 bits: always an i64.
                    Kind::Small((m << e as usize).to_i64().unwrap_or_default())
                } else {
                    Kind::Big(Bf { m, e })
                }
            }
        };
        Number { prec, kind }
    }

    /// `parts` rounded to `prec` bits.
    fn rounded(parts: Parts, prec: u32) -> Number {
        match parts {
            Parts::Fin(b) => Number::exact(
                Parts::Fin(Bf::round_to(b.m, b.e, false, prec as usize)),
                prec,
            ),
            p => Number::exact(p, prec),
        }
    }

    fn parts(&self) -> Parts {
        match &self.kind {
            Kind::Small(0) => Parts::Zero { neg: false },
            Kind::Small(n) => Parts::Fin(Bf {
                m: (*n).into(),
                e: 0,
            }),
            Kind::NegZero => Parts::Zero { neg: true },
            Kind::Inf { neg } => Parts::Inf { neg: *neg },
            Kind::Big(b) => Parts::Fin(b.clone()),
        }
    }

    /// The precision in bits.
    pub fn prec(&self) -> u32 {
        self.prec
    }

    pub fn is_infinite(&self) -> bool {
        matches!(self.kind, Kind::Inf { .. })
    }

    /// Whether the sign is negative (`-0` included).
    pub fn is_negative(&self) -> bool {
        match &self.kind {
            Kind::Small(n) => *n < 0,
            Kind::NegZero => true,
            Kind::Inf { neg } => *neg,
            Kind::Big(b) => b.m.is_negative(),
        }
    }

    pub fn is_int(&self) -> bool {
        match &self.kind {
            Kind::Small(_) | Kind::NegZero => true,
            Kind::Inf { .. } => false,
            Kind::Big(b) => b.e >= 0,
        }
    }

    /// The value as an `i64`, when it is an integer in range.
    pub fn as_i64(&self) -> Option<i64> {
        match &self.kind {
            Kind::Small(n) => Some(*n),
            Kind::NegZero => Some(0),
            Kind::Inf { .. } => None,
            Kind::Big(b) if b.e >= 0 && b.m.bits() as i64 + b.e <= 64 => {
                (&b.m << b.e as usize).to_i64()
            }
            Kind::Big(_) => None,
        }
    }

    /// The value as an `f64`, when an `f64` holds it exactly (`big.Float.Float64` with
    /// `big.Exact`).
    pub fn as_f64(&self) -> Option<f64> {
        let f = match &self.kind {
            Kind::Small(n) => return Some(*n as f64),
            Kind::NegZero => return Some(-0.0),
            Kind::Inf { neg } => {
                return Some(if *neg {
                    f64::NEG_INFINITY
                } else {
                    f64::INFINITY
                })
            }
            Kind::Big(b) if b.m.bits() <= 53 => {
                // Two steps, so a subnormal result is not lost to an intermediate underflow.
                let half = b.e / 2;
                b.m.to_f64()? * 2f64.powi(half as i32) * 2f64.powi((b.e - half) as i32)
            }
            Kind::Big(_) => return None,
        };
        // By value: `==` is cty's text equality, which a 512-bit equal of `f` fails.
        (Number::float(f)?.cmp_value(self) == Ordering::Equal).then_some(f)
    }

    /// The exact decimal value (`None` for an infinity; `-0` is zero).
    pub fn to_dec(&self) -> Option<Dec> {
        match &self.kind {
            Kind::Small(n) => Some(Dec::from_i128((*n).into())),
            Kind::NegZero => Some(Dec::zero()),
            Kind::Inf { .. } => None,
            Kind::Big(b) => Some(Bf::exact(&b.m, b.e)),
        }
    }

    /// `big.Float.Text('f', -1)`: the shortest decimal that reads back as this number at its
    /// precision, never an exponent; `-0`, `+Inf`, `-Inf`.
    pub fn text(&self) -> String {
        match &self.kind {
            Kind::Small(n) => n.to_string(),
            Kind::NegZero => "-0".into(),
            Kind::Inf { neg: true } => "-Inf".into(),
            Kind::Inf { neg: false } => "+Inf".into(),
            Kind::Big(b) => b.shortest_at(self.prec as usize).text(),
        }
    }

    /// `big.Float.Text('g', 10)`, which cty hashes set elements by.
    pub(crate) fn hash_text(&self) -> Result<String> {
        let Some(d) = self.to_dec() else {
            return Ok(self.text());
        };
        let sign = if self.is_negative() { "-" } else { "" };
        Ok(format!("{sign}{}", float_text(&d.abs(), 'g', Some(10))?))
    }

    pub fn neg(&self) -> Number {
        let kind = match &self.kind {
            Kind::Small(0) => Kind::NegZero,
            Kind::Small(n) => Kind::Small(-n),
            Kind::NegZero => Kind::Small(0),
            Kind::Inf { neg } => Kind::Inf { neg: !neg },
            Kind::Big(b) => Kind::Big(b.neg()),
        };
        Number {
            prec: self.prec,
            kind,
        }
    }

    /// `a + b` (cty's `Add`): rounded to the larger precision.
    pub fn add(&self, o: &Number) -> Result<Number> {
        self.add_at(
            o,
            self.prec.max(o.prec),
            "can't compute sum of opposing infinities",
        )
    }

    /// `a - b` (cty's `Subtract`).
    pub fn sub(&self, o: &Number) -> Result<Number> {
        self.add_at(
            &o.neg(),
            self.prec.max(o.prec),
            "can't subtract infinity from itself",
        )
    }

    /// `big.Float.Add` into a float of `prec` bits.
    fn add_at(&self, o: &Number, prec: u32, nan: &str) -> Result<Number> {
        if let (Kind::Small(a), Kind::Small(b)) = (&self.kind, &o.kind) {
            let s = a + b;
            if s != 0 && s.abs() < SMALL {
                return Ok(Number {
                    prec,
                    kind: Kind::Small(s),
                });
            }
        }
        let parts = match (self.parts(), o.parts()) {
            (Parts::Inf { neg: a }, Parts::Inf { neg: b }) if a != b => bail!("{nan}"),
            (Parts::Inf { neg }, _) | (_, Parts::Inf { neg }) => Parts::Inf { neg },
            (Parts::Zero { neg: a }, Parts::Zero { neg: b }) => Parts::Zero { neg: a && b },
            (Parts::Zero { .. }, x) | (x, Parts::Zero { .. }) => x,
            (Parts::Fin(a), Parts::Fin(b)) => {
                let e = a.e.min(b.e);
                let m = (a.m << (a.e - e) as usize) + (b.m << (b.e - e) as usize);
                // A sum that cancels is +0 when rounding to nearest, as in big.Float.
                match m.is_zero() {
                    true => Parts::Zero { neg: false },
                    false => Parts::Fin(Bf { m, e }),
                }
            }
        };
        Ok(Number::rounded(parts, prec))
    }

    /// `a * b` (cty's `Multiply`): the 512-bit product, at the larger precision or more if the
    /// product needs more bits.
    pub fn mul(&self, o: &Number) -> Result<Number> {
        let prec = self.prec.max(o.prec);
        if let (Kind::Small(a), Kind::Small(b)) = (&self.kind, &o.kind) {
            let p = i128::from(*a) * i128::from(*b);
            if p != 0 && p.abs() < i128::from(SMALL) {
                return Ok(Number {
                    prec,
                    kind: Kind::Small(p as i64),
                });
            }
        }
        let r = self.mul_at(o, PREC as u32)?;
        let min_prec = match &r.kind {
            Kind::Big(b) => b.m.bits() as u32,
            Kind::Small(n) if *n != 0 => 64 - n.unsigned_abs().leading_zeros() - n.trailing_zeros(),
            _ => 0,
        };
        Ok(Number {
            prec: prec.max(min_prec),
            kind: r.kind,
        })
    }

    /// `big.Float.Mul` into a float of `prec` bits.
    fn mul_at(&self, o: &Number, prec: u32) -> Result<Number> {
        let neg = self.is_negative() != o.is_negative();
        let parts = match (self.parts(), o.parts()) {
            (Parts::Zero { .. }, Parts::Inf { .. }) | (Parts::Inf { .. }, Parts::Zero { .. }) => {
                bail!("can't multiply zero by infinity")
            }
            (Parts::Inf { .. }, _) | (_, Parts::Inf { .. }) => Parts::Inf { neg },
            (Parts::Zero { .. }, _) | (_, Parts::Zero { .. }) => Parts::Zero { neg },
            (Parts::Fin(a), Parts::Fin(b)) => Parts::Fin(Bf {
                m: a.m * b.m,
                e: a.e + b.e,
            }),
        };
        Ok(Number::rounded(parts, prec))
    }

    /// `a / b` (cty's `Divide`): rounded to the larger precision; `x / 0` is an infinity.
    pub fn div(&self, o: &Number) -> Result<Number> {
        let prec = self.prec.max(o.prec);
        let neg = self.is_negative() != o.is_negative();
        let parts = match (self.parts(), o.parts()) {
            (Parts::Zero { .. }, Parts::Zero { .. }) | (Parts::Inf { .. }, Parts::Inf { .. }) => {
                bail!("can't divide zero by zero or infinity by infinity")
            }
            (Parts::Inf { .. }, _) | (_, Parts::Zero { .. }) => Parts::Inf { neg },
            (Parts::Zero { .. }, _) | (_, Parts::Inf { .. }) => Parts::Zero { neg },
            (Parts::Fin(a), Parts::Fin(b)) => {
                let q = Bf::quotient_to(a.m.abs(), b.m.abs(), a.e - b.e, prec as usize);
                Parts::Fin(if neg { q.neg() } else { q })
            }
        };
        Ok(Number::exact(parts, prec))
    }

    /// cty's `ceil` (`up`) or `floor`: the nearest whole number above or below, at this
    /// number's precision (`big.Float.SetInt` on its copy); an infinity is itself.
    pub fn round_whole(&self, up: bool) -> Number {
        let Some(d) = self.to_dec() else {
            return self.clone();
        };
        let i = if up { d.ceil() } else { d.floor() };
        match i.is_zero() {
            true => Number::exact(Parts::Zero { neg: false }, self.prec),
            false => Number::rounded(Parts::Fin(Bf { m: i, e: 0 }), self.prec),
        }
    }

    /// `a % b` (cty's `Modulo`): `a - b * trunc(a / b)`, each step at `a`'s precision; `a % 0`
    /// is `a`.
    pub fn rem(&self, o: &Number) -> Result<Number> {
        if matches!(o.kind, Kind::Small(0) | Kind::NegZero) {
            return Ok(self.clone());
        }
        if self.is_infinite() || o.is_infinite() {
            bail!("can't use modulo with zero and infinity");
        }
        let q = match self.div(o)?.parts() {
            Parts::Fin(b) => b.trunc(),
            _ => BigInt::zero(),
        };
        let q = match q.is_zero() {
            true => Number::exact(Parts::Zero { neg: false }, self.prec),
            false => Number::rounded(Parts::Fin(Bf { m: q, e: 0 }), self.prec),
        };
        let p = o.mul_at(&q, self.prec)?;
        self.add_at(
            &p.neg(),
            self.prec,
            "can't use modulo with zero and infinity",
        )
    }
}

/// cty's number equality (`rawNumberEqual`): integers by value, other numbers by their text
/// (`Text('f', -1)` at each one's precision), so a 53-bit `0.1` equals a 512-bit `0.1`; `-0`
/// equals `0`. Order is [`Number::cmp_value`], by exact value.
impl PartialEq for Number {
    fn eq(&self, o: &Number) -> bool {
        let sign = |n: &Number| match n.cmp_value(&Number::int(0)) {
            Ordering::Less => -1,
            Ordering::Equal => 0,
            Ordering::Greater => 1,
        };
        if sign(self) != sign(o) {
            return false;
        }
        match (self.is_int(), o.is_int()) {
            (true, true) => self.cmp_value(o) == Ordering::Equal,
            (false, false) => self.text() == o.text(),
            _ => false,
        }
    }
}

impl Number {
    /// The order of the exact values, `-0` and `0` alike.
    pub fn cmp_value(&self, o: &Number) -> Ordering {
        if let (Kind::Small(a), Kind::Small(b)) = (&self.kind, &o.kind) {
            return a.cmp(b);
        }
        let rank = |p: &Parts| match p {
            Parts::Inf { neg: true } => 0,
            Parts::Inf { neg: false } => 2,
            _ => 1,
        };
        let (a, b) = (self.parts(), o.parts());
        if rank(&a) != rank(&b) || rank(&a) != 1 {
            return rank(&a).cmp(&rank(&b));
        }
        let fin = |p: Parts| match p {
            Parts::Fin(b) => Some(b),
            _ => None,
        };
        let (a, b) = match (fin(a), fin(b)) {
            (None, None) => return Ordering::Equal,
            (Some(a), None) => return a.m.sign().cmp(&num_bigint_dig::Sign::NoSign),
            (None, Some(b)) => return num_bigint_dig::Sign::NoSign.cmp(&b.m.sign()),
            (Some(a), Some(b)) => (a, b),
        };
        if a.m.sign() != b.m.sign() {
            return a.m.sign().cmp(&b.m.sign());
        }
        // Magnitudes by their top bit first, so a huge exponent gap never needs a huge shift.
        let top = |b: &Bf| b.m.bits() as i64 + b.e;
        let by_magnitude = match top(&a).cmp(&top(&b)) {
            Ordering::Equal => {
                let e = a.e.min(b.e);
                (a.m.abs() << (a.e - e) as usize).cmp(&(b.m.abs() << (b.e - e) as usize))
            }
            other => other,
        };
        match a.m.is_negative() {
            true => by_magnitude.reverse(),
            false => by_magnitude,
        }
    }
}

impl std::fmt::Display for Number {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text())
    }
}
