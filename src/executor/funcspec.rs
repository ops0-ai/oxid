//! The function call wrapper (design 0003, 5.3): every built-in function is called through
//! [`call`], which applies what go-cty's `Function.Call` decides for it. In step 3 of T4a most
//! functions still run on today's JSON implementations through an adapter: the typed arguments
//! are unmarked and written as JSON, and the result is read back with the function's return
//! type. A few whose results depend on types, marks or number precision are native here.

use std::collections::HashMap;
use std::sync::OnceLock;

use anyhow::{anyhow, bail, Result};
use serde_json::Value as Json;

use crate::cty::{convert, Marks, Number, Type, Unsupported, Value};
use crate::executor::eval::SENSITIVE_ERROR;

/// Each function's return type, from `tofu metadata functions -json` (OpenTofu 1.11.5;
/// `scripts/gen-funcspec.py` prints these rows). Where it is `dynamic`, or holds `dynamic`,
/// OpenTofu works the type out from the arguments; the adapter takes it from the result.
const RETURN_TYPES: &[(&str, &str)] = &[
    ("abs", r#""number""#),
    ("abspath", r#""string""#),
    ("alltrue", r#""bool""#),
    ("anytrue", r#""bool""#),
    ("base64decode", r#""string""#),
    ("base64encode", r#""string""#),
    ("base64gunzip", r#""string""#),
    ("base64gzip", r#""string""#),
    ("base64sha256", r#""string""#),
    ("base64sha512", r#""string""#),
    ("basename", r#""string""#),
    ("bcrypt", r#""string""#),
    ("ceil", r#""number""#),
    ("chomp", r#""string""#),
    ("chunklist", r#"["list",["list","dynamic"]]"#),
    ("cidrcontains", r#""bool""#),
    ("cidrhost", r#""string""#),
    ("cidrnetmask", r#""string""#),
    ("cidrsubnet", r#""string""#),
    ("cidrsubnets", r#"["list","string"]"#),
    ("coalesce", r#""dynamic""#),
    ("coalescelist", r#""dynamic""#),
    ("compact", r#"["list","string"]"#),
    ("concat", r#""dynamic""#),
    ("contains", r#""dynamic""#),
    ("csvdecode", r#""dynamic""#),
    ("dirname", r#""string""#),
    ("distinct", r#"["list","dynamic"]"#),
    ("element", r#""dynamic""#),
    ("endswith", r#""bool""#),
    ("ephemeralasnull", r#""dynamic""#),
    ("file", r#""string""#),
    ("filebase64", r#""string""#),
    ("filebase64sha256", r#""string""#),
    ("filebase64sha512", r#""string""#),
    ("fileexists", r#""bool""#),
    ("filemd5", r#""string""#),
    ("fileset", r#"["set","string"]"#),
    ("filesha1", r#""string""#),
    ("filesha256", r#""string""#),
    ("filesha512", r#""string""#),
    ("flatten", r#""dynamic""#),
    ("floor", r#""number""#),
    ("format", r#""string""#),
    ("formatdate", r#""string""#),
    ("formatlist", r#"["list","string"]"#),
    ("indent", r#""string""#),
    ("index", r#""dynamic""#),
    ("issensitive", r#""bool""#),
    ("join", r#""string""#),
    ("jsondecode", r#""dynamic""#),
    ("jsonencode", r#""string""#),
    ("keys", r#""dynamic""#),
    ("length", r#""number""#),
    ("log", r#""number""#),
    ("lookup", r#""dynamic""#),
    ("lower", r#""string""#),
    ("matchkeys", r#"["list","dynamic"]"#),
    ("max", r#""number""#),
    ("md5", r#""string""#),
    ("merge", r#""dynamic""#),
    ("min", r#""number""#),
    ("nonsensitive", r#""dynamic""#),
    ("one", r#""dynamic""#),
    ("parseint", r#""dynamic""#),
    ("pathexpand", r#""string""#),
    ("plantimestamp", r#""string""#),
    ("pow", r#""number""#),
    ("range", r#"["list","number"]"#),
    ("regex", r#""dynamic""#),
    ("regexall", r#"["list","dynamic"]"#),
    ("replace", r#""string""#),
    ("reverse", r#""dynamic""#),
    ("rsadecrypt", r#""string""#),
    ("sensitive", r#""dynamic""#),
    ("setintersection", r#"["set","dynamic"]"#),
    ("setproduct", r#""dynamic""#),
    ("setsubtract", r#"["set","dynamic"]"#),
    ("setunion", r#"["set","dynamic"]"#),
    ("sha1", r#""string""#),
    ("sha256", r#""string""#),
    ("sha512", r#""string""#),
    ("signum", r#""number""#),
    ("slice", r#""dynamic""#),
    ("sort", r#"["list","string"]"#),
    ("split", r#"["list","string"]"#),
    ("startswith", r#""bool""#),
    ("strcontains", r#""bool""#),
    ("strrev", r#""string""#),
    ("substr", r#""string""#),
    ("sum", r#""dynamic""#),
    ("templatefile", r#""dynamic""#),
    ("templatestring", r#""dynamic""#),
    ("textdecodebase64", r#""string""#),
    ("textencodebase64", r#""string""#),
    ("timeadd", r#""string""#),
    ("timecmp", r#""number""#),
    ("timestamp", r#""string""#),
    ("title", r#""string""#),
    ("tobool", r#""bool""#),
    ("tolist", r#"["list","dynamic"]"#),
    ("tomap", r#"["map","dynamic"]"#),
    ("tonumber", r#""number""#),
    ("toset", r#"["set","dynamic"]"#),
    ("tostring", r#""string""#),
    ("transpose", r#"["map",["list","string"]]"#),
    ("trim", r#""string""#),
    ("trimprefix", r#""string""#),
    ("trimspace", r#""string""#),
    ("trimsuffix", r#""string""#),
    ("upper", r#""string""#),
    ("urldecode", r#""string""#),
    ("urlencode", r#""string""#),
    ("uuid", r#""string""#),
    ("uuidv5", r#""string""#),
    ("values", r#""dynamic""#),
    ("yamldecode", r#""dynamic""#),
    ("yamlencode", r#""string""#),
    ("zipmap", r#""dynamic""#),
];

/// The return type of function `name` (dynamic for one the table lacks).
pub(crate) fn return_type(name: &str) -> Type {
    static TYPES: OnceLock<HashMap<&'static str, Type>> = OnceLock::new();
    let types = TYPES.get_or_init(|| {
        RETURN_TYPES
            .iter()
            .map(|(n, t)| {
                let ty = serde_json::from_str(t)
                    .ok()
                    .and_then(|j| Type::from_json(&j).ok())
                    .unwrap_or(Type::Dynamic);
                (*n, ty)
            })
            .collect()
    });
    types.get(name).cloned().unwrap_or(Type::Dynamic)
}

/// Functions whose implementation returns unknown for known arguments (during plan).
const PHASE_FUNCTIONS: &[&str] = &["timestamp", "uuid", "bcrypt", "plantimestamp"];

/// Call the built-in function `name` (without `core::`) on evaluated `args`, as go-cty's
/// `Function.Call` does: natively for the functions [`native`] has, else through the adapter
/// to `json_impl`, today's implementation on JSON. The adapter returns an unknown of the
/// return type when an argument is not wholly known (more unknown than OpenTofu where a
/// function keeps known parts, never less), and marks the result with every mark of every
/// argument, whole.
pub(crate) fn call(
    name: &str,
    args: &[Value],
    json_impl: impl FnOnce(&[Json]) -> Result<Json>,
) -> Result<Value> {
    if let Some(v) = native(name, args)? {
        return Ok(v);
    }
    // `coalesce`: its arguments' unified type (a list and a set give a list); `None` when
    // they have none, which the implementation refuses.
    let unified = (name == "coalesce")
        .then(|| crate::cty::unify(&args.iter().map(Value::ty).collect::<Vec<_>>()))
        .flatten();
    let ret = unified.clone().unwrap_or_else(|| return_type(name));
    let mut marks = Marks::NONE;
    let unmarked: Vec<Value> = args
        .iter()
        .map(|a| {
            let (v, m) = a.clone().unmark_deep();
            marks = marks.union(m);
            v
        })
        .collect();
    if unmarked.iter().any(|a| !a.is_wholly_known()) {
        // The length of a map or object with unknown values is known: `count` depends on it.
        if let ("length", [v]) = (name, unmarked.as_slice()) {
            match v {
                Value::Map(..) => return Ok(v.length()?.mark(marks)),
                Value::Object(attrs) => {
                    return Ok(Value::Number(Number::int(attrs.len() as i64)).mark(marks))
                }
                _ => {}
            }
        }
        return Ok(Value::unknown(ret).mark(marks));
    }
    // Arguments whose types unify only to dynamic (a null beside a list) each keep their own
    // (go-cty converts them to dynamic): the first that is not null is the result, as it is
    // (`""` is passed over only for a string result).
    if unified == Some(Type::Dynamic) {
        let first = unmarked.iter().find(|v| !v.is_null());
        return match first {
            Some(v) => Ok(v.clone().mark(marks)),
            None => bail!("no non-null, non-empty-string arguments"),
        };
    }
    let json = unmarked
        .iter()
        .map(|v| arg_json(name, v))
        .collect::<Result<Vec<_>>>()?;
    let out = match json_impl(&json) {
        Ok(out) => out,
        // Its text may quote a value derived from a secret.
        Err(e) if !marks.is_empty() => {
            return Err(match e.downcast_ref::<Unsupported>() {
                Some(_) => Unsupported(SENSITIVE_ERROR.into()).into(),
                None => anyhow!(SENSITIVE_ERROR),
            })
        }
        Err(e) => return Err(e),
    };
    // Only the phase functions return unknown for known arguments; any other unknown marker in
    // a result came from input text (`base64decode` of its bytes).
    if !PHASE_FUNCTIONS.contains(&name) && crate::executor::unknown::contains_unknown(&out) {
        return Err(Unsupported(format!(
            "{name}() produced text that is oxid's unknown-value marker"
        ))
        .into());
    }
    Ok(result(name, &out, &ret)?.mark(marks))
}

/// An argument as today's implementations take it: oxid's JSON, sets as arrays in set order.
/// A number JSON does not hold exactly is refused, as those implementations would round it.
fn arg_json(name: &str, v: &Value) -> Result<Json> {
    if let Some(n) = inexact_number(v) {
        return Err(Unsupported(format!(
            "{name}() of the number {} is not supported yet (it has more digits than oxid's \
             implementation of {name}() holds)",
            n.text()
        ))
        .into());
    }
    Ok(crate::cty::json::to_oxid_json(v, &v.ty())?.0)
}

/// A number in `v` that a JSON number does not hold exactly.
fn inexact_number(v: &Value) -> Option<&Number> {
    match v.unmarked() {
        Value::Number(n) => crate::cty::json::json_number(n).is_none().then_some(n),
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
            items.iter().find_map(inexact_number)
        }
        Value::Map(_, m) | Value::Object(m) => m.values().find_map(inexact_number),
        _ => None,
    }
}

/// A JSON result read back with the function's return type, and its numbers with the
/// precision go-cty gives them: 64 bits for counts and indexes (`NumberIntVal`), 53 for `pow`
/// and `log` (`NumberFloatVal`), as many bits as `parseint`'s integer has (at least 64), else
/// 512, as JSON reads.
fn result(name: &str, out: &Json, ret: &Type) -> Result<Value> {
    let v = crate::cty::json::from_plain_json(out, &Type::Dynamic)?;
    // A result the return type does not take keeps its JSON's type (an implementation that
    // answers more loosely than OpenTofu's), rather than failing a call that works today.
    let v = match ret {
        Type::Dynamic => v,
        ret => convert(&v, ret).unwrap_or(v),
    };
    let Value::Number(n) = &v else {
        return Ok(v);
    };
    let typed = match name {
        "length" | "index" | "signum" | "timecmp" => n.as_i64().map(Number::int),
        "pow" | "log" => n.as_f64().and_then(Number::float),
        "parseint" => n
            .to_dec()
            .filter(|d| d.is_int())
            .map(|d| Number::big_int(d.trunc())),
        _ => None,
    };
    Ok(typed.map(Value::Number).unwrap_or(v))
}

/// The functions evaluated on typed values already, as their go-cty or OpenTofu
/// implementations are: `None` for the others.
fn native(name: &str, args: &[Value]) -> Result<Option<Value>> {
    let want = match name {
        "tostring" => Type::String,
        "tonumber" => Type::Number,
        "tobool" => Type::Bool,
        "tolist" => Type::list(Type::Dynamic),
        "toset" => Type::set(Type::Dynamic),
        "tomap" => Type::map(Type::Dynamic),
        "sensitive" | "nonsensitive" => {
            let [v] = args else {
                bail!("{name}() expects 1 argument, got {}", args.len());
            };
            return Ok(Some(match name {
                "sensitive" => {
                    // Provider diagnostics and log lines are masked with it (see `RUN_SECRETS`).
                    let mut secrets = Vec::new();
                    crate::executor::eval::value_string_leaves(v, &mut secrets);
                    crate::executor::eval::note_run_secrets(&secrets);
                    v.clone().mark(Marks::SENSITIVE)
                }
                // Removes the mark on the value itself only (`Unmark`).
                _ => v.clone().unmark().0,
            }));
        }
        "ceil" | "floor" => return round_whole(name, args).map(Some),
        _ => return Ok(None),
    };
    let [v] = args else {
        bail!("{name}() expects 1 argument, got {}", args.len());
    };
    to_type(v, &want).map(Some)
}

/// OpenTofu's `MakeToFunc`: `v` converted to `want`, its marks kept where they were; an
/// unknown argument gives an unknown of `want`.
fn to_type(v: &Value, want: &Type) -> Result<Value> {
    let got = v.ty();
    let bad = |what: String| anyhow!("Invalid value for \"v\" parameter: {what}.");
    if got != *want && !convertible(&got, want) {
        return Err(bad(match (&got, want) {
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
        }));
    }
    if !v.is_known() {
        return Ok(Value::unknown(want.clone()));
    }
    convert(v, want).map_err(|_| {
        let (val, _) = v.clone().unmark_deep();
        // A decimal whose exponent oxid's numbers do not reach (`1e100000`) is a number to
        // OpenTofu.
        if let (Value::String(s), Type::Number) = (&val, want) {
            if is_decimal(s) {
                return Unsupported(format!(
                    "the number {s} is not supported (exponent too large)"
                ))
                .into();
            }
        }
        let quoted = |s: &str| crate::cty::set::go_quote(s);
        bad(match (&got, want) {
            _ if v.has_marks() => format!(
                "cannot convert this sensitive {} to {}",
                got.friendly_name(),
                want.friendly_name_for_constraint()
            ),
            (Type::String, Type::Bool) => format!(
                "cannot convert {} to bool; only the strings \"true\" or \"false\" are allowed",
                match &val {
                    Value::String(s) => quoted(s),
                    _ => "string".into(),
                }
            ),
            (Type::String, Type::Number) => format!(
                "cannot convert {} to number; given string must be a decimal representation of a \
                 number",
                match &val {
                    Value::String(s) => quoted(s),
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

/// Whether go-cty has an (unsafe) conversion from `got` to `want`.
fn convertible(got: &Type, want: &Type) -> bool {
    // A null of `got` converts exactly when any value of it could.
    convert(&Value::unknown(got.clone()), want).is_ok()
}

/// go-cty's `ceil` and `floor`: a known, non-null number, its marks on the result.
fn round_whole(name: &str, args: &[Value]) -> Result<Value> {
    let [v] = args else {
        bail!("{name}() expects 1 argument, got {}", args.len());
    };
    let (v, marks) = v.clone().unmark_deep();
    let v = match v {
        Value::Null(_) => bail!("Invalid value for \"num\" parameter: argument must not be null."),
        v => convert(&v, &Type::Number)
            .map_err(|e| anyhow!("Invalid value for \"num\" parameter: {e}."))?,
    };
    Ok(match v {
        Value::Number(n) => Value::Number(n.round_whole(name == "ceil")),
        _ => Value::unknown(Type::Number),
    }
    .mark(marks))
}
