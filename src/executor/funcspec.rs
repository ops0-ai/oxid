//! The function call wrapper (design 0003, 5.3): every built-in function is called through
//! [`call`], which does what hclsyntax's `FunctionCallExpr` and go-cty's `Function.Call` do
//! around a function: it checks the number of arguments, converts each to its parameter's type,
//! applies each parameter's `Allow*` flags (a null refused, a dynamic-typed argument making the
//! result an unknown of dynamic type, an unknown argument making the result an unknown of the
//! return type, marks removed deeply and put on the result), works out the return type, and
//! calls the typed implementation in `functions.rs`. Provider-defined functions go through
//! the same wrapper ([`call_with`]), with the provider's signature.

use std::collections::HashMap;
use std::sync::OnceLock;

use anyhow::{anyhow, bail, Result};

use crate::cty::{convert, Marks, Type, Unsupported, Value};
use crate::executor::eval::SENSITIVE_ERROR;
use crate::executor::functions::{self, FnEnv};

/// go-cty's `Parameter` flags: `AllowNull`, `AllowUnknown`, `AllowDynamicType`, `AllowMarked`.
pub(crate) const N: u8 = 1;
pub(crate) const U: u8 = 2;
const D: u8 = 4;
const M: u8 = 8;

/// A parameter: name, type (cty's JSON type form) and flags.
type ParamRow = (&'static str, &'static str, u8);

/// Each function's parameters, variadic parameter and return type, from `tofu metadata
/// functions -json` (OpenTofu 1.11.5), with the flags transcribed from the Go source:
/// `scripts/gen-funcspec.py` prints these rows. Where the return type is or holds `dynamic`,
/// the implementation works it out from the arguments ([`functions::return_type`]).
#[rustfmt::skip]
const SPECS: &[(&str, &[ParamRow], Option<ParamRow>, &str)] = &[
    ("abs", &[("num", r#""number""#, D | M)], None, r#""number""#),
    ("abspath", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("alltrue", &[("list", r#"["list","bool"]"#, 0)], None, r#""bool""#),
    ("anytrue", &[("list", r#"["list","bool"]"#, 0)], None, r#""bool""#),
    ("base64decode", &[("str", r#""string""#, M)], None, r#""string""#),
    ("base64encode", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("base64gunzip", &[("str", r#""string""#, M)], None, r#""string""#),
    ("base64gzip", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("base64sha256", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("base64sha512", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("basename", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("bcrypt", &[("str", r#""string""#, 0)], Some(("cost", r#""number""#, 0)), r#""string""#),
    ("ceil", &[("num", r#""number""#, 0)], None, r#""number""#),
    ("chomp", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("chunklist", &[("list", r#"["list","dynamic"]"#, M), ("size", r#""number""#, M)], None, r#"["list",["list","dynamic"]]"#),
    ("cidrcontains", &[("containing_prefix", r#""string""#, 0), ("contained_ip_or_prefix", r#""string""#, 0)], None, r#""bool""#),
    ("cidrhost", &[("prefix", r#""string""#, 0), ("hostnum", r#""number""#, 0)], None, r#""string""#),
    ("cidrnetmask", &[("prefix", r#""string""#, 0)], None, r#""string""#),
    ("cidrsubnet", &[("prefix", r#""string""#, 0), ("newbits", r#""number""#, 0), ("netnum", r#""number""#, 0)], None, r#""string""#),
    ("cidrsubnets", &[("prefix", r#""string""#, 0)], Some(("newbits", r#""number""#, 0)), r#"["list","string"]"#),
    ("coalesce", &[], Some(("vals", r#""dynamic""#, N | U | D)), r#""dynamic""#),
    ("coalescelist", &[], Some(("vals", r#""dynamic""#, N | U | D)), r#""dynamic""#),
    ("compact", &[("list", r#"["list","string"]"#, 0)], None, r#"["list","string"]"#),
    ("concat", &[], Some(("seqs", r#""dynamic""#, M)), r#""dynamic""#),
    ("contains", &[("list", r#""dynamic""#, 0), ("value", r#""dynamic""#, 0)], None, r#""dynamic""#),
    ("csvdecode", &[("str", r#""string""#, 0)], None, r#""dynamic""#),
    ("dirname", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("distinct", &[("list", r#"["list","dynamic"]"#, 0)], None, r#"["list","dynamic"]"#),
    ("element", &[("list", r#""dynamic""#, M), ("index", r#""number""#, 0)], None, r#""dynamic""#),
    ("endswith", &[("str", r#""string""#, 0), ("suffix", r#""string""#, 0)], None, r#""bool""#),
    ("ephemeralasnull", &[("value", r#""dynamic""#, N | U | D | M)], None, r#""dynamic""#),
    ("file", &[("path", r#""string""#, M)], None, r#""string""#),
    ("filebase64", &[("path", r#""string""#, M)], None, r#""string""#),
    ("filebase64sha256", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("filebase64sha512", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("fileexists", &[("path", r#""string""#, M)], None, r#""bool""#),
    ("filemd5", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("fileset", &[("path", r#""string""#, M), ("pattern", r#""string""#, M)], None, r#"["set","string"]"#),
    ("filesha1", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("filesha256", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("filesha512", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("flatten", &[("list", r#""dynamic""#, M)], None, r#""dynamic""#),
    ("floor", &[("num", r#""number""#, 0)], None, r#""number""#),
    ("format", &[("format", r#""string""#, 0)], Some(("args", r#""dynamic""#, N | U | D)), r#""string""#),
    ("formatdate", &[("format", r#""string""#, 0), ("time", r#""string""#, 0)], None, r#""string""#),
    ("formatlist", &[("format", r#""string""#, 0)], Some(("args", r#""dynamic""#, N | U | D)), r#"["list","string"]"#),
    ("indent", &[("spaces", r#""number""#, 0), ("str", r#""string""#, 0)], None, r#""string""#),
    ("index", &[("list", r#""dynamic""#, 0), ("value", r#""dynamic""#, 0)], None, r#""dynamic""#),
    ("issensitive", &[("value", r#""dynamic""#, N | U | D | M)], None, r#""bool""#),
    ("join", &[("separator", r#""string""#, 0)], Some(("lists", r#"["list","string"]"#, 0)), r#""string""#),
    ("jsondecode", &[("str", r#""string""#, 0)], None, r#""dynamic""#),
    ("jsonencode", &[("val", r#""dynamic""#, N | U | D)], None, r#""string""#),
    ("keys", &[("inputMap", r#""dynamic""#, U | M)], None, r#""dynamic""#),
    ("length", &[("value", r#""dynamic""#, U | D | M)], None, r#""number""#),
    ("log", &[("num", r#""number""#, 0), ("base", r#""number""#, 0)], None, r#""number""#),
    ("lookup", &[("inputMap", r#""dynamic""#, M), ("key", r#""string""#, M)], Some(("default", r#""dynamic""#, N | U | D | M)), r#""dynamic""#),
    ("lower", &[("str", r#""string""#, D)], None, r#""string""#),
    ("matchkeys", &[("values", r#"["list","dynamic"]"#, 0), ("keys", r#"["list","dynamic"]"#, 0), ("searchset", r#"["list","dynamic"]"#, 0)], None, r#"["list","dynamic"]"#),
    ("max", &[], Some(("numbers", r#""number""#, D)), r#""number""#),
    ("md5", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("merge", &[], Some(("maps", r#""dynamic""#, N | D | M)), r#""dynamic""#),
    ("min", &[], Some(("numbers", r#""number""#, D)), r#""number""#),
    ("nonsensitive", &[("value", r#""dynamic""#, N | U | D | M)], None, r#""dynamic""#),
    ("one", &[("list", r#""dynamic""#, 0)], None, r#""dynamic""#),
    ("parseint", &[("number", r#""dynamic""#, 0), ("base", r#""number""#, 0)], None, r#""dynamic""#),
    ("pathexpand", &[("path", r#""string""#, 0)], None, r#""string""#),
    ("plantimestamp", &[], None, r#""string""#),
    ("pow", &[("num", r#""number""#, 0), ("power", r#""number""#, 0)], None, r#""number""#),
    ("range", &[], Some(("params", r#""number""#, 0)), r#"["list","number"]"#),
    ("regex", &[("pattern", r#""string""#, 0), ("string", r#""string""#, 0)], None, r#""dynamic""#),
    ("regexall", &[("pattern", r#""string""#, 0), ("string", r#""string""#, 0)], None, r#"["list","dynamic"]"#),
    ("replace", &[("str", r#""string""#, 0), ("substr", r#""string""#, 0), ("replace", r#""string""#, 0)], None, r#""string""#),
    ("reverse", &[("list", r#""dynamic""#, M)], None, r#""dynamic""#),
    ("rsadecrypt", &[("ciphertext", r#""string""#, 0), ("privatekey", r#""string""#, 0)], None, r#""string""#),
    ("sensitive", &[("value", r#""dynamic""#, N | U | D | M)], None, r#""dynamic""#),
    ("setintersection", &[("first_set", r#"["set","dynamic"]"#, D)], Some(("other_sets", r#"["set","dynamic"]"#, D)), r#"["set","dynamic"]"#),
    ("setproduct", &[], Some(("sets", r#""dynamic""#, U | M)), r#""dynamic""#),
    ("setsubtract", &[("a", r#"["set","dynamic"]"#, D), ("b", r#"["set","dynamic"]"#, D)], None, r#"["set","dynamic"]"#),
    ("setunion", &[("first_set", r#"["set","dynamic"]"#, D)], Some(("other_sets", r#"["set","dynamic"]"#, D)), r#"["set","dynamic"]"#),
    ("sha1", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("sha256", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("sha512", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("signum", &[("num", r#""number""#, 0)], None, r#""number""#),
    ("slice", &[("list", r#""dynamic""#, M), ("start_index", r#""number""#, 0), ("end_index", r#""number""#, 0)], None, r#""dynamic""#),
    ("sort", &[("list", r#"["list","string"]"#, U)], None, r#"["list","string"]"#),
    ("split", &[("separator", r#""string""#, 0), ("str", r#""string""#, 0)], None, r#"["list","string"]"#),
    ("startswith", &[("str", r#""string""#, U), ("prefix", r#""string""#, 0)], None, r#""bool""#),
    ("strcontains", &[("str", r#""string""#, 0), ("substr", r#""string""#, 0)], None, r#""bool""#),
    ("strrev", &[("str", r#""string""#, D)], None, r#""string""#),
    ("substr", &[("str", r#""string""#, D), ("offset", r#""number""#, D), ("length", r#""number""#, D)], None, r#""string""#),
    ("sum", &[("list", r#""dynamic""#, 0)], None, r#""dynamic""#),
    ("templatefile", &[("path", r#""string""#, M), ("vars", r#""dynamic""#, 0)], None, r#""dynamic""#),
    ("templatestring", &[("data", r#""string""#, M), ("vars", r#""dynamic""#, M)], None, r#""dynamic""#),
    ("textdecodebase64", &[("source", r#""string""#, 0), ("encoding", r#""string""#, 0)], None, r#""string""#),
    ("textencodebase64", &[("string", r#""string""#, 0), ("encoding", r#""string""#, 0)], None, r#""string""#),
    ("timeadd", &[("timestamp", r#""string""#, 0), ("duration", r#""string""#, 0)], None, r#""string""#),
    ("timecmp", &[("timestamp_a", r#""string""#, 0), ("timestamp_b", r#""string""#, 0)], None, r#""number""#),
    ("timestamp", &[], None, r#""string""#),
    ("title", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("tobool", &[("v", r#""dynamic""#, N | D | M)], None, r#""bool""#),
    ("tolist", &[("v", r#""dynamic""#, N | D | M)], None, r#"["list","dynamic"]"#),
    ("tomap", &[("v", r#""dynamic""#, N | D | M)], None, r#"["map","dynamic"]"#),
    ("tonumber", &[("v", r#""dynamic""#, N | D | M)], None, r#""number""#),
    ("toset", &[("v", r#""dynamic""#, N | D | M)], None, r#"["set","dynamic"]"#),
    ("tostring", &[("v", r#""dynamic""#, N | D | M)], None, r#""string""#),
    ("transpose", &[("values", r#"["map",["list","string"]]"#, 0)], None, r#"["map",["list","string"]]"#),
    ("trim", &[("str", r#""string""#, 0), ("cutset", r#""string""#, 0)], None, r#""string""#),
    ("trimprefix", &[("str", r#""string""#, 0), ("prefix", r#""string""#, 0)], None, r#""string""#),
    ("trimspace", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("trimsuffix", &[("str", r#""string""#, 0), ("suffix", r#""string""#, 0)], None, r#""string""#),
    ("upper", &[("str", r#""string""#, D)], None, r#""string""#),
    ("urldecode", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("urlencode", &[("str", r#""string""#, 0)], None, r#""string""#),
    ("uuid", &[], None, r#""string""#),
    ("uuidv5", &[("namespace", r#""string""#, 0), ("name", r#""string""#, 0)], None, r#""string""#),
    ("values", &[("mapping", r#""dynamic""#, M)], None, r#""dynamic""#),
    ("yamldecode", &[("src", r#""string""#, 0)], None, r#""dynamic""#),
    ("yamlencode", &[("value", r#""dynamic""#, N | D)], None, r#""string""#),
    ("zipmap", &[("keys", r#"["list","string"]"#, M), ("values", r#""dynamic""#, M)], None, r#""dynamic""#),
];

pub(crate) struct Param {
    pub name: String,
    pub ty: Type,
    pub flags: u8,
}

impl Param {
    pub(crate) fn allows(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }
}

pub(crate) struct Spec {
    pub params: Vec<Param>,
    pub var: Option<Param>,
    /// The return type the metadata gives (`dynamic` where it depends on the arguments).
    pub ret: Type,
}

impl Spec {
    /// The parameter argument `i` is for.
    pub(crate) fn param(&self, i: usize) -> &Param {
        self.params
            .get(i)
            .or(self.var.as_ref())
            .expect("arity checked")
    }
}

/// The specification of the built-in function `name` (without `core::`).
pub(crate) fn spec(name: &str) -> Option<&'static Spec> {
    static SPECS_BY_NAME: OnceLock<HashMap<&'static str, Spec>> = OnceLock::new();
    let ty = |t: &str| {
        serde_json::from_str(t)
            .ok()
            .and_then(|j| Type::from_json(&j).ok())
            .unwrap_or(Type::Dynamic)
    };
    let param = |(name, t, flags): &ParamRow| Param {
        name: name.to_string(),
        ty: ty(t),
        flags: *flags,
    };
    SPECS_BY_NAME
        .get_or_init(|| {
            SPECS
                .iter()
                .map(|(name, params, var, ret)| {
                    let spec = Spec {
                        params: params.iter().map(param).collect(),
                        var: var.as_ref().map(param),
                        ret: ty(ret),
                    };
                    (*name, spec)
                })
                .collect()
        })
        .get(name)
}

/// Call the built-in function `name` (without `core::`) on evaluated `args`, as hclsyntax and
/// go-cty's `Function.Call` do. An error, when any argument carries a mark, is the generic
/// sensitive error: its text may quote a value derived from a secret.
pub(crate) fn call(name: &str, args: &[Value], env: &FnEnv) -> Result<Value> {
    let Some(spec) = spec(name) else {
        return Err(Unsupported(format!(
            "call to unknown function `{name}()` (not supported by oxid)"
        ))
        .into());
    };
    call_with(
        name,
        spec,
        args,
        |a| functions::return_type(name, a, &spec.ret),
        |a, ret| functions::implementation(name, a, ret, env),
    )
}

/// [`call`] for the function `name` of signature `spec`, whose return type for the
/// arguments is `ret` and whose implementation is `imp` (called on converted, unmarked,
/// known arguments with the return type).
pub(crate) fn call_with(
    name: &str,
    spec: &Spec,
    args: &[Value],
    ret: impl FnOnce(&[Value]) -> Result<Type>,
    imp: impl FnOnce(&[Value], &Type) -> Result<Value>,
) -> Result<Value> {
    if let Some(missing) = spec.params.get(args.len()) {
        let qual = if spec.var.is_some() { " at least" } else { "" };
        bail!(
            "Not enough function arguments: function {name:?} expects{qual} {} argument(s). \
             Missing value for {:?}.",
            spec.params.len(),
            missing.name
        );
    }
    if spec.var.is_none() && args.len() > spec.params.len() {
        bail!(
            "Too many function arguments: function {name:?} expects only {} argument(s).",
            spec.params.len()
        );
    }
    let marked = args.iter().any(Value::has_marks);
    apply(spec, args, ret, imp).map_err(|e| match marked {
        false => e,
        true => match e.downcast_ref::<Unsupported>() {
            Some(_) => Unsupported(SENSITIVE_ERROR.into()).into(),
            None => anyhow!(SENSITIVE_ERROR),
        },
    })
}

fn apply(
    spec: &Spec,
    args: &[Value],
    ret: impl FnOnce(&[Value]) -> Result<Type>,
    imp: impl FnOnce(&[Value], &Type) -> Result<Value>,
) -> Result<Value> {
    // hclsyntax: each argument converted to its parameter's type, marks kept where they are.
    let mut args = args
        .iter()
        .enumerate()
        .map(|(i, a)| {
            let p = spec.param(i);
            match p.ty {
                Type::Dynamic => Ok(a.clone()),
                _ => convert(a, &p.ty)
                    .map_err(|e| anyhow!("Invalid value for {:?} parameter: {e}.", p.name)),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    // go-cty: in order, a null refused where the parameter does not allow it, until an argument
    // of dynamic type that its parameter does not allow, which makes the result an unknown of
    // dynamic type; an argument whose parameter does not allow marks unmarked deeply, its marks
    // kept for the result; an unknown argument whose parameter does not allow unknowns makes
    // the result an unknown of the return type.
    let mut marks = Marks::NONE;
    let mut dynamic = false;
    let mut unknown = false;
    for (i, a) in args.iter_mut().enumerate() {
        let p = spec.param(i);
        if !p.allows(M) && a.has_marks() {
            let (v, m) = std::mem::replace(a, Value::null(Type::Dynamic)).unmark_deep();
            *a = v;
            marks = marks.union(m);
        }
        if !dynamic {
            if a.is_null() && !p.allows(N) {
                bail!(
                    "Invalid value for {:?} parameter: argument must not be null.",
                    p.name
                );
            }
            dynamic = is_dynamic(a) && !p.allows(D);
        }
        unknown |= !a.is_known() && !p.allows(U);
    }
    let ret = match dynamic {
        true => Type::Dynamic,
        false => ret(&args)?,
    };
    if dynamic || unknown {
        return Ok(Value::unknown(ret).mark(marks));
    }
    Ok(imp(&args, &ret)?.mark(marks))
}

/// Whether `v`'s type is `Dynamic` (only a null or unknown can be), without computing the type.
fn is_dynamic(v: &Value) -> bool {
    matches!(
        v.unmarked(),
        Value::Null(Type::Dynamic) | Value::Unknown(Type::Dynamic, _)
    )
}
