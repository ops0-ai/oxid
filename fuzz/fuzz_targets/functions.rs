//! Every built-in function on arbitrary arguments: the first byte picks the function, the rest
//! is its argument list in HCL (`"%-5s", "x"`), evaluated then passed to it.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::executor::eval::{eval, EvalContext};

// Every built-in but those that read files (`file*`, `templatefile`, `abspath`, `pathexpand`)
// or are slow by design (`bcrypt`'s cost).
#[rustfmt::skip]
const FUNCTIONS: &[&str] = &[
    "abs", "alltrue", "anytrue", "base64decode", "base64encode", "base64gunzip", "base64gzip",
    "base64sha256", "base64sha512", "basename", "ceil", "chomp", "chunklist", "cidrcontains",
    "cidrhost", "cidrnetmask", "cidrsubnet", "cidrsubnets", "coalesce", "coalescelist",
    "compact", "concat", "contains", "csvdecode", "dirname", "distinct", "element", "endswith",
    "ephemeralasnull", "flatten", "floor", "format", "formatdate", "formatlist", "indent",
    "index", "issensitive", "join", "jsondecode", "jsonencode", "keys", "length", "log",
    "lookup", "lower", "matchkeys", "max", "md5", "merge", "min", "nonsensitive", "one",
    "parseint", "plantimestamp", "pow", "range", "regex", "regexall", "replace", "reverse",
    "rsadecrypt", "sensitive", "setintersection", "setproduct", "setsubtract", "setunion",
    "sha1", "sha256", "sha512", "signum", "slice", "sort", "split", "startswith",
    "strcontains", "strrev", "substr", "sum", "templatestring", "textdecodebase64",
    "textencodebase64", "timeadd", "timecmp", "timestamp", "title", "tobool", "tolist",
    "tomap", "tonumber", "toset", "tostring", "transpose", "trim", "trimprefix", "trimspace",
    "trimsuffix", "upper", "urldecode", "urlencode", "uuid", "uuidv5", "values", "yamldecode",
    "yamlencode", "zipmap",
];

fuzz_target!(|data: &[u8]| {
    let Some((first, rest)) = data.split_first() else {
        return;
    };
    let Ok(args) = std::str::from_utf8(rest) else {
        return;
    };
    let name = FUNCTIONS[*first as usize % FUNCTIONS.len()];
    let Ok(expr) = oxid::hcl::parser::parse_expression_str(&format!("{name}({args})")) else {
        return;
    };
    let _ = eval(&expr, &EvalContext::plan_only(Default::default()));
});
