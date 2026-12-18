//! The cty value model (`src/cty/`). Expected values are OpenTofu 1.11.5's (`tofu console`), or
//! go-cty v1.17.0's own test examples where noted.

use std::collections::BTreeMap;

use oxid::cty::json::{self, UNKNOWN_SENTINEL};
use oxid::cty::number::Number;
use oxid::cty::typeexpr;
use oxid::cty::{convert, msgpack, unify, Marks, Path, Step, Type, Value};

fn s(x: &str) -> Value {
    Value::string(x)
}

fn n(text: &str) -> Value {
    Value::Number(Number::parse(text).unwrap())
}

fn int(i: i64) -> Value {
    Value::Number(Number::int(i))
}

fn obj(attrs: &[(&str, Value)]) -> Value {
    Value::object(
        attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

fn obj_ty(attrs: &[(&str, Type)]) -> Type {
    Type::object(
        attrs
            .iter()
            .map(|(k, t)| (k.to_string(), t.clone()))
            .collect(),
    )
}

fn list(elem: Type, items: Vec<Value>) -> Value {
    Value::list(elem, items).unwrap()
}

fn set(elem: Type, items: Vec<Value>) -> Value {
    Value::set(elem, items).unwrap()
}

fn num(v: &Value) -> &Number {
    match v.unmarked() {
        Value::Number(n) => n,
        other => panic!("not a number: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    num(v).text()
}

fn items(v: &Value) -> Vec<Value> {
    match v.unmarked() {
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => items.to_vec(),
        other => panic!("not a sequence: {other:?}"),
    }
}

fn unknown_string() -> Value {
    Value::unknown(Type::String)
}

/// `typeexpr::parse` with defaults that are literals.
fn constraint(ty: &str) -> typeexpr::TypeConstraint {
    typeexpr::parse(ty, &|e| Ok(literal(e))).unwrap()
}

/// A literal default (`"x"`, `{b = 1}`, `["d"]`) as HCL evaluates it.
fn literal(e: &hcl::Expression) -> Value {
    use hcl::Expression as E;
    match e {
        E::Null => Value::null(Type::Dynamic),
        E::Bool(b) => Value::Bool(*b),
        E::Number(x) => n(&x.to_string()),
        E::String(x) => s(x),
        E::Array(items) => Value::tuple(items.iter().map(literal).collect()),
        E::Object(attrs) => Value::object(
            attrs
                .iter()
                .map(|(k, v)| (k.to_string().trim_matches('"').to_string(), literal(v)))
                .collect(),
        ),
        other => panic!("not a literal: {other:?}"),
    }
}

/// A configuration value as HCL gives it: tuples and objects, numbers parsed.
fn hcl_value(j: serde_json::Value) -> Value {
    json::from_oxid_json(&j, &Type::Dynamic).unwrap()
}

// ─── Types ──────────────────────────────────────────────────────────────────

#[test]
fn test_type_friendly_names_follow_cty() {
    assert_eq!(Type::list(Type::String).friendly_name(), "list of string");
    assert_eq!(Type::map(Type::Dynamic).friendly_name(), "map of dynamic");
    assert_eq!(
        Type::map(Type::Dynamic).friendly_name_for_constraint(),
        "map of any single type"
    );
    assert_eq!(Type::Dynamic.friendly_name_for_constraint(), "any type");
    assert_eq!(obj_ty(&[("a", Type::Bool)]).friendly_name(), "object");
    assert_eq!(Type::tuple(vec![]).friendly_name(), "tuple");
}

#[test]
fn test_type_json_form_round_trips() {
    let mut attrs = BTreeMap::new();
    attrs.insert("a".to_string(), Type::list(Type::Number));
    attrs.insert("b".to_string(), Type::Dynamic);
    let ty = Type::object_with_optional(attrs, ["b".to_string()].into());
    let j = ty.to_json();
    assert_eq!(
        j,
        serde_json::json!(["object", {"a": ["list", "number"], "b": "dynamic"}, ["b"]])
    );
    assert_eq!(Type::from_json(&j).unwrap(), ty);
    let t = Type::tuple(vec![Type::set(Type::Bool), Type::map(Type::String)]);
    assert_eq!(Type::from_json(&t.to_json()).unwrap(), t);
    assert!(Type::from_json(&serde_json::json!(["list"])).is_err());
    assert!(Type::from_json(&serde_json::json!(["object", {}, ["x"]])).is_err());
}

#[test]
fn test_type_implied_by_schema_block() {
    let block = serde_json::json!({
        "attributes": [
            {"name": "id", "type": "string"},
            {"name": "tags", "type": ["map", "string"]},
            {"name": "rules", "type": ["list", ["object", {"p": "number"}]],
             "nested_type": {"nesting": 3, "attributes": [{"name": "p", "type": "number"}]}},
        ],
        "block_types": [
            {"type_name": "one", "nesting": 1, "block": {"attributes": [{"name": "x", "type": "bool"}]}},
            {"type_name": "many", "nesting": 2, "block": {"attributes": [{"name": "x", "type": "bool"}]}},
            {"type_name": "dyn", "nesting": 2, "block": {"attributes": [{"name": "v", "type": "dynamic"}]}},
            {"type_name": "s", "nesting": 3, "block": {"attributes": []}},
        ],
    });
    let x = obj_ty(&[("x", Type::Bool)]);
    assert_eq!(
        Type::implied_by_block(&block).unwrap(),
        obj_ty(&[
            ("id", Type::String),
            ("tags", Type::map(Type::String)),
            ("rules", Type::set(obj_ty(&[("p", Type::Number)]))),
            ("one", x.clone()),
            ("many", Type::list(x)),
            ("dyn", Type::Dynamic),
            ("s", Type::set(obj_ty(&[]))),
        ])
    );
}

// ─── Numbers ────────────────────────────────────────────────────────────────

#[test]
fn test_number_precision_of_quotients() {
    let third = num(&n("1")).div(num(&n("3"))).unwrap();
    assert_eq!(third.prec(), 512);
    assert_eq!(
        third.text(),
        "0.33333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333335"
    );
    // length(x) / 3: a 64-bit integer over a 512-bit literal, no refusal.
    let q = Number::int(2).div(num(&n("3"))).unwrap();
    assert_eq!(
        q.text(),
        "0.6666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666667"
    );
    let sqrt2 = Number::float(2f64.sqrt()).unwrap();
    assert_eq!(sqrt2.text(), "1.4142135623730951");
    assert_eq!(
        sqrt2.div(num(&n("3"))).unwrap().text(),
        "0.47140452079103171515820728624627615014712015787760416666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666666665"
    );
    let big = Number::big_int("1208925819614629174706175".parse().unwrap());
    assert_eq!(big.prec(), 80);
    assert_eq!(
        big.div(num(&n("3"))).unwrap().text(),
        "402975273204876391568725"
    );
}

#[test]
fn test_number_precision_of_sums_and_products() {
    let sqrt2 = Number::float(2f64.sqrt()).unwrap();
    assert_eq!(
        sqrt2.add(num(&n("1"))).unwrap().text(),
        "2.4142135623730951454746218587388284504413604736328125"
    );
    assert_eq!(
        sqrt2.add(num(&n("0.1"))).unwrap().text(),
        "1.5142135623730951454746218587388284504413604736328125"
    );
    // The exact product needs 106 bits: the precision rises to them.
    let sq = sqrt2.mul(&sqrt2).unwrap();
    assert_eq!(sq.prec(), 106);
    assert_eq!(sq.text(), "2.00000000000000027343234630647693");
    assert_eq!(Number::int(2).mul(num(&n("0.1"))).unwrap().text(), "0.2");
    assert_eq!(num(&n("0.1")).mul(num(&n("3"))).unwrap().text(), "0.3");
    let s = num(&n("0.1")).add(num(&n("0.2"))).unwrap();
    assert_eq!(s.sub(num(&n("0.3"))).unwrap().text(), "0");
    assert_eq!(num(&n("1.5")).mul(num(&n("3"))).unwrap().text(), "4.5");
    assert_eq!(
        num(&n("1e308")).mul(num(&n("10"))).unwrap().text(),
        format!("1{}", "0".repeat(309))
    );
    // Small integers never leave 64 bits... nor need to.
    assert_eq!(Number::int(41).add(&Number::int(1)).unwrap().text(), "42");
    assert_eq!(
        Number::int(i64::MAX).add(&Number::int(1)).unwrap().text(),
        "9223372036854775808"
    );
}

#[test]
fn test_number_signed_zero_and_infinity() {
    let zero = num(&n("0")).clone();
    let neg_zero = num(&n("-0")).clone();
    assert_eq!(neg_zero.text(), "-0");
    assert_eq!(zero, neg_zero);
    assert_eq!(Number::int(0).mul(&Number::int(-1)).unwrap().text(), "-0");
    assert_eq!(neg_zero.add(&zero).unwrap().text(), "0");
    assert_eq!(neg_zero.add(&neg_zero).unwrap().text(), "-0");
    assert_eq!(neg_zero.sub(&zero).unwrap().text(), "-0");
    assert_eq!(Number::int(1).sub(&Number::int(1)).unwrap().text(), "0");
    assert_eq!(zero.div(&Number::int(-5)).unwrap().text(), "-0");
    assert_eq!(neg_zero.mul(&neg_zero).unwrap().text(), "0");
    let inf = Number::int(1).div(&zero).unwrap();
    assert_eq!(inf.text(), "+Inf");
    assert_eq!(Number::int(-1).div(&zero).unwrap().text(), "-Inf");
    assert_eq!(inf.add(&inf).unwrap().text(), "+Inf");
    assert_eq!(inf.mul(&Number::int(-1)).unwrap().text(), "-Inf");
    assert_eq!(inf.neg().text(), "-Inf");
    let err = |r: anyhow::Result<Number>| r.unwrap_err().to_string();
    assert_eq!(err(inf.sub(&inf)), "can't subtract infinity from itself");
    assert_eq!(err(zero.mul(&inf)), "can't multiply zero by infinity");
    assert_eq!(
        err(inf.div(&inf)),
        "can't divide zero by zero or infinity by infinity"
    );
    assert_eq!(
        err(zero.div(&zero)),
        "can't divide zero by zero or infinity by infinity"
    );
    assert_eq!(
        err(Number::int(5).rem(&inf)),
        "can't use modulo with zero and infinity"
    );
}

#[test]
fn test_number_modulo() {
    let rem = |a: &str, b: &str| num(&n(a)).rem(num(&n(b))).unwrap().text();
    assert_eq!(rem("5", "-3"), "2");
    assert_eq!(rem("-5", "-3"), "-2");
    assert_eq!(rem("-5", "3"), "-2");
    assert_eq!(rem("5.5", "-2"), "1.5");
    assert_eq!(rem("-0", "3"), "-0");
    assert_eq!(rem("5", "0"), "5");
    assert_eq!(Number::int(7).rem(&Number::int(2)).unwrap().prec(), 64);
}

#[test]
fn test_number_parse_as_cty_parses_strings() {
    let p = |s: &str| Number::parse(s).map(|n| n.text());
    for (input, want) in [
        ("inf", "+Inf"),
        ("Inf", "+Inf"),
        ("+Inf", "+Inf"),
        ("-inf", "-Inf"),
        ("1p3", "8"),
        (".5", "0.5"),
        ("5.", "5"),
        ("00012", "12"),
        ("0.1e+5", "10000"),
        ("-0", "-0"),
        ("1e-7", "0.0000001"),
    ] {
        assert_eq!(p(input).as_deref(), Some(want), "{input}");
    }
    for bad in [
        "0x10", " 1", "1_0", "Infinity", "INF", "1e", "", "--1", "1e5p2", "+",
    ] {
        assert_eq!(p(bad), None, "{bad:?}");
    }
    assert_eq!(p("1e400"), Some(format!("1{}", "0".repeat(400))));
    assert_eq!(p("1e-400"), Some(format!("0.{}1", "0".repeat(399))));
    assert_eq!(Number::parse("1").unwrap().prec(), 512);
}

/// go-cty's own number examples: integers from functions are 64-bit, floats 53-bit, and text is
/// `Text('f', -1)` at the number's precision.
#[test]
fn test_number_text_of_go_cty_examples() {
    assert_eq!(Number::int(5).text(), "5");
    assert_eq!(Number::int(-5).text(), "-5");
    assert_eq!(Number::int(i64::MIN).text(), "-9223372036854775808");
    assert_eq!(Number::uint(u64::MAX).text(), "18446744073709551615");
    assert_eq!(Number::float(1.5).unwrap().text(), "1.5");
    assert_eq!(Number::float(0.1).unwrap().text(), "0.1");
    assert_eq!(
        Number::float(1e23).unwrap().text(),
        "100000000000000000000000"
    );
    // big.Float has no subnormals: the smallest float64 prints all 16 digits it has at 53 bits.
    assert_eq!(
        Number::float(5e-324).unwrap().text(),
        format!("0.{}4940656458412465", "0".repeat(323))
    );
    assert_eq!(Number::float(f64::NAN), None);
    assert_eq!(Number::int(5).prec(), 64);
    assert_eq!(Number::float(1.5).unwrap().prec(), 53);
    // The same value at two precisions is equal, and orders with infinities.
    assert_eq!(Number::float(0.5).unwrap(), Number::parse("0.5").unwrap());
    // cty compares non-integers by their text: `pow(10, -1) == 0.1` is true.
    assert_eq!(Number::float(0.1).unwrap(), Number::parse("0.1").unwrap());
    assert_ne!(
        Number::float(0.1).unwrap(),
        Number::parse("0.10000000000000001").unwrap()
    );
    let inf = Number::parse("inf").unwrap();
    assert!(Number::parse("-inf")
        .unwrap()
        .cmp_value(&Number::int(i64::MIN))
        .is_lt());
    assert!(Number::parse("1e400").unwrap().cmp_value(&inf).is_lt());
}

// ─── Values ─────────────────────────────────────────────────────────────────

#[test]
fn test_value_constructors_check_element_types() {
    assert!(Value::list(Type::String, vec![s("a"), int(1)]).is_err());
    assert!(Value::map(Type::Number, [("a".to_string(), s("x"))].into()).is_err());
    let l = list(Type::String, vec![s("a")]);
    assert_eq!(l.ty(), Type::list(Type::String));
    assert_eq!(list(Type::Number, vec![]).ty(), Type::list(Type::Number));
    assert_eq!(
        obj(&[("a", int(1)), ("b", Value::null(Type::Bool))]).ty(),
        obj_ty(&[("a", Type::Number), ("b", Type::Bool)])
    );
    // Strings are normal form C: "é" written decomposed is the composed one.
    assert_eq!(s("e\u{301}"), s("\u{e9}"));
    assert_eq!(
        items(&set(Type::String, vec![s("e\u{301}"), s("\u{e9}")])).len(),
        1
    );
}

#[test]
fn test_value_equality_as_cty_compares() {
    let eq = |a: &Value, b: &Value| a.equals(b);
    let u = unknown_string();
    let t = |items: Vec<Value>| Value::tuple(items);
    assert_eq!(eq(&int(1), &n("1.0")), Value::Bool(true));
    // Different types are not equal: a list against a tuple.
    assert_eq!(
        eq(&list(Type::Number, vec![int(1)]), &t(vec![int(1)])),
        Value::Bool(false)
    );
    // The first unknown or unequal pair decides.
    assert_eq!(
        eq(&t(vec![u.clone(), s("b")]), &t(vec![s("a"), s("c")])),
        Value::unknown(Type::Bool)
    );
    assert_eq!(
        eq(&t(vec![s("b"), u.clone()]), &t(vec![s("c"), s("a")])),
        Value::Bool(false)
    );
    let ul = list(Type::String, vec![u.clone()]);
    assert_eq!(
        eq(&ul, &list(Type::String, vec![s("c"), s("a")])),
        Value::Bool(false)
    );
    // Dynamic types: unknown unless the types can never conform.
    let ud = Value::unknown(Type::Dynamic);
    assert_eq!(
        eq(&t(vec![int(1), int(2)]), &t(vec![int(2), ud.clone()])),
        Value::unknown(Type::Bool)
    );
    assert_eq!(
        eq(&Value::null(Type::Dynamic), &u),
        Value::unknown(Type::Bool)
    );
    assert_eq!(
        eq(&s("a"), &Value::unknown(Type::Number)),
        Value::Bool(false)
    );
    assert_eq!(
        eq(&Value::null(Type::String), &Value::null(Type::Number)),
        Value::Bool(true)
    );
    // Sets: unknown as soon as either holds an unknown element.
    let us = set(Type::String, vec![u.clone()]);
    let known = set(Type::String, vec![s("c"), s("a")]);
    assert_eq!(eq(&us, &known), Value::unknown(Type::Bool));
    assert_eq!(
        eq(&known, &set(Type::String, vec![s("a"), s("c")])),
        Value::Bool(true)
    );
    // Marks anywhere on either side mark the result.
    let secret = list(Type::String, vec![s("a").mark(Marks::SENSITIVE)]);
    assert_eq!(
        eq(&secret, &list(Type::String, vec![s("a")])),
        Value::Bool(true).mark(Marks::SENSITIVE)
    );
    assert_eq!(
        eq(&secret, &t(vec![int(1)])),
        Value::Bool(false).mark(Marks::SENSITIVE)
    );
}

#[test]
fn test_value_length_of_sets_with_unknowns() {
    let u = unknown_string();
    let len = |v: &Value| v.length().unwrap();
    assert_eq!(
        len(&set(Type::String, vec![s("a"), u.clone()])),
        Value::unknown(Type::Number)
    );
    assert_eq!(text(&len(&set(Type::String, vec![u.clone()]))), "1");
    assert_eq!(
        text(&len(&list(Type::String, vec![u.clone(), s("a")]))),
        "2"
    );
    assert_eq!(
        text(&len(&Value::unknown(Type::tuple(vec![Type::Bool; 3])))),
        "3"
    );
    assert_eq!(
        len(&Value::unknown(Type::list(Type::Bool))),
        Value::unknown(Type::Number)
    );
    // Unknown elements never merge.
    assert_eq!(items(&set(Type::String, vec![u.clone(), u])).len(), 2);
}

#[test]
fn test_value_marks_by_path() {
    let secret = s("pw").mark(Marks::SENSITIVE);
    let v = obj(&[
        ("a", list(Type::String, vec![s("x"), secret.clone()])),
        ("b", s("plain")),
    ]);
    let paths = v.marked_paths();
    let p = Path(vec![Step::Attr("a".into()), Step::Index(1)]);
    assert_eq!(paths, vec![(p.clone(), Marks::SENSITIVE)]);
    assert_eq!(p.to_mark_text().unwrap(), "a[1]");
    let (bare, marks) = v.clone().unmark_deep();
    assert_eq!(marks, Marks::SENSITIVE);
    assert!(!bare.has_marks());
    assert_eq!(bare.mark_paths(&paths), v);
    // A set holds its elements' marks: a path into it marks the set.
    let tags = set(Type::String, vec![s("a"), secret]);
    assert_eq!(tags.marks(), Marks::SENSITIVE);
    assert!(items(&tags).iter().all(|e| !e.has_marks()));
    let (bare, _) = tags.clone().unmark_deep();
    let into = Path(vec![Step::Index(0)]);
    assert_eq!(bare.mark_paths(&[(into, Marks::SENSITIVE)]), tags);
    // A path that leads nowhere marks nothing.
    let nowhere = Path(vec![Step::Attr("zz".into())]);
    assert_eq!(
        obj(&[("a", int(1))]).mark_paths(&[(nowhere, Marks::SENSITIVE)]),
        obj(&[("a", int(1))])
    );
}

#[test]
fn test_value_access_carries_marks() {
    let m = Value::map(Type::String, [("k".to_string(), s("v"))].into()).unwrap();
    let marked = m.clone().mark(Marks::SENSITIVE);
    assert_eq!(
        marked.index(&s("k")).unwrap(),
        s("v").mark(Marks::SENSITIVE)
    );
    assert_eq!(
        m.index(&s("k").mark(Marks::SENSITIVE)).unwrap(),
        s("v").mark(Marks::SENSITIVE)
    );
    let l = list(Type::String, vec![s("a"), s("b").mark(Marks::SENSITIVE)]);
    assert_eq!(l.index(&int(0)).unwrap(), s("a"));
    assert_eq!(l.index(&int(1)).unwrap(), s("b").mark(Marks::SENSITIVE));
    assert!(l.index(&int(2)).is_err());
    assert_eq!(
        l.index(&Value::unknown(Type::Number)).unwrap(),
        Value::unknown(Type::String)
    );
    let o = Value::unknown(obj_ty(&[("id", Type::String)]));
    assert_eq!(o.get_attr("id").unwrap(), unknown_string());
    assert!(o.get_attr("nope").is_err());
}

// ─── Sets ───────────────────────────────────────────────────────────────────

#[test]
fn test_set_order_as_tofu_prints_sets() {
    let strs = |v: &Value| {
        items(v)
            .iter()
            .map(|e| match e {
                Value::String(s) => s.to_string(),
                Value::Number(n) => n.text(),
                Value::Bool(b) => b.to_string(),
                Value::Null(_) => "null".into(),
                Value::Unknown(..) => "?".into(),
                other => format!("{other:?}"),
            })
            .collect::<Vec<_>>()
    };
    let u = unknown_string();
    let v = set(
        Type::String,
        vec![s("b"), u.clone(), Value::null(Type::String), s("a")],
    );
    assert_eq!(strs(&v), ["a", "b", "?", "null"]);
    let v = set(
        Type::Number,
        vec![n("1e11"), n("1e10"), int(2), n("1.5"), int(-5), n("0.1")],
    );
    assert_eq!(
        strs(&v),
        ["-5", "0.1", "1.5", "2", "10000000000", "100000000000"]
    );
    assert_eq!(
        strs(&set(
            Type::Bool,
            vec![Value::Bool(true), Value::Bool(false)]
        )),
        ["false", "true"]
    );
    let nl = |xs: &[i64]| list(Type::Number, xs.iter().map(|x| int(*x)).collect());
    let v = set(
        Type::list(Type::Number),
        vec![nl(&[2]), nl(&[1, 3]), nl(&[]), nl(&[10])],
    );
    assert_eq!(items(&v), vec![nl(&[10]), nl(&[1, 3]), nl(&[2]), nl(&[])]);
    let o = |a: i64, b: &str| obj(&[("a", int(a)), ("b", s(b))]);
    let v = set(o(0, "").ty(), vec![o(1, "x"), o(1, "w"), o(0, "z")]);
    assert_eq!(items(&v), vec![o(0, "z"), o(1, "w"), o(1, "x")]);
    let m = |k: &str, x: i64| Value::map(Type::Number, [(k.to_string(), int(x))].into()).unwrap();
    let v = set(Type::map(Type::Number), vec![m("b", 1), m("a", 2)]);
    assert_eq!(items(&v), vec![m("a", 2), m("b", 1)]);
    // Duplicates by value: 1 and 1.0 are one element.
    assert_eq!(items(&set(Type::Number, vec![int(1), n("1.0")])).len(), 1);
}

/// go-cty's set hash text (`appendSetHashBytes`) orders sets of other than strings, numbers
/// and bools: numbers hash as `Text('g', 10)`, unknowns as `?`, nulls as `~`, so
/// `[-1.5;]` < `[1e+100;]` < `[?;]` < `[~;]`.
#[test]
fn test_set_order_follows_go_cty_hash_text() {
    let one = |v: Value| list(Type::Number, vec![v]);
    let lists = set(
        Type::list(Type::Number),
        vec![
            one(Value::null(Type::Number)),
            one(n("1e100")),
            one(Value::unknown(Type::Number)),
            one(n("-1.5")),
        ],
    );
    assert_eq!(
        items(&lists),
        vec![
            one(n("-1.5")),
            one(n("1e100")),
            one(Value::unknown(Type::Number)),
            one(Value::null(Type::Number)),
        ]
    );
    // `toset([[1e100], [10]])`: `<10;>` before `<1e+100;>`; and elements whose hash text is
    // the same (`<1;>` at ten digits) keep the order they were given in.
    let tup = |x: &str| Value::tuple(vec![n(x)]);
    let ty = tup("1").ty();
    assert_eq!(
        items(&set(ty.clone(), vec![tup("1e100"), tup("10")])),
        vec![tup("10"), tup("1e100")]
    );
    let given = vec![tup("1.00000000002"), tup("1.00000000001"), tup("1")];
    assert_eq!(items(&set(ty, given.clone())), given);
    // Tuples and objects hash as `<..>`, maps as `{"key":value;}`, keys quoted as Go quotes.
    let o = |a: &str| obj(&[("a", s(a))]);
    assert_eq!(
        items(&set(o("").ty(), vec![o("b\n"), o("b")])),
        vec![o("b"), o("b\n")]
    );
}

// ─── Conversion ─────────────────────────────────────────────────────────────

/// go-cty's `convert` examples (`public_test.go`), as far as OpenTofu shows them.
#[test]
fn test_convert_primitives() {
    let c = |v: Value, t: Type| convert(&v, &t);
    assert_eq!(c(s("12"), Type::Number).unwrap(), n("12"));
    assert_eq!(c(s("1.5"), Type::Number).unwrap(), n("1.5"));
    assert_eq!(
        c(s("hello"), Type::Number).unwrap_err().to_string(),
        "a number is required"
    );
    assert_eq!(c(int(12), Type::String).unwrap(), s("12"));
    assert_eq!(
        c(Value::Number(Number::float(1.5).unwrap()), Type::String).unwrap(),
        s("1.5")
    );
    assert_eq!(
        c(n("1e20"), Type::String).unwrap(),
        s("100000000000000000000")
    );
    assert_eq!(c(Value::Bool(true), Type::String).unwrap(), s("true"));
    for (from, to) in [("true", true), ("1", true), ("false", false), ("0", false)] {
        assert_eq!(c(s(from), Type::Bool).unwrap(), Value::Bool(to));
    }
    assert_eq!(
        c(s("True"), Type::Bool).unwrap_err().to_string(),
        "a bool is required; to convert from string, use lowercase \"true\""
    );
    assert_eq!(
        c(s("yes"), Type::Bool).unwrap_err().to_string(),
        "a bool is required"
    );
    assert_eq!(
        c(int(1), Type::Bool).unwrap_err().to_string(),
        "bool required, but have number"
    );
    // Anything converts to dynamic unchanged; null and unknown take the wanted type.
    assert_eq!(c(int(1), Type::Dynamic).unwrap(), int(1));
    assert_eq!(
        c(Value::null(Type::Dynamic), Type::String).unwrap(),
        Value::null(Type::String)
    );
    assert_eq!(
        c(Value::unknown(Type::Dynamic), Type::Number).unwrap(),
        Value::unknown(Type::Number)
    );
    assert_eq!(
        c(
            Value::unknown(Type::list(Type::Dynamic)),
            Type::list(Type::String)
        )
        .unwrap(),
        Value::unknown(Type::list(Type::String))
    );
}

#[test]
fn test_convert_collections_and_structures() {
    let c = |v: Value, t: Type| convert(&v, &t);
    let tup = Value::tuple(vec![int(1), Value::Bool(true)]);
    assert_eq!(
        c(tup.clone(), Type::list(Type::String)).unwrap(),
        list(Type::String, vec![s("1"), s("true")])
    );
    // list(any) finds the elements' common type, if there is one.
    let mixed = Value::tuple(vec![int(1), s("a")]);
    assert_eq!(
        c(mixed, Type::list(Type::Dynamic)).unwrap(),
        list(Type::String, vec![s("1"), s("a")])
    );
    assert_eq!(
        c(tup, Type::list(Type::Dynamic)).unwrap_err().to_string(),
        "all list elements must have the same type"
    );
    assert_eq!(
        c(Value::tuple(vec![]), Type::list(Type::Dynamic)).unwrap(),
        list(Type::Dynamic, vec![])
    );
    assert_eq!(
        c(
            Value::tuple(vec![Value::null(Type::Dynamic)]),
            Type::list(Type::Dynamic)
        )
        .unwrap(),
        list(Type::Dynamic, vec![Value::null(Type::Dynamic)])
    );
    let objs = Value::tuple(vec![obj(&[("a", int(1))]), obj(&[("b", int(1))])]);
    let m = |k: &str| Value::map(Type::Number, [(k.to_string(), int(1))].into()).unwrap();
    assert_eq!(
        c(objs, Type::list(Type::Dynamic)).unwrap(),
        list(Type::map(Type::Number), vec![m("a"), m("b")])
    );
    // A list to a set: duplicates go, element marks move to the set.
    let l = list(
        Type::String,
        vec![s("b"), s("a").mark(Marks::SENSITIVE), s("b")],
    );
    let st = c(l, Type::set(Type::String)).unwrap();
    assert_eq!(
        st,
        set(Type::String, vec![s("a"), s("b")]).mark(Marks::SENSITIVE)
    );
    // A set with unknowns has no order yet: as a list it is unknown.
    let us = set(Type::String, vec![s("b"), unknown_string()]);
    assert_eq!(
        c(us, Type::list(Type::String)).unwrap(),
        Value::unknown(Type::list(Type::String))
    );
    // Objects: extra attributes dropped, optional ones null, maps to objects.
    let mut attrs = BTreeMap::new();
    attrs.insert("a".to_string(), Type::Number);
    attrs.insert("b".to_string(), Type::String);
    let want = Type::object_with_optional(attrs, ["b".to_string()].into());
    assert_eq!(
        c(obj(&[("a", s("1")), ("z", int(1))]), want.clone()).unwrap(),
        obj(&[("a", int(1)), ("b", Value::null(Type::String))])
    );
    let map = Value::map(
        Type::String,
        [("a".to_string(), s("1")), ("x".to_string(), s("y"))].into(),
    )
    .unwrap();
    assert_eq!(
        c(map, want).unwrap(),
        obj(&[("a", int(1)), ("b", Value::null(Type::String))])
    );
    let short = Value::map(Type::String, [("a".to_string(), s("1"))].into()).unwrap();
    assert_eq!(
        c(short, obj_ty(&[("a", Type::Number), ("c", Type::Number)]))
            .unwrap_err()
            .to_string(),
        "map has no element for required attribute \"c\""
    );
    // Element marks stay where they were.
    let v = obj(&[("a", s("1").mark(Marks::SENSITIVE))]);
    assert_eq!(
        c(v, obj_ty(&[("a", Type::Number)])).unwrap(),
        obj(&[("a", int(1).mark(Marks::SENSITIVE))])
    );
    // A value error names where it failed.
    let err = c(Value::tuple(vec![s("1"), s("x")]), Type::list(Type::Number)).unwrap_err();
    assert_eq!(err.to_string(), "a number is required");
    assert_eq!(err.path, Path(vec![Step::Index(1)]));
}

/// The type errors OpenTofu prints for a variable (`tofu console`, 1.11.5).
#[test]
fn test_convert_mismatch_messages_match_tofu() {
    let msg = |v: Value, t: Type| convert(&v, &t).unwrap_err().to_string();
    let tup = |items: Vec<Value>| Value::tuple(items);
    let on = obj_ty(&[("a", Type::Number)]);
    assert_eq!(
        msg(obj(&[("a", tup(vec![int(1)]))]), on.clone()),
        "attribute \"a\": number required, but have tuple"
    );
    assert_eq!(msg(obj(&[]), on.clone()), "attribute \"a\" is required");
    let abc = obj_ty(&[("a", Type::Number), ("b", Type::String), ("c", Type::Bool)]);
    assert_eq!(
        msg(obj(&[]), abc),
        "attributes \"a\", \"b\", and \"c\" are required"
    );
    let ab = obj_ty(&[("a", Type::Number), ("b", Type::String)]);
    assert_eq!(
        msg(obj(&[]), ab.clone()),
        "attributes \"a\" and \"b\" are required"
    );
    // Missing attributes are reported before attributes that do not convert.
    assert_eq!(
        msg(obj(&[("b", tup(vec![int(2)]))]), ab),
        "attribute \"a\" is required"
    );
    assert_eq!(
        msg(tup(vec![int(1)]), on.clone()),
        "object required, but have tuple"
    );
    assert_eq!(msg(s("x"), on.clone()), "object required, but have string");
    assert_eq!(
        msg(list(Type::Number, vec![int(1)]), on.clone()),
        "object required"
    );
    assert_eq!(msg(set(Type::Number, vec![int(1)]), on), "object required");
    let t1 = Type::tuple(vec![Type::String]);
    assert_eq!(msg(tup(vec![s("a"), s("b")]), t1.clone()), "tuple required");
    assert_eq!(msg(obj(&[("a", int(1))]), t1.clone()), "tuple required");
    assert_eq!(
        msg(list(Type::String, vec![s("a")]), t1.clone()),
        "tuple required"
    );
    assert_eq!(msg(s("x"), t1), "tuple required, but have string");
    let lo = Type::list(obj_ty(&[("port", Type::Number)]));
    assert_eq!(
        msg(s("x"), lo.clone()),
        "list of object required, but have string"
    );
    assert_eq!(
        msg(obj(&[("a", int(1))]), lo.clone()),
        "list of object required"
    );
    assert_eq!(
        msg(tup(vec![tup(vec![int(1)])]), lo.clone()),
        "element 0: object required, but have tuple"
    );
    assert_eq!(
        msg(tup(vec![obj(&[("port", tup(vec![int(1)]))])]), lo.clone()),
        "element 0: attribute \"port\": number required, but have tuple"
    );
    assert_eq!(
        msg(tup(vec![obj(&[]), obj(&[])]), lo),
        "element 0: attribute \"port\" is required"
    );
    let ms = Type::map(Type::String);
    assert_eq!(
        msg(obj(&[("a", tup(vec![int(1)]))]), ms.clone()),
        "element \"a\": string required, but have tuple"
    );
    assert_eq!(msg(tup(vec![int(1)]), ms.clone()), "map of string required");
    assert_eq!(
        msg(list(Type::String, vec![s("a")]), ms),
        "map of string required"
    );
    assert_eq!(
        msg(
            list(Type::list(Type::Number), vec![]),
            Type::list(Type::String)
        ),
        "incorrect list element type: string required, but have list of number"
    );
    assert_eq!(
        msg(
            Value::map(Type::String, BTreeMap::new()).unwrap(),
            Type::list(Type::String)
        ),
        "list of string required"
    );
    assert_eq!(
        msg(list(Type::Number, vec![]), Type::String),
        "string required, but have list of number"
    );
    assert_eq!(
        msg(set(Type::Number, vec![]), Type::Number),
        "number required, but have set of number"
    );
    assert_eq!(
        msg(Value::Bool(true), Type::list(Type::String)),
        "list of string required, but have bool"
    );
    assert_eq!(
        msg(
            obj(&[("a", int(1)), ("b", Value::Bool(true))]),
            Type::map(Type::Dynamic)
        ),
        "all map elements must have the same type"
    );
    assert_eq!(
        msg(tup(vec![int(1), tup(vec![])]), Type::set(Type::Dynamic)),
        "all set elements must have the same type"
    );
}

// ─── Unification ────────────────────────────────────────────────────────────

/// go-cty's `unify_test.go` cases and `tofu console` conditionals (`type(true ? a : b)`).
#[test]
fn test_unify() {
    let u = |ts: &[Type]| unify(ts);
    let (str, num, b, dy) = (Type::String, Type::Number, Type::Bool, Type::Dynamic);
    assert_eq!(u(&[num.clone(), num.clone()]), Some(num.clone()));
    assert_eq!(u(&[num.clone(), str.clone()]), Some(str.clone()));
    assert_eq!(u(&[str.clone(), num.clone()]), Some(str.clone()));
    assert_eq!(u(&[b.clone(), str.clone()]), Some(str.clone()));
    assert_eq!(u(&[num.clone(), b.clone()]), None);
    assert_eq!(u(&[dy.clone(), str.clone()]), Some(str.clone()));
    assert_eq!(u(&[]), None);
    let l = Type::list;
    assert_eq!(u(&[l(str.clone()), l(num.clone())]), Some(l(str.clone())));
    assert_eq!(u(&[l(dy.clone()), l(str.clone())]), Some(l(str.clone())));
    assert_eq!(u(&[l(str.clone()), dy.clone()]), Some(dy.clone()));
    let t = Type::tuple;
    assert_eq!(
        u(&[t(vec![str.clone()]), t(vec![num.clone()])]),
        Some(t(vec![str.clone()]))
    );
    assert_eq!(
        u(&[t(vec![str.clone()]), t(vec![num.clone(), num.clone()])]),
        Some(l(str.clone()))
    );
    assert_eq!(u(&[t(vec![]), t(vec![str.clone()])]), Some(l(str.clone())));
    assert_eq!(
        u(&[t(vec![num.clone()]), l(str.clone())]),
        Some(l(str.clone()))
    );
    assert_eq!(
        u(&[obj_ty(&[("a", str.clone())]), obj_ty(&[("a", num.clone())])]),
        Some(obj_ty(&[("a", str.clone())]))
    );
    assert_eq!(
        u(&[obj_ty(&[("a", num.clone())]), obj_ty(&[("b", str.clone())])]),
        Some(Type::map(str.clone()))
    );
    assert_eq!(
        u(&[obj_ty(&[("a", num.clone())]), Type::map(str.clone())]),
        Some(Type::map(str.clone()))
    );
    assert_eq!(
        u(&[t(vec![num.clone()]), obj_ty(&[("a", num.clone())])]),
        None
    );
    assert_eq!(u(&[Type::map(num.clone()), l(num.clone())]), None);
    // `true ? [1] : toset(["x"])` is a set of strings; `tolist([1])` against `toset(["x"])` a list of numbers.
    assert_eq!(
        u(&[t(vec![num.clone()]), Type::set(str.clone())]),
        Some(Type::set(str.clone()))
    );
    assert_eq!(
        u(&[l(num.clone()), Type::set(str.clone())]),
        Some(l(num.clone()))
    );
    // `true ? [[1]] : [["a", "b"]]` and `true ? [{a=1}] : [{a="x", b=1}]`.
    assert_eq!(
        u(&[
            t(vec![t(vec![num.clone()])]),
            t(vec![t(vec![str.clone(), str.clone()])])
        ]),
        Some(t(vec![l(str.clone())]))
    );
    assert_eq!(
        u(&[
            t(vec![obj_ty(&[("a", num.clone())])]),
            t(vec![obj_ty(&[("a", str.clone()), ("b", num.clone())])])
        ]),
        Some(t(vec![Type::map(str.clone())]))
    );
    // `true ? {a=1, b=[]} : {a=1, b=["x"]}`.
    assert_eq!(
        u(&[
            obj_ty(&[("a", num.clone()), ("b", t(vec![]))]),
            obj_ty(&[("a", num.clone()), ("b", t(vec![str.clone()]))])
        ]),
        Some(obj_ty(&[("a", num), ("b", l(str))]))
    );
}

// ─── Type constraints ───────────────────────────────────────────────────────

/// Typed variables as OpenTofu converts them (`tofu console` with a module input).
#[test]
fn test_type_constraints_apply_defaults_then_convert() {
    let conv = |ty: &str, v: serde_json::Value| constraint(ty).convert(&hcl_value(v)).unwrap();
    assert_eq!(
        conv(
            r#"object({i=optional(object({a=optional(string,"x"), b=number}), {b=1})})"#,
            serde_json::json!({})
        ),
        obj(&[("i", obj(&[("a", s("x")), ("b", int(1))]))])
    );
    assert_eq!(
        conv(
            r#"object({i=optional(object({a=optional(string,"x")}), {})})"#,
            serde_json::json!({"i": {}})
        ),
        obj(&[("i", obj(&[("a", s("x"))]))])
    );
    let ab = |a: &str| obj(&[("a", s(a)), ("b", int(2))]);
    assert_eq!(
        conv(
            r#"list(object({a=optional(string,"x"), b=optional(number, 2)}))"#,
            serde_json::json!([{"a": "y"}, {}])
        ),
        list(ab("x").ty(), vec![ab("y"), ab("x")])
    );
    let a = |x: &str| obj(&[("a", s(x))]);
    assert_eq!(
        conv(
            r#"map(object({a=optional(string,"x")}))"#,
            serde_json::json!({"k": {}, "j": {"a": null}})
        ),
        Value::map(
            a("x").ty(),
            [("j".to_string(), a("x")), ("k".to_string(), a("x"))].into()
        )
        .unwrap()
    );
    assert_eq!(
        conv(
            r#"set(object({a=optional(string,"x")}))"#,
            serde_json::json!([{}, {"a": "x"}])
        ),
        set(a("x").ty(), vec![a("x")])
    );
    assert_eq!(
        conv(
            r#"tuple([object({a=optional(string,"x")}), string])"#,
            serde_json::json!([{}, "q"])
        ),
        Value::tuple(vec![a("x"), s("q")])
    );
    assert_eq!(
        conv(r#"object({a=optional(number,"5")})"#, serde_json::json!({})),
        obj(&[("a", int(5))])
    );
    assert_eq!(
        conv(
            r#"object({a=optional(list(string), ["d"])})"#,
            serde_json::json!({"a": null})
        ),
        obj(&[("a", list(Type::String, vec![s("d")]))])
    );
    assert_eq!(
        conv("list(number)", serde_json::json!([1, "2"])),
        list(Type::Number, vec![int(1), int(2)])
    );
    assert_eq!(
        conv("list", serde_json::json!(["a"])),
        list(Type::String, vec![s("a")])
    );
    assert_eq!(conv("any", serde_json::json!(1)), int(1));
    // A null value is left null, of the type.
    assert_eq!(
        constraint("list(string)")
            .convert(&Value::null(Type::Dynamic))
            .unwrap(),
        Value::null(Type::list(Type::String))
    );
    let bad = typeexpr::parse(r#"object({a=optional(number,"z")})"#, &|_| Ok(s("z")));
    assert!(bad
        .unwrap_err()
        .to_string()
        .contains("a number is required"));
    assert!(typeexpr::parse("optional(string)", &|_| Ok(s("z"))).is_err());
    assert!(typeexpr::parse("list(strin)", &|_| Ok(s("z"))).is_err());
}

// ─── JSON ───────────────────────────────────────────────────────────────────

/// go-cty's `json` examples (`marshal_test.go`, `value_test.go`).
#[test]
fn test_json_encode_as_go_cty() {
    let enc = |v: &Value, t: &Type| json::encode(v, t).unwrap();
    assert_eq!(enc(&s("hello"), &Type::String), r#""hello""#);
    assert_eq!(enc(&int(5), &Type::Number), "5");
    assert_eq!(
        enc(&Value::Number(Number::float(1.5).unwrap()), &Type::Number),
        "1.5"
    );
    assert_eq!(enc(&n("-0"), &Type::Number), "-0");
    assert_eq!(enc(&Value::Bool(true), &Type::Bool), "true");
    assert_eq!(enc(&Value::null(Type::String), &Type::String), "null");
    assert_eq!(
        enc(
            &list(Type::String, vec![s("a"), s("b")]),
            &Type::list(Type::String)
        ),
        r#"["a","b"]"#
    );
    assert_eq!(
        enc(&s("hello"), &Type::Dynamic),
        r#"{"value":"hello","type":"string"}"#
    );
    assert_eq!(enc(&obj(&[]), &obj_ty(&[])), "{}");
    assert_eq!(
        enc(&s("<a>&\u{2028}"), &Type::String),
        r#""\u003ca\u003e\u0026\u2028""#
    );
    let o = obj(&[("b", int(1)), ("a", list(Type::Number, vec![n("1e30")]))]);
    assert_eq!(
        enc(&o, &o.ty()),
        r#"{"a":[1000000000000000000000000000000],"b":1}"#
    );
    // Converted to the type first.
    assert_eq!(
        enc(&Value::tuple(vec![int(1)]), &Type::list(Type::String)),
        r#"["1"]"#
    );
    let err = |v: &Value, t: &Type| json::encode(v, t).unwrap_err().to_string();
    assert_eq!(err(&unknown_string(), &Type::String), "value is not known");
    assert_eq!(
        err(&s("x").mark(Marks::SENSITIVE), &Type::String),
        "value has marks, so it cannot be serialized as JSON"
    );
    let inf = Value::Number(Number::parse("inf").unwrap());
    assert_eq!(
        err(&inf, &Type::Number),
        "cannot serialize infinity as JSON"
    );
}

#[test]
fn test_json_decode_keeps_digits_and_types() {
    let v = json::decode("0.1", &Type::Number).unwrap();
    assert_eq!(num(&v).prec(), 512);
    assert_eq!(
        text(&json::decode("123456789012345678901234567890", &Type::Number).unwrap()),
        "123456789012345678901234567890"
    );
    assert_eq!(json::decode(r#""12""#, &Type::Number).unwrap(), int(12));
    assert_eq!(json::decode("1.0", &Type::String).unwrap(), s("1.0"));
    assert_eq!(
        json::decode(r#""1""#, &Type::Bool).unwrap(),
        Value::Bool(true)
    );
    let ty = obj_ty(&[("a", Type::String), ("b", Type::set(Type::Number))]);
    assert_eq!(
        json::decode(r#"{"b":[2,1,2]}"#, &ty).unwrap(),
        obj(&[
            ("a", Value::null(Type::String)),
            ("b", set(Type::Number, vec![int(1), int(2)]))
        ])
    );
    assert_eq!(
        json::decode(r#"{"c":1}"#, &ty).unwrap_err().to_string(),
        "unsupported attribute \"c\""
    );
    assert_eq!(
        json::decode(r#"[1,2]"#, &Type::tuple(vec![Type::Number]))
            .unwrap_err()
            .to_string(),
        "too many tuple elements (need 1)"
    );
    assert_eq!(
        json::decode(
            r#"{"value":["a"],"type":["list","string"]}"#,
            &Type::Dynamic
        )
        .unwrap(),
        list(Type::String, vec![s("a")])
    );
    assert_eq!(
        json::decode("null", &Type::Dynamic).unwrap(),
        Value::null(Type::Dynamic)
    );
    // A list of dynamic elements is of the elements' type, as cty's ListVal infers it.
    let dl = json::decode(
        r#"[{"value":"a","type":"string"}]"#,
        &Type::list(Type::Dynamic),
    )
    .unwrap();
    assert_eq!(dl, list(Type::String, vec![s("a")]));
    assert_eq!(
        json::decode(r#""\ud83d\ude00\ud800x""#, &Type::String).unwrap(),
        s("\u{1f600}\u{fffd}x")
    );
    for bad in [
        "01",
        "1.",
        "[1,]",
        "{\"a\" 1}",
        "\"\t\"",
        "1 2",
        "nul",
        "+1",
        "",
        r#""\u+123""#,
    ] {
        assert!(json::implied_type(bad).is_err(), "{bad}");
    }
    // The typed decode reads the first value only, as Go's stream decoder does.
    for bad in [
        "1.",
        "[1,]",
        "{\"a\" 1}",
        "\"\t\"",
        "nul",
        "+1",
        "",
        r#""\u+123""#,
    ] {
        assert!(json::decode(bad, &Type::Number).is_err(), "{bad}");
    }
}

#[test]
fn test_json_implied_type() {
    assert_eq!(
        json::implied_type(r#"{"a":[1,"x",null],"b":{},"c":true}"#).unwrap(),
        obj_ty(&[
            (
                "a",
                Type::tuple(vec![Type::Number, Type::String, Type::Dynamic])
            ),
            ("b", obj_ty(&[])),
            ("c", Type::Bool)
        ])
    );
    assert_eq!(json::implied_type("[]").unwrap(), Type::tuple(vec![]));
    assert_eq!(json::implied_type("null").unwrap(), Type::Dynamic);
}

/// Design 0003, 7.2: the JSON oxid keeps in plans and journals.
#[test]
fn test_oxid_json_boundary() {
    let ty = obj_ty(&[
        ("n", Type::Number),
        ("id", Type::String),
        ("d", Type::Dynamic),
    ]);
    let third = Value::Number(Number::int(1).div(&Number::parse("3").unwrap()).unwrap());
    let v = obj(&[
        ("n", third.clone()),
        ("id", unknown_string().mark(Marks::SENSITIVE)),
        ("d", obj(&[("x", int(1))])),
    ]);
    let (j, marks) = json::to_oxid_json(&v, &ty).unwrap();
    assert_eq!(j["n"], serde_json::Value::String(text(&third)));
    assert_eq!(j["id"], UNKNOWN_SENTINEL);
    // A dynamic value is written with its type (design 0002, 4.8).
    assert_eq!(
        j["d"],
        serde_json::json!({json::TYPED_KEY: [["object", {"x": "number"}], {"x": 1}]})
    );
    assert_eq!(marks, vec![Path(vec![Step::Attr("id".into())])]);
    let back = json::from_oxid_json(&j, &ty).unwrap();
    assert_eq!(
        back,
        obj(&[
            ("n", third.clone()),
            ("id", unknown_string()),
            ("d", obj(&[("x", int(1))]))
        ])
    );
    let paths: Vec<_> = marks.into_iter().map(|p| (p, Marks::SENSITIVE)).collect();
    assert_eq!(back.mark_paths(&paths), v);
    // A number JSON writes the same is a JSON number; read back it is 512-bit.
    let f = Value::Number(Number::float(0.1).unwrap());
    let (j, _) = json::to_oxid_json(&f, &Type::Number).unwrap();
    assert_eq!(j, serde_json::json!(0.1));
    assert_eq!(json::from_oxid_json(&j, &Type::Number).unwrap(), n("0.1"));
    let (j, _) = json::to_oxid_json(&n("-0"), &Type::Number).unwrap();
    assert_eq!(
        text(&json::from_oxid_json(&j, &Type::Number).unwrap()),
        "-0"
    );
    let (j, _) = json::to_oxid_json(&n("18446744073709551615"), &Type::Number).unwrap();
    assert_eq!(j, serde_json::json!(18446744073709551615u64));
    // Where the type is dynamic such a number is written with its type, and reads back.
    let (j, _) = json::to_oxid_json(&third, &Type::Dynamic).unwrap();
    assert_eq!(j[json::TYPED_KEY][0], serde_json::json!("number"));
    assert_eq!(json::from_oxid_json(&j, &Type::Dynamic).unwrap(), third);
    // Where the type is dynamic an unknown is of no known type.
    assert_eq!(
        json::from_oxid_json(&serde_json::json!({"x": UNKNOWN_SENTINEL}), &Type::Dynamic).unwrap(),
        obj(&[("x", Value::unknown(Type::Dynamic))])
    );
    assert!(json::to_oxid_json(&s(UNKNOWN_SENTINEL), &Type::String).is_err());
}

// ─── msgpack ────────────────────────────────────────────────────────────────

/// go-cty's msgpack round trips (`roundtrip_test.go`) and the bytes it writes.
#[test]
fn test_msgpack_as_go_cty() {
    let rt = |v: Value, t: Type| {
        let bytes = msgpack::encode(&v, &t).unwrap();
        assert_eq!(msgpack::decode(&bytes, &t).unwrap(), v, "{v:?}");
        bytes
    };
    assert_eq!(rt(int(5), Type::Number), [0x05]);
    assert_eq!(rt(int(-1), Type::Number), [0xff]);
    rt(int(i64::MAX), Type::Number);
    rt(int(i64::MIN), Type::Number);
    assert_eq!(
        rt(Value::Number(Number::float(1.5).unwrap()), Type::Number)[0],
        0xcb
    );
    // Past an int64 and a float64: the decimal text.
    let big = rt(n("18446744073709551617"), Type::Number);
    assert_eq!(&big[1..], b"18446744073709551617");
    rt(Value::Number(Number::parse("inf").unwrap()), Type::Number);
    rt(Value::Number(Number::parse("-inf").unwrap()), Type::Number);
    assert_eq!(rt(unknown_string(), Type::String), [0xd4, 0, 0]);
    assert_eq!(rt(Value::null(Type::String), Type::String), [0xc0]);
    rt(s("hello"), Type::String);
    rt(
        set(Type::String, vec![s("b"), s("a")]),
        Type::set(Type::String),
    );
    rt(
        Value::map(Type::Bool, [("x".to_string(), Value::Bool(true))].into()).unwrap(),
        Type::map(Type::Bool),
    );
    rt(
        Value::tuple(vec![int(1), s("a")]),
        Type::tuple(vec![Type::Number, Type::String]),
    );
    rt(
        obj(&[("a", int(1)), ("b", unknown_string())]),
        obj_ty(&[("a", Type::Number), ("b", Type::String)]),
    );
    // A dynamic position holds [type JSON, value].
    let d = rt(list(Type::String, vec![s("a")]), Type::Dynamic);
    assert_eq!(&d[..3], &[0x92, 0xc4, 0x11]);
    assert_eq!(&d[3..20], br#"["list","string"]"#);
    assert_eq!(
        msgpack::decode(&[0xc0], &Type::Dynamic).unwrap(),
        Value::null(Type::Dynamic)
    );
    assert_eq!(
        msgpack::decode(&[0xd4, 0, 0], &Type::Dynamic).unwrap(),
        Value::unknown(Type::Dynamic)
    );
    // Converted to the type first; marks refused.
    let bytes = msgpack::encode(&Value::tuple(vec![int(1)]), &Type::list(Type::String)).unwrap();
    assert_eq!(
        msgpack::decode(&bytes, &Type::list(Type::String)).unwrap(),
        list(Type::String, vec![s("1")])
    );
    assert!(msgpack::encode(&s("x").mark(Marks::SENSITIVE), &Type::String).is_err());
}

#[test]
fn test_msgpack_decode_precision_and_errors() {
    let dec = |bytes: &[u8], t: &Type| msgpack::decode(bytes, t);
    assert_eq!(num(&dec(&[0x05], &Type::Number).unwrap()).prec(), 64);
    let f = rmp_bytes(rmpv::Value::F64(0.1));
    assert_eq!(num(&dec(&f, &Type::Number).unwrap()).prec(), 53);
    assert_eq!(text(&dec(&f, &Type::Number).unwrap()), "0.1");
    let t = rmp_bytes(rmpv::Value::from("0.1"));
    assert_eq!(num(&dec(&t, &Type::Number).unwrap()).prec(), 512);
    let e = rmp_bytes(rmpv::Value::from("e\u{301}"));
    assert_eq!(dec(&e, &Type::String).unwrap(), s("\u{e9}"));
    let two = rmp_bytes(rmpv::Value::Array(vec![1.into(), 2.into()]));
    assert!(dec(&two, &Type::tuple(vec![Type::Number])).is_err());
    let extra = rmp_bytes(rmpv::Value::Map(vec![("z".into(), 1.into())]));
    assert_eq!(
        dec(&extra, &obj_ty(&[("a", Type::Number)]))
            .unwrap_err()
            .to_string(),
        r#"["z"]: unsupported attribute"#
    );
    assert_eq!(
        dec(
            &rmp_bytes(rmpv::Value::Array(vec!["x".into()])),
            &Type::list(Type::Number)
        )
        .unwrap_err()
        .to_string(),
        "[0]: number is required"
    );
}

fn rmp_bytes(v: rmpv::Value) -> Vec<u8> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &v).unwrap();
    buf
}

// ─── Paths ──────────────────────────────────────────────────────────────────

#[test]
fn test_path_mark_text_round_trips() {
    let p = Path(vec![
        Step::Attr("rule".into()),
        Step::Index(0),
        Step::Attr("a\"]b".into()),
    ]);
    let t = p.to_mark_text().unwrap();
    assert_eq!(t, r#"rule[0]["a\"]b"]"#);
    assert_eq!(
        Path::from_mark_text(&t),
        Path(vec![
            Step::Attr("rule".into()),
            Step::Index(0),
            Step::Key("a\"]b".into())
        ])
    );
    // Steps that do not read stand for the whole attribute.
    assert_eq!(
        Path::from_mark_text("tags[x"),
        Path(vec![Step::Attr("tags".into())])
    );
    assert_eq!(
        Path::from_mark_text("tags[1.5]"),
        Path(vec![Step::Attr("tags".into())])
    );
    assert_eq!(p.to_string(), r#".rule[0].a"]b"#);
    assert_eq!(Path(vec![Step::Key("k".into())]).to_string(), r#"["k"]"#);
    assert_eq!(Path(vec![Step::Index(0)]).to_mark_text(), None);
}

// ─── Cases checked against go-cty's source ─────────────────────────────────

/// `[null] == [null]` is true: a null counts as known for `HasWhollyKnownType`.
#[test]
fn test_value_equality_of_nulls_inside_collections() {
    let null = Value::null(Type::Dynamic);
    let t = Value::tuple(vec![null.clone()]);
    assert_eq!(t.equals(&t.clone()), Value::Bool(true));
    let o = obj(&[("a", null)]);
    assert_eq!(o.equals(&o.clone()), Value::Bool(true));
    let u = Value::tuple(vec![Value::unknown(Type::Dynamic)]);
    assert_eq!(t.equals(&u), Value::unknown(Type::Bool));
}

/// `pow(10, -1) == 0.1` and `length(toset([pow(10, -1), 0.1]))` is 1 (`rawNumberEqual`);
/// `toset([0, -0])` keeps both, `-0` first.
#[test]
fn test_numbers_equal_by_text_in_values_and_sets() {
    let f = Value::Number(Number::float(0.1).unwrap());
    assert_eq!(f.equals(&n("0.1")), Value::Bool(true));
    assert_eq!(items(&set(Type::Number, vec![f, n("0.1")])).len(), 1);
    let zeros = set(Type::Number, vec![n("0"), n("-0")]);
    assert_eq!(
        items(&zeros).iter().map(text).collect::<Vec<_>>(),
        ["-0", "0"]
    );
}

/// go-cty unifies a tuple's converted elements (`conversionUnifyListElements`) and an
/// object's (`conversionUnifyCollectionElements`).
#[test]
fn test_convert_unifies_elements_below_dynamic() {
    let nested = Value::tuple(vec![Value::tuple(vec![int(1)]), Value::tuple(vec![s("a")])]);
    let want = Type::list(Type::list(Type::Dynamic));
    let ls = |x: &str| list(Type::String, vec![s(x)]);
    assert_eq!(
        convert(&nested, &want).unwrap(),
        list(Type::list(Type::String), vec![ls("1"), ls("a")])
    );
    let o = obj(&[
        ("a", Value::tuple(vec![int(1)])),
        ("b", Value::tuple(vec![s("x")])),
    ]);
    let m = Value::map(
        Type::list(Type::String),
        [("a".to_string(), ls("1")), ("b".to_string(), ls("x"))].into(),
    );
    assert_eq!(
        convert(&o, &Type::map(Type::list(Type::Dynamic))).unwrap(),
        m.unwrap()
    );
    // A set of one unknown has a known length, so its list is known.
    let one = set(Type::String, vec![unknown_string()]);
    assert_eq!(
        convert(&one, &Type::list(Type::String)).unwrap(),
        list(Type::String, vec![unknown_string()])
    );
    // An optional attribute a map's elements do not convert to fails only when present.
    let mut attrs = BTreeMap::new();
    attrs.insert("a".to_string(), Type::String);
    attrs.insert("b".to_string(), Type::list(Type::String));
    let want = Type::object_with_optional(attrs, ["b".to_string()].into());
    let map = |k: &str| Value::map(Type::String, [(k.to_string(), s("x"))].into()).unwrap();
    assert_eq!(
        convert(&map("a"), &want).unwrap(),
        obj(&[("a", s("x")), ("b", Value::null(Type::list(Type::String)))])
    );
    let both = Value::map(
        Type::String,
        [("a".to_string(), s("x")), ("b".to_string(), s("y"))].into(),
    );
    assert_eq!(
        convert(&both.unwrap(), &want).unwrap_err().to_string(),
        "map element type is incompatible with attribute \"b\": list of string required, but have string"
    );
    // `list(any)` given a string names the wanted type plainly (`FriendlyName`).
    assert_eq!(
        convert(&s("x"), &Type::list(Type::Dynamic))
            .unwrap_err()
            .to_string(),
        "list of dynamic required, but have string"
    );
}

/// `type(coalesce(tomap({a=1}), {b="2"}, null))` is `map(number)`: go-cty unifies the objects
/// to a map first, then all again, and falls back to the most general given type.
#[test]
fn test_unify_objects_with_maps_and_dynamic() {
    let types = [
        Type::map(Type::Number),
        obj_ty(&[("b", Type::String)]),
        Type::Dynamic,
    ];
    assert_eq!(unify(&types), Some(Type::map(Type::Number)));
}

#[test]
fn test_codecs_follow_go_cty_edge_cases() {
    // An integer past int64 that a float64 holds is still sent as its text (not `!IsInt`).
    let bytes = msgpack::encode(&n("1e20"), &Type::Number).unwrap();
    assert_eq!(&bytes[1..], b"100000000000000000000");
    // A type JSON that is an empty array is refused, not a panic.
    assert!(Type::from_json(&serde_json::json!([])).is_err());
    assert!(json::decode(r#"{"type":[],"value":1}"#, &Type::Dynamic).is_err());
    assert!(msgpack::decode(&[0x92, 0xc4, 0x02, b'[', b']', 0x01], &Type::Dynamic).is_err());
    // A tuple's bad element is reported before its count.
    let err = json::decode(r#"[true, 1]"#, &Type::tuple(vec![Type::Number]));
    assert_eq!(err.unwrap_err().to_string(), "[0]: number is required");
    let short = rmp_bytes(rmpv::Value::Map(vec![]));
    assert_eq!(
        msgpack::decode(&short, &obj_ty(&[("a", Type::Number)]))
            .unwrap_err()
            .to_string(),
        "an object with 1 attributes is required (0 given)"
    );
    // A null tuple has its type's length.
    let null_tuple = Value::null(Type::tuple(vec![Type::Bool, Type::Bool]));
    assert_eq!(text(&null_tuple.length().unwrap()), "2");
}

#[test]
fn test_type_constraints_are_read_as_opentofu_reads_them() {
    let none = |_: &hcl::Expression| Ok(s("x"));
    assert!(typeexpr::parse("\"string\"", &none).is_err());
    assert!(typeexpr::parse("list(list)", &none).is_err());
    assert!(typeexpr::parse("object({\"a\" = string})", &none).is_err());
    assert_eq!(
        typeexpr::parse("map", &none).unwrap().ty,
        Type::map(Type::Dynamic)
    );
    // Defaults that leave a list's elements of different types make it a tuple, as hcl does.
    let c = constraint(r#"list(object({a=optional(string,"x")}))"#);
    let d = c.defaults.unwrap();
    let v = Value::tuple(vec![obj(&[]), obj(&[("a", s("y")), ("b", int(1))])]);
    assert_eq!(
        d.apply(v),
        Value::tuple(vec![
            obj(&[("a", s("x"))]),
            obj(&[("a", s("y")), ("b", int(1))])
        ])
    );
}

/// What the second cold review found against go-cty's source and `tofu console`.
#[test]
fn test_dynamic_elements_take_the_collection_type() {
    // `tomap({a = null, b = {x = 1}})` is a map of objects.
    let o = obj(&[
        ("a", Value::null(Type::Dynamic)),
        ("b", obj(&[("x", int(1))])),
    ]);
    let x = obj_ty(&[("x", Type::Number)]);
    let m = convert(&o, &Type::map(Type::Dynamic)).unwrap();
    assert_eq!(m.ty(), Type::map(x.clone()));
    assert_eq!(m.index(&s("a")).unwrap(), Value::null(x));
    // A list of dynamic decoded from msgpack takes its elements' type.
    let mp = rmp_bytes(rmpv::Value::Array(vec![
        rmpv::Value::Nil,
        rmpv::Value::Array(vec![
            rmpv::Value::Binary(b"\"string\"".to_vec()),
            "a".into(),
        ]),
    ]));
    let l = msgpack::decode(&mp, &Type::list(Type::Dynamic)).unwrap();
    assert_eq!(
        l,
        list(Type::String, vec![Value::null(Type::String), s("a")])
    );
    assert_eq!(convert(&l, &Type::list(Type::Dynamic)).unwrap(), l);
}

#[test]
fn test_second_review_edge_cases() {
    // `toset([0]) == toset([-0])` is false: sets compare within a hash bucket.
    let z = set(Type::Number, vec![n("0")]);
    assert_eq!(
        z.equals(&set(Type::Number, vec![n("-0")])),
        Value::Bool(false)
    );
    // `jsondecode("{\"a\":1,\"a\":\"x\"}")` fails; a repeat of one type keeps the last.
    assert_eq!(
        json::implied_type(r#"{"a":1,"a":"x"}"#)
            .unwrap_err()
            .to_string(),
        "duplicate \"a\" property in JSON object"
    );
    assert_eq!(
        json::implied_type(r#"{"a":1,"a":2}"#).unwrap(),
        obj_ty(&[("a", Type::Number)])
    );
    // Names in messages are quoted as Go quotes them.
    let msg = convert(&obj(&[]), &obj_ty(&[("a\"b", Type::Number)])).unwrap_err();
    assert_eq!(msg.to_string(), r#"attribute "a\"b" is required"#);
    // msgpack strings may come as binary.
    let b = rmp_bytes(rmpv::Value::Binary(b"x".to_vec()));
    assert_eq!(msgpack::decode(&b, &Type::String).unwrap(), s("x"));
    // A binary exponent is capped as decimal ones are.
    assert!(Number::parse("1p-1000000").is_none());
    // Optional names that are not attributes are dropped.
    let t = Type::object_with_optional(BTreeMap::new(), ["x".to_string()].into());
    assert_eq!(t, obj_ty(&[]));
    // Type constraint errors are hcl's.
    let none = |_: &hcl::Expression| Ok(s("x"));
    let err = |ty: &str| typeexpr::parse(ty, &none).unwrap_err().to_string();
    assert_eq!(
        err("string(1)"),
        "Primitive type keyword \"string\" does not expect arguments."
    );
    assert!(err("object").starts_with("The object type constructor requires one argument"));
    assert!(err("\"number\"").starts_with("Invalid legacy variable type hint"));
}

/// What the third, independent review found against go-cty's source and `tofu console`.
#[test]
fn test_third_review_number_and_set_cases() {
    // A 512-bit number equal in value to a float64 goes to providers as that float.
    let tenth = Number::float(0.1).unwrap();
    let want = [0xcb, 0x3f, 0xb9, 0x99, 0x99, 0x99, 0x99, 0x99, 0x9a];
    for v in [
        tenth.add(&Number::parse("0").unwrap()).unwrap(),
        tenth.mul(&Number::parse("1").unwrap()).unwrap(),
    ] {
        assert_eq!(v.prec(), 512);
        assert_eq!(
            msgpack::encode(&Value::Number(v), &Type::Number).unwrap(),
            want
        );
    }
    // Strings Unicode 15 lacks are fine inside set elements (go-cty quotes them as Go 1.24's
    // `%q` does, escaped, which sorts them before "a").
    let ty = obj_ty(&[("a", Type::String)]);
    let o = |x: &str| obj(&[("a", s(x))]);
    let v = set(ty.clone(), vec![o("a"), o("\u{1fae9}")]);
    assert_eq!(items(&v), vec![o("\u{1fae9}"), o("a")]);
    let decoded = json::decode("[{\"a\":\"\u{1fae9}\"}]", &Type::set(ty)).unwrap();
    assert_eq!(items(&decoded), vec![o("\u{1fae9}")]);
}

/// Values nested to the decoders' limit (100 levels) go through decoding, equality, sets,
/// both JSON forms and msgpack (typed and dynamic) on a 2 MiB thread in a debug build; one
/// level more is refused.
#[test]
fn test_nesting_limit_is_safe_on_a_small_stack() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            let nested = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
            let text = nested(100);
            let ty = json::implied_type(&text).unwrap();
            let v = json::decode(&text, &ty).unwrap();
            assert_eq!(v.equals(&v.clone()), Value::Bool(true));
            let st = set(ty.clone(), vec![v.clone()]);
            assert_eq!(st.equals(&st.clone()), Value::Bool(true));
            let (j, _) = json::to_oxid_json(&v, &ty).unwrap();
            assert_eq!(json::from_oxid_json(&j, &ty).unwrap(), v);
            assert_eq!(
                json::decode(&json::encode(&v, &ty).unwrap(), &ty).unwrap(),
                v
            );
            for t in [&ty, &Type::Dynamic] {
                let bytes = msgpack::encode(&v, t).unwrap();
                assert_eq!(msgpack::decode(&bytes, t).unwrap(), v);
            }
            assert!(json::implied_type(&nested(101)).is_err());
            assert!(json::decode(&nested(101), &Type::Dynamic).is_err());
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn test_third_review_codec_and_message_cases() {
    // `jsondecode("1 ]")` is 1 and `jsondecode("[1] ]")` [1]; `"1 2"` is refused there, but
    // go-cty's typed decode reads the first value.
    assert_eq!(json::implied_type("1 ]").unwrap(), Type::Number);
    assert_eq!(
        json::implied_type("[1] }").unwrap(),
        Type::tuple(vec![Type::Number])
    );
    assert!(json::implied_type("1 2").is_err());
    assert_eq!(json::decode("1 2", &Type::Number).unwrap(), int(1));
    // OpenTofu's message for a quoted "list".
    let none = |_: &hcl::Expression| Ok(s("x"));
    let err = typeexpr::parse("\"list\"", &none).unwrap_err().to_string();
    assert!(err.ends_with(
        "Remove the quotes around \"list\" and write list(string) instead to explicitly \
         indicate that the list elements are strings."
    ));
    // Unifying converted elements fails at go-cty's path (the last element's).
    let v = Value::tuple(vec![
        Value::tuple(vec![int(1)]),
        Value::tuple(vec![obj(&[])]),
    ]);
    let e = convert(&v, &Type::list(Type::list(Type::Dynamic))).unwrap_err();
    assert_eq!(e.msg, "cannot find a common base type for all elements");
    assert_eq!(e.path, Path(vec![Step::Index(1)]));
    // Extensions: one byte or less is an unknown whatever the code; longer, only 12 with
    // well-formed refinements, of which a definite null makes the value null.
    let ext = |code: i8, body: Vec<u8>| rmp_bytes(rmpv::Value::Ext(code, body));
    let refine = |m: Vec<(rmpv::Value, rmpv::Value)>| ext(12, rmp_bytes(rmpv::Value::Map(m)));
    assert_eq!(
        msgpack::decode(&ext(7, vec![0]), &Type::String).unwrap(),
        unknown_string()
    );
    assert_eq!(
        msgpack::decode(&ext(5, vec![1, 2]), &Type::String)
            .unwrap_err()
            .to_string(),
        "unsupported extension type 0x05 with len 2"
    );
    assert!(msgpack::decode(&ext(12, vec![1, 2]), &Type::String).is_err());
    let prefix = refine(vec![(2.into(), "ab".into())]);
    assert_eq!(
        msgpack::decode(&prefix, &Type::String).unwrap(),
        unknown_string()
    );
    assert!(msgpack::decode(&prefix, &Type::Number).is_err());
    let null = refine(vec![(1.into(), true.into())]);
    assert_eq!(
        msgpack::decode(&null, &Type::String).unwrap(),
        Value::null(Type::String)
    );
    let bound = refine(vec![(
        3.into(),
        rmpv::Value::Array(vec![1.into(), true.into()]),
    )]);
    assert_eq!(
        msgpack::decode(&bound, &Type::Number).unwrap(),
        Value::unknown(Type::Number)
    );
    let bad_bound = refine(vec![(3.into(), 1.into())]);
    assert!(msgpack::decode(&bad_bound, &Type::Number).is_err());
}
