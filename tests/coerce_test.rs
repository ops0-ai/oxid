//! Configuration values converted to the provider schema's types, as OpenTofu decodes a block
//! (`decode_config`): cty's conversions, and its errors where cty refuses.

use std::collections::HashSet;

use oxid::executor::engine::decode_config;
use serde_json::{json, Value};

/// `value` given for an attribute `x` of type `ty`; `blocks` names the keys written as blocks
/// (`None`: .tf.json or YAML).
fn decode(value: Value, ty: Value, blocks: Option<&HashSet<String>>) -> Result<Value, String> {
    let schema = json!({"block": {"attributes": [{"name": "x", "type": ty, "optional": true}]}});
    decode_config(&json!({ "x": value }), &schema, blocks)
        .map(|v| v["x"].clone())
        .map_err(|e| format!("{e:#}"))
}

/// As written with attribute syntax in a .tf file.
fn ok(value: Value, ty: Value) -> Value {
    decode(value, ty, Some(&HashSet::new())).unwrap()
}

fn err(value: Value, ty: Value) -> String {
    decode(value, ty, Some(&HashSet::new())).unwrap_err()
}

fn inappropriate(msg: &str) -> String {
    format!("Inappropriate value for attribute \"x\": {msg}.")
}

// ─── Primitives ──────────────────────────────────────────────────────────────

#[test]
fn test_decode_numbers_and_bools_to_string() {
    assert_eq!(ok(json!(8497), json!("string")), json!("8497"));
    assert_eq!(ok(json!(2.75), json!("string")), json!("2.75"));
    assert_eq!(ok(json!(true), json!("string")), json!("true"));
    assert_eq!(ok(json!(false), json!("string")), json!("false"));
    assert_eq!(ok(json!("hello"), json!("string")), json!("hello"));
}

#[test]
fn test_decode_strings_to_number() {
    assert_eq!(ok(json!("8497"), json!("number")), json!(8497));
    assert_eq!(ok(json!("2.75"), json!("number")), json!(2.75));
    assert_eq!(ok(json!(42), json!("number")), json!(42));
}

#[test]
fn test_decode_string_to_number_keeps_every_digit() {
    // Too many digits for a JSON (f64) number: kept as its text, which the codec sends exactly
    assert_eq!(
        ok(json!("123456789012345678901234567890"), json!("number")),
        json!("123456789012345678901234567890")
    );
}

#[test]
fn test_decode_unparseable_string_to_number_is_an_error() {
    assert_eq!(
        err(json!("not_a_number"), json!("number")),
        inappropriate("a number is required")
    );
}

#[test]
fn test_decode_bool_to_number_is_an_error() {
    // Before, true became 1: cty has no such conversion
    assert_eq!(
        err(json!(true), json!("number")),
        inappropriate("number required, but have bool")
    );
}

#[test]
fn test_decode_strings_to_bool() {
    assert_eq!(ok(json!("true"), json!("bool")), json!(true));
    assert_eq!(ok(json!("false"), json!("bool")), json!(false));
    assert_eq!(ok(json!("1"), json!("bool")), json!(true));
    assert_eq!(ok(json!("0"), json!("bool")), json!(false));
    assert_eq!(ok(json!(true), json!("bool")), json!(true));
    assert_eq!(
        err(json!("yes"), json!("bool")),
        inappropriate("a bool is required")
    );
}

#[test]
fn test_decode_number_to_bool_is_an_error() {
    // Before, 1 became true and 0 false
    assert_eq!(
        err(json!(1), json!("bool")),
        inappropriate("bool required, but have number")
    );
    assert_eq!(
        err(json!(0), json!("bool")),
        inappropriate("bool required, but have number")
    );
}

#[test]
fn test_decode_null_stays_null() {
    assert_eq!(ok(json!(null), json!("string")), json!(null));
    assert_eq!(ok(json!(null), json!(["map", "string"])), json!(null));
}

// ─── Collections ─────────────────────────────────────────────────────────────

#[test]
fn test_decode_map_elements() {
    let ms = json!(["map", "string"]);
    assert_eq!(
        ok(json!({"port": 8497, "name": "web"}), ms.clone()),
        json!({"port": "8497", "name": "web"})
    );
    assert_eq!(
        ok(json!({"enabled": true, "name": "test"}), ms.clone()),
        json!({"enabled": "true", "name": "test"})
    );
    assert_eq!(ok(json!({}), ms), json!({}));
    assert_eq!(
        ok(
            json!({"port": "8080", "count": 3}),
            json!(["map", "number"])
        ),
        json!({"port": 8080, "count": 3})
    );
}

#[test]
fn test_decode_map_of_list_for_map_of_string_is_an_error() {
    // `triggers = {x = ["a", "b"]}` reached the provider and failed there with
    // "msgpack: invalid code=92 decoding string/bytes length"
    assert_eq!(
        err(json!({"x": ["a", "b"]}), json!(["map", "string"])),
        inappropriate("element \"x\": string required, but have tuple")
    );
}

#[test]
fn test_decode_list_and_set_elements() {
    assert_eq!(
        ok(json!([1, 2, 3]), json!(["list", "string"])),
        json!(["1", "2", "3"])
    );
    assert_eq!(
        ok(json!(["1", "2", "3"]), json!(["list", "number"])),
        json!([1, 2, 3])
    );
    // A set is a set: cty's order, no duplicates
    assert_eq!(
        ok(json!([true, 42, "42"]), json!(["set", "string"])),
        json!(["42", "true"])
    );
}

#[test]
fn test_decode_nested_collections() {
    assert_eq!(
        ok(
            json!([{"port": 8080}, {"port": 9090}]),
            json!(["list", ["map", "string"]])
        ),
        json!([{"port": "8080"}, {"port": "9090"}])
    );
}

#[test]
fn test_decode_scalar_for_list_is_an_error() {
    // Before, 42 passed as "42"
    assert_eq!(
        err(json!(42), json!(["list", "string"])),
        inappropriate("list of string required, but have number")
    );
}

#[test]
fn test_decode_dynamic_keeps_the_value() {
    // Kept with its type (design 0002, 4.8), which plain JSON does not hold.
    let typed = |v: Value| {
        let (ty, v) = oxid::cty::json::wrapped_json(&v).expect("written with its type");
        (ty.to_json(), v.clone())
    };
    assert_eq!(
        typed(ok(json!(42), json!("dynamic"))),
        (json!("number"), json!(42))
    );
    assert_eq!(
        typed(ok(json!({"a": [1]}), json!("dynamic"))),
        (
            json!(["object", {"a": ["tuple", ["number"]]}]),
            json!({"a": [1]})
        )
    );
}

// ─── Objects ─────────────────────────────────────────────────────────────────

#[test]
fn test_decode_object_attributes() {
    let ty = json!(["object", {"name": "string", "port": "number"}]);
    assert_eq!(
        ok(json!({"name": "web", "port": "8080"}), ty),
        json!({"name": "web", "port": 8080})
    );
}

#[test]
fn test_decode_object_missing_attribute_is_an_error() {
    // Before, missing attributes became null
    let ty = json!(["object", {"name": "string", "port": "number", "enabled": "bool"}]);
    assert_eq!(
        err(json!({"name": 42, "port": "8080"}), ty),
        inappropriate("attribute \"enabled\" is required")
    );
}

// ─── Blocks written for a list of objects (blocktoattr) ──────────────────────

#[test]
fn test_decode_block_for_list_of_objects() {
    let ty = json!(["list", ["object", {"a": "string", "b": "number"}]]);
    let blocks: HashSet<String> = ["x".to_string()].into();
    // One block: a list of one, its unset attributes null
    assert_eq!(
        decode(json!({"a": "x"}), ty.clone(), Some(&blocks)).unwrap(),
        json!([{"a": "x", "b": null}])
    );
    // Repeated blocks
    assert_eq!(
        decode(json!([{"a": "x"}, {"b": "2"}]), ty.clone(), Some(&blocks)).unwrap(),
        json!([{"a": "x", "b": null}, {"a": null, "b": 2}])
    );
    // `dynamic` blocks that made none: unset (null), as OpenTofu's blocktoattr leaves it,
    // not an empty list (vpc's `aws_default_route_table.route`, where [] removes every route)
    assert_eq!(
        decode(json!([]), ty.clone(), Some(&blocks)).unwrap(),
        json!(null)
    );
    // An attribute the element type does not have
    assert_eq!(
        decode(json!({"c": 1}), ty.clone(), Some(&blocks)).unwrap_err(),
        "Unsupported argument: An argument named \"x.c\" is not expected here."
    );
    // Attribute syntax gets no such help, as in OpenTofu
    assert_eq!(
        err(json!({"a": "x"}), ty.clone()),
        inappropriate("list of object required")
    );
    assert_eq!(
        err(json!([{"a": "x"}]), ty.clone()),
        inappropriate("element 0: attribute \"b\" is required")
    );
    // .tf.json: an attribute is an attribute, as OpenTofu prefers there
    assert_eq!(
        decode(json!({"a": "x"}), ty.clone(), None).unwrap_err(),
        inappropriate("list of object required")
    );
    // Not where the schema has a type the legacy SDK could not make (OpenTofu's skipFixup)
    let schema = json!({"block": {"attributes": [
        {"name": "x", "type": ty, "optional": true},
        {"name": "o", "type": ["object", {"a": "string"}], "optional": true}
    ]}});
    let e = decode_config(&json!({"x": {"a": "x"}}), &schema, Some(&blocks)).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Unsupported block type: Blocks of type \"x\" are not expected here. Did you mean \
         to define argument \"x\"? If so, use the equals sign to assign it a value."
    );
}

#[test]
fn test_decode_block_for_other_attribute_types_is_an_error() {
    let blocks: HashSet<String> = ["x".to_string()].into();
    let e = decode(json!({"a": "b"}), json!(["map", "string"]), Some(&blocks)).unwrap_err();
    assert!(
        e.starts_with("Unsupported block type: Blocks of type \"x\""),
        "{e}"
    );
}

// ─── Nested blocks ───────────────────────────────────────────────────────────

#[test]
fn test_decode_nested_blocks_by_nesting_mode() {
    let inner = json!({"attributes": [{"name": "v", "type": "number", "optional": true}]});
    let schema = json!({"block": {"block_types": [
        {"type_name": "single", "nesting": 1, "block": inner},
        {"type_name": "list", "nesting": 2, "block": inner},
        {"type_name": "set", "nesting": 3, "block": inner},
        {"type_name": "map", "nesting": 4, "block": inner},
        {"type_name": "group", "nesting": 5, "block": inner}
    ]}});
    let blocks: HashSet<String> = ["single", "list", "set", "map", "group"]
        .map(String::from)
        .into();
    assert_eq!(
        decode_config(&json!({}), &schema, Some(&blocks)).unwrap(),
        json!({"single": null, "list": [], "set": [], "map": {}, "group": {"v": null}})
    );
    let config = json!({
        "single": {"v": "1"}, "list": {"v": 2}, "set": [{"v": 3}, {}],
        "map": {"k": {"v": 4}}, "group": {"v": 5}
    });
    // Map blocks are read from .tf.json only (native ones need labels, test_decode_map_blocks)
    assert_eq!(
        decode_config(&config, &schema, None).unwrap(),
        json!({
            "single": {"v": 1}, "list": [{"v": 2}], "set": [{"v": 3}, {"v": null}],
            "map": {"k": {"v": 4}}, "group": {"v": 5}
        })
    );
    let bad = json!({"list": {"v": true}});
    assert_eq!(
        format!(
            "{:#}",
            decode_config(&bad, &schema, Some(&blocks)).unwrap_err()
        ),
        "Inappropriate value for attribute \"list.v\": number required, but have bool."
    );
}

#[test]
fn test_decode_single_blocks() {
    let inner = json!({"attributes": [{"name": "v", "type": "number", "optional": true}]});
    let schema = json!({"block": {"block_types": [
        {"type_name": "timeouts", "nesting": 1, "block": inner}
    ]}});
    // .tf.json may give one block as a list of one
    assert_eq!(
        decode_config(&json!({"timeouts": [{"v": 1}]}), &schema, None).unwrap(),
        json!({"timeouts": {"v": 1}})
    );
    // Written twice
    let blocks: HashSet<String> = ["timeouts".to_string()].into();
    let e = decode_config(&json!({"timeouts": [{}, {}]}), &schema, Some(&blocks)).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Duplicate timeouts block: Only one block of type \"timeouts\" is allowed."
    );
    // Attribute syntax for a block type, in native syntax
    let e = decode_config(
        &json!({"timeouts": {"v": 1}}),
        &schema,
        Some(&HashSet::new()),
    )
    .unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Unsupported argument: An argument named \"timeouts\" is not expected here. Did you \
         mean to define a block of type \"timeouts\"?"
    );
}

#[test]
fn test_decode_value_for_a_block_is_an_error() {
    let schema = json!({"block": {"block_types": [
        {"type_name": "rule", "nesting": 2, "block": {}}
    ]}});
    let e = decode_config(&json!({"rule": "x"}), &schema, None).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Incorrect JSON value type: Either a JSON object or a JSON array is required, \
         representing the contents of one or more \"rule\" blocks."
    );
}

#[test]
fn test_decode_json_lists_of_blocks() {
    let inner = json!({"attributes": [{"name": "v", "type": "number", "optional": true}]});
    let schema = json!({"block": {"block_types": [
        {"type_name": "single", "nesting": 1, "block": inner},
        {"type_name": "group", "nesting": 5, "block": inner},
        {"type_name": "map", "nesting": 4, "block": inner}
    ]}});
    // No blocks at all, and a label with a list of one body
    let config = json!({"single": [], "group": [], "map": {"k": [{"v": 1}]}});
    assert_eq!(
        decode_config(&config, &schema, None).unwrap(),
        json!({"single": null, "group": {"v": null}, "map": {"k": {"v": 1}}})
    );
}

#[test]
fn test_decode_map_blocks() {
    let inner = json!({"attributes": [{"name": "v", "type": "number", "optional": true}]});
    let schema = json!({"block": {"block_types": [
        {"type_name": "rule", "nesting": 4, "block": inner}
    ]}});
    // Native syntax: a map block needs its label (hclsyntax's message)
    let blocks: HashSet<String> = ["rule".to_string()].into();
    let e = decode_config(&json!({"rule": {"v": 1}}), &schema, Some(&blocks)).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Missing key for rule: All rule blocks must have 1 labels (key)."
    );
    // .tf.json: a null body is no block (hcl's JSON syntax)
    assert_eq!(
        decode_config(&json!({"rule": {"k": null, "j": {"v": 2}}}), &schema, None).unwrap(),
        json!({"rule": {"j": {"v": 2}}})
    );
}

#[test]
fn test_decode_json_null_and_empty_block_bodies() {
    let inner = json!({"attributes": [{"name": "v", "type": "number", "optional": true}]});
    let schema = json!({"block": {"block_types": [
        {"type_name": "list", "nesting": 2, "block": inner},
        {"type_name": "single", "nesting": 1, "block": inner},
        {"type_name": "map", "nesting": 4, "block": inner}
    ]}});
    // hcl's JSON syntax: a null in a list of bodies is a block with no content
    assert_eq!(
        decode_config(
            &json!({"list": [null, {"v": 1}], "single": [null]}),
            &schema,
            None
        )
        .unwrap(),
        json!({"list": [{"v": null}, {"v": 1}], "single": {"v": null}, "map": {}})
    );
    for empty in [json!({}), json!(null), json!([])] {
        let e = decode_config(&json!({ "map": empty }), &schema, None).unwrap_err();
        assert_eq!(
            format!("{e:#}"),
            "Missing block label: At least one object property is required, whose name \
             represents the map block's key.",
            "{empty}"
        );
    }
    // A null single, list or set block is none
    assert_eq!(
        decode_config(&json!({"list": null, "single": null}), &schema, None).unwrap(),
        json!({"list": [], "single": null, "map": {}})
    );
}

#[test]
fn test_decode_native_null_for_a_block_type_is_an_error() {
    let schema = json!({"block": {"block_types": [
        {"type_name": "timeouts", "nesting": 1, "block": {}}
    ]}});
    let e = decode_config(&json!({"timeouts": null}), &schema, Some(&HashSet::new())).unwrap_err();
    assert!(
        format!("{e:#}").starts_with("Unsupported argument"),
        "{e:#}"
    );
}

#[test]
fn test_decode_blocks_inside_nested_blocks_and_skipped_fixups() {
    let elem = json!(["list", ["object", {"a": "string", "b": "string"}]]);
    let schema = json!({"block": {"block_types": [{"type_name": "outer", "nesting": 2, "block": {
        "attributes": [{"name": "inner", "type": elem, "optional": true}]
    }}]}});
    let blocks: HashSet<String> = ["outer", "outer.inner"].map(String::from).into();
    let config = json!({"outer": {"inner": {"a": "x"}}});
    assert_eq!(
        decode_config(&config, &schema, Some(&blocks)).unwrap(),
        json!({"outer": [{"inner": [{"a": "x", "b": null}]}]})
    );
    // A map of objects anywhere in the schema turns blocktoattr off, as in OpenTofu
    let schema = json!({"block": {"attributes": [
        {"name": "x", "type": elem, "optional": true},
        {"name": "m", "type": ["map", ["object", {"a": "string"}]], "optional": true}
    ]}});
    let blocks: HashSet<String> = ["x".to_string()].into();
    let e = decode_config(&json!({"x": {"a": "x"}}), &schema, Some(&blocks)).unwrap_err();
    assert!(
        format!("{e:#}").starts_with("Unsupported block type"),
        "{e:#}"
    );
    // So does an element type holding an object, for the blocks inside an element
    let deep = json!(["list", ["object", {"o": ["object", {"a": "string"}]}]]);
    let e = decode(
        json!({"o": {"a": "x"}}),
        deep,
        Some(&["x", "x.o"].map(String::from).into()),
    )
    .unwrap_err();
    assert!(
        e.starts_with("Unsupported block type: Blocks of type \"x.o\""),
        "{e}"
    );
    // A block for a list of strings is no element
    let e = decode(json!({}), json!(["list", "string"]), Some(&blocks)).unwrap_err();
    assert!(e.starts_with("Unsupported block type"), "{e}");
}

#[test]
fn test_written_blocks_tells_native_from_json_syntax() {
    use oxid::executor::engine::written_blocks;
    let tf = oxid::hcl::parser::parse_hcl(
        "resource \"a_b\" \"x\" {\n  rule {}\n}\n",
        std::path::Path::new("main.tf"),
    )
    .unwrap();
    let blocks = written_blocks(&tf.resources[0]).expect("native syntax");
    assert!(blocks.contains("rule"));
    let json = oxid::hcl::json_parser::parse_tf_json(
        r#"{"resource": {"a_b": {"x": {"rule": {}}}}}"#,
        std::path::Path::new("main.tf.json"),
    )
    .unwrap();
    assert!(written_blocks(&json.resources[0]).is_none());
}

#[test]
fn test_labelled_nested_blocks_are_refused() {
    let e = oxid::hcl::parser::parse_hcl(
        "resource \"a_b\" \"x\" {\n  rule \"k\" {}\n}\n",
        std::path::Path::new("main.tf"),
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").contains("labelled nested blocks (`rule \"k\"`) are not supported yet"),
        "{e:#}"
    );
}

#[test]
fn test_decode_errors_mask_run_secrets() {
    oxid::executor::eval::note_run_secrets(&["s3cr3t-key-for-coerce-test".to_string()]);
    let e = err(
        json!({"s3cr3t-key-for-coerce-test": ["a"]}),
        json!(["map", "string"]),
    );
    assert!(!e.contains("s3cr3t-key-for-coerce-test"), "{e}");
    assert!(e.contains("(sensitive value)"), "{e}");
}
