//! Provider compatibility: source resolution, schema-driven type conversion, the proposed
//! new state sent to PlanResourceChange, block normalization and one-run-per-node walking.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use oxid::dag::resource_graph::{build_resource_dag, resolve_provider_source};
use oxid::dag::walker::{DagWalker, NodeExecutor, NodeResult, NodeStatus, WalkMode};
use oxid::executor::engine::{
    build_full_resource_config, build_provider_map, decode_config, proposed_state,
};
use oxid::executor::objchange::{
    normalize_blocks, proposed_new, take_write_only, write_only_names,
};
use oxid::hcl::parser::parse_hcl;
use oxid::provider::cache::ProviderCache;
use oxid::provider::manager::ProviderManager;
use oxid::provider::registry::RegistryClient;
use serde_json::{json, Value};

fn parse(src: &str) -> oxid::config::types::WorkspaceConfig {
    let mut ws = parse_hcl(src, Path::new("main.tf")).unwrap();
    ws.resolve_provider_sources();
    ws
}

// ─── Source resolution ─────────────────────────────────────────────────────

#[test]
fn provider_block_takes_source_and_version_from_required_providers() {
    let ws = parse(
        r#"terraform {
  required_providers {
    shell  = { source = "scottwinkler/shell", version = "1.7.10" }
    docker = { source = "registry.opentofu.org/kreuzwerker/docker" }
    aws    = "~> 6.0"
  }
}
provider "shell" {}
provider "docker" {}
provider "aws" { alias = "west" }
provider "random" {}
resource "shell_script" "s" {}
resource "docker_network" "n" {}"#,
    );
    let by_name = |n: &str| ws.providers.iter().find(|p| p.name == n).unwrap();
    assert_eq!(by_name("shell").source, "scottwinkler/shell");
    assert_eq!(
        by_name("shell").version_constraint.as_deref(),
        Some("1.7.10")
    );
    assert_eq!(
        by_name("docker").source,
        "registry.opentofu.org/kreuzwerker/docker"
    );
    // Legacy `name = "constraint"` form: version only, hashicorp namespace
    assert_eq!(by_name("aws").source, "hashicorp/aws");
    assert_eq!(by_name("aws").version_constraint.as_deref(), Some("~> 6.0"));
    assert_eq!(by_name("aws").alias.as_deref(), Some("west"));
    // No required_providers entry: hashicorp default
    assert_eq!(by_name("random").source, "hashicorp/random");

    let map = build_provider_map(&ws);
    assert_eq!(
        resolve_provider_source(&ws.resources[0], &map),
        "scottwinkler/shell"
    );
    assert_eq!(
        resolve_provider_source(&ws.resources[1], &map),
        "registry.opentofu.org/kreuzwerker/docker"
    );
}

#[test]
fn source_forms_parse_with_or_without_host() {
    for (src, ns, ty) in [
        ("scottwinkler/shell", "scottwinkler", "shell"),
        (
            "registry.terraform.io/kreuzwerker/docker",
            "kreuzwerker",
            "docker",
        ),
        (
            "registry.opentofu.org/hashicorp/random",
            "hashicorp",
            "random",
        ),
    ] {
        let (n, t) = RegistryClient::parse_source(src).unwrap();
        assert_eq!((n.as_str(), t.as_str()), (ns, ty), "{}", src);
    }
    for bad in [
        "a/b/c/d",
        "evil.example/../..",
        "../x",
        "ns/..",
        "ns/a b",
        "/x",
    ] {
        assert!(RegistryClient::parse_source(bad).is_err(), "{}", bad);
    }
}

// ─── Schema-driven type conversion ─────────────────────────────────────────

#[test]
fn config_values_convert_to_schema_primitive_types() {
    // aws provider 6.x declares skip_metadata_api_check as a string
    let schema = json!({"block": {"attributes": [
        {"name": "skip_metadata_api_check", "type": "string", "optional": true},
        {"name": "max_retries", "type": "number", "optional": true},
        {"name": "insecure", "type": "bool", "optional": true},
        {"name": "ports", "type": ["list", "string"], "optional": true}
    ]}});
    let cfg = json!({
        "skip_metadata_api_check": true,
        "max_retries": "5",
        "insecure": "false",
        "ports": [80, 443]
    });
    assert_eq!(
        decode_config(&cfg, &schema, None).unwrap(),
        json!({
            "skip_metadata_api_check": "true",
            "max_retries": 5,
            "insecure": false,
            "ports": ["80", "443"]
        })
    );
}

// ─── Provider codec ────────────────────────────────────────────────────────

fn object(attrs: &[(&str, oxid::cty::Type)]) -> oxid::cty::Type {
    oxid::cty::Type::object(
        attrs
            .iter()
            .map(|(k, t)| (k.to_string(), t.clone()))
            .collect(),
    )
}

fn msgpack(v: rmpv::Value) -> Vec<u8> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &v).unwrap();
    buf
}

#[test]
fn values_that_do_not_fit_the_schema_are_encoding_errors() {
    use oxid::cty::Type;
    use oxid::provider::protocol::encode_json_msgpack;
    // Before, such a value was sent as empty msgpack, or as it was
    let ty = object(&[("n", Type::Number)]);
    let e = encode_json_msgpack(&json!({"n": true}), &ty).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "encoding the value for the provider failed: .n: number is required"
    );
    let e = encode_json_msgpack(&json!({"n": 1, "x": 2}), &ty).unwrap_err();
    assert!(
        format!("{e:#}").contains("unsupported attribute \"x\""),
        "{e:#}"
    );
}

#[test]
fn provider_numbers_keep_every_digit_through_oxid() {
    use oxid::cty::Type;
    use oxid::provider::protocol::{decode_msgpack_json, encode_json_msgpack};
    let ty = object(&[
        ("big", Type::Number),
        ("f", Type::Number),
        ("u", Type::Number),
    ]);
    let bytes = msgpack(rmpv::Value::Map(vec![
        ("big".into(), "123456789012345678901234567890.5".into()),
        ("f".into(), rmpv::Value::F64(0.1)),
        ("u".into(), u64::MAX.into()),
    ]));
    let json = decode_msgpack_json(&bytes, &ty).unwrap();
    // A number JSON cannot hold is kept as its text
    assert_eq!(
        json,
        json!({"big": "123456789012345678901234567890.5", "f": 0.1, "u": u64::MAX})
    );
    // ... and sent back as the same number
    let back = encode_json_msgpack(&json, &ty).unwrap();
    assert_eq!(decode_msgpack_json(&back, &ty).unwrap(), json);
    let raw = rmpv::decode::read_value(&mut &back[..]).unwrap();
    assert_eq!(
        raw.as_map().unwrap()[0].1.as_str(),
        Some("123456789012345678901234567890.5")
    );
}

#[test]
fn dynamic_attributes_are_sent_in_cty_dynamic_form() {
    use oxid::cty::Type;
    use oxid::provider::protocol::{decode_msgpack_json, encode_json_msgpack};
    let ty = object(&[("body", Type::Dynamic)]);
    let v = json!({"body": {"a": [1, "x"]}});
    let bytes = encode_json_msgpack(&v, &ty).unwrap();
    let raw = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
    let body = &raw.as_map().unwrap()[0].1;
    let pair = body.as_array().expect("[type, value]");
    assert_eq!(
        pair[0].as_slice(),
        Some(br#"["object",{"a":["tuple",["number","string"]]}]"#.as_slice())
    );
    // Read back with its type (design 0002, 4.8)
    let back = decode_msgpack_json(&bytes, &ty).unwrap();
    let (t, value) = oxid::cty::json::wrapped_json(&back["body"]).unwrap();
    assert_eq!(
        t.to_json(),
        json!(["object", {"a": ["tuple", ["number", "string"]]}])
    );
    assert_eq!(value, &v["body"]);
    // A null stays a plain nil
    let null = encode_json_msgpack(&json!({"body": null}), &ty).unwrap();
    assert_eq!(
        null,
        msgpack(rmpv::Value::Map(vec![("body".into(), rmpv::Value::Nil)]))
    );
}

#[test]
fn provider_strings_are_normalized_to_nfc() {
    use oxid::cty::Type;
    use oxid::provider::protocol::decode_msgpack_json;
    let bytes = msgpack(rmpv::Value::Map(vec![("s".into(), "e\u{301}".into())]));
    assert_eq!(
        decode_msgpack_json(&bytes, &object(&[("s", Type::String)])).unwrap(),
        json!({"s": "\u{e9}"})
    );
}

#[test]
fn removed_attributes_are_stripped_at_any_depth() {
    use oxid::cty::Type;
    use oxid::provider::protocol::strip_removed_attributes;
    let ty = object(&[
        ("a", Type::list(object(&[("x", Type::String)]))),
        ("m", Type::map(object(&[("y", Type::Number)]))),
        ("d", Type::Dynamic),
    ]);
    let mut state = json!({
        "a": [{"x": "1", "old": 2}],
        "m": {"k": {"y": 1, "old": true}},
        "d": {"kept": 1},
        "gone": 3
    });
    assert!(strip_removed_attributes(&mut state, &ty));
    // A dynamic value is left alone, as OpenTofu's removeRemovedAttrs does
    assert_eq!(
        state,
        json!({"a": [{"x": "1"}], "m": {"k": {"y": 1}}, "d": {"kept": 1}})
    );
    assert!(!strip_removed_attributes(&mut state, &ty));
}

#[test]
fn old_dynamic_rows_read_back_with_their_type() {
    use base64::Engine;
    use oxid::cty::Type;
    use oxid::provider::protocol::{
        current_stored_state, decode_msgpack_json, encode_json_msgpack,
    };
    // As the previous version stored a provider's `[type, value]` pair
    let ty_json = r#"["object",{"a":"number"}]"#;
    let b64 = base64::engine::general_purpose::STANDARD.encode(ty_json);
    let ty = object(&[("body", Type::Dynamic)]);
    let mut row = json!({"body": [b64, {"a": 1}]});
    current_stored_state(&mut row, &ty);
    const TYPED: &str = oxid::cty::json::TYPED_KEY;
    assert_eq!(
        row,
        json!({"body": {TYPED: [["object", {"a": "number"}], {"a": 1}]}})
    );
    let bytes = encode_json_msgpack(&row, &ty).unwrap();
    let raw = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
    let pair = raw.as_map().unwrap()[0].1.as_array().unwrap().clone();
    assert_eq!(pair[0].as_slice(), Some(ty_json.as_bytes()));
    assert_eq!(decode_msgpack_json(&bytes, &ty).unwrap(), row);
    // Only whole type JSON counts: trailing text after it, or no type, is a value of its own
    for first in [
        base64::engine::general_purpose::STANDARD.encode(r#""string" x"#),
        "not base64 of a type".to_string(),
    ] {
        let mut row = json!({"body": [first, 1]});
        let before = row.clone();
        current_stored_state(&mut row, &ty);
        assert_eq!(row, before);
    }
    // The value converts to the stored type, which oxid's JSON keeps beside it.
    let enc = |t: &str| base64::engine::general_purpose::STANDARD.encode(t);
    for (row, want) in [
        (
            json!([enc(r#"["list","string"]"#), [1, "p"]]),
            json!({ TYPED: [["list", "string"], ["1", "p"]] }),
        ),
        (
            json!([enc(r#"["set","string"]"#), ["b", "a", "a"]]),
            json!({ TYPED: [["set", "string"]  , ["a", "b"]] }),
        ),
        (
            json!([enc(r#"["map","number"]"#), {"k": "1"}]),
            json!({ TYPED: [["map", "number"], {"k": 1}] }),
        ),
        (
            json!([enc(r#"["tuple",["string"]]"#), ["p"]]),
            json!({ TYPED: [["tuple", ["string"]], ["p"]] }),
        ),
        // Rows imported from Terraform state hold cty's {"value", "type"}
        (
            json!({"value": ["b", "a"], "type": ["set", "string"]}),
            json!({ TYPED: [["set", "string"], ["a", "b"]] }),
        ),
    ] {
        let mut row = json!({ "body": row });
        current_stored_state(&mut row, &ty);
        assert_eq!(row, json!({ "body": want }));
    }
    // Only exactly those two keys, with a type cty reads
    for other in [
        json!({"value": 1, "type": "number", "x": 2}),
        json!({"value": 1, "type": "nonsense"}),
    ] {
        let mut row = json!({ "body": other.clone() });
        current_stored_state(&mut row, &ty);
        assert_eq!(row, json!({ "body": other }));
    }
    // Configuration and plans are not read that way: a pair there is a list
    let config = json!({"body": [b64, {"a": 1}]});
    let bytes = encode_json_msgpack(&config, &ty).unwrap();
    let back = decode_msgpack_json(&bytes, &ty).unwrap();
    let (t, value) = oxid::cty::json::wrapped_json(&back["body"]).unwrap();
    assert!(matches!(t, Type::Tuple(_)), "{t:?}");
    assert_eq!(value, &config["body"]);
}

#[test]
fn old_version_states_send_dynamic_values_as_cty_json() {
    use base64::Engine;
    use oxid::cty::Type;
    use oxid::provider::protocol::old_version_state_json;
    let ty = object(&[
        ("body", Type::Dynamic),
        ("old", Type::Dynamic),
        ("none", Type::Dynamic),
        ("kept", Type::Dynamic),
        ("like", Type::Dynamic),
        ("typed", Type::Dynamic),
        ("n", Type::Number),
    ]);
    let b64 = base64::engine::general_purpose::STANDARD.encode(r#"["list","string"]"#);
    let raw = json!({
        "body": {"a": [1, "x"]}, "old": [b64, ["p"]], "none": null, "n": 2, "gone": 1,
        "kept": {"value": "v", "type": "string"},
        "like": {"value": 1, "type": "nonsense"},
        "typed": {oxid::cty::json::TYPED_KEY: [["list", "string"], ["q"]]}
    });
    let out: Value =
        serde_json::from_slice(&old_version_state_json(raw.to_string().as_bytes(), &ty).unwrap())
            .unwrap();
    assert_eq!(
        out,
        json!({
            "body": {"value": {"a": [1, "x"]}, "type": ["object", {"a": ["tuple", ["number", "string"]]}]},
            "old": {"value": ["p"], "type": ["list", "string"]},
            "none": null,
            // Already cty JSON: exactly `value` and `type`, a type cty reads
            "kept": {"value": "v", "type": "string"},
            "like": {"value": {"type": "nonsense", "value": 1},
                     "type": ["object", {"type": "string", "value": "number"}]},
            // Kept by oxid with its type: written in cty's form
            "typed": {"value": ["q"], "type": ["list", "string"]},
            "n": 2,
            // The old schema is not known: what the current one lacks goes as stored
            "gone": 1
        })
    );
}

#[test]
fn removed_attributes_must_be_stripped_before_encoding() {
    use oxid::cty::Type;
    use oxid::provider::protocol::{
        current_stored_state, decode_msgpack_json, encode_json_msgpack,
    };
    let kv = json!([{"name": "k", "type": "string", "optional": true}]);
    let schema = json!({"block": {
        "attributes": [
            {"name": "obj", "type": ["object", {"k": "string"}], "optional": true},
            {"name": "mobj", "type": ["map", ["object", {"k": "string"}]], "optional": true},
            {"name": "sobj", "type": ["set", ["object", {"k": "string"}]], "optional": true},
            {"name": "n1", "nested_type": {"nesting": 1, "attributes": kv}, "optional": true},
            {"name": "n2", "nested_type": {"nesting": 2, "attributes": kv}, "optional": true},
            {"name": "n3", "nested_type": {"nesting": 3, "attributes": kv}, "optional": true},
            {"name": "n4", "nested_type": {"nesting": 4, "attributes": kv}, "optional": true}
        ],
        "block_types": [{"type_name": "mb", "nesting": 4, "block": {"attributes": kv}}]
    }});
    let ty = Type::implied_by_block(&schema["block"]).unwrap();
    let stored = json!({
        "obj": {"k": "a", "old": 1},
        "mobj": {"x": {"k": "a", "old": 1}},
        "sobj": [{"k": "a", "old": 1}, {"k": "a", "old": 2}],
        "n1": {"k": "a", "old": 1},
        "n2": [{"k": "a", "old": 1}],
        "n3": [{"k": "a", "old": 1}],
        "n4": {"x": {"k": "a", "old": 1}},
        "mb": {"x": {"k": "a", "old": 1}}
    });
    // Each removed key alone makes the padded state unencodable
    for (key, value) in stored.as_object().unwrap() {
        let row = json!({ key.clone(): value.clone() });
        let padded = build_full_resource_config(&row, &schema);
        if key != "mb" {
            assert!(encode_json_msgpack(&padded, &ty).is_err(), "{key}");
        }
        let mut row = row;
        current_stored_state(&mut row, &ty);
        let padded = build_full_resource_config(&row, &schema);
        encode_json_msgpack(&padded, &ty).unwrap_or_else(|e| panic!("{key}: {e:#}"));
    }
    // Elements made equal by the strip are one element of the set
    let mut row = stored.clone();
    current_stored_state(&mut row, &ty);
    let padded = build_full_resource_config(&row, &schema);
    let back = decode_msgpack_json(&encode_json_msgpack(&padded, &ty).unwrap(), &ty).unwrap();
    assert_eq!(back["sobj"], json!([{"k": "a"}]));
    assert_eq!(back["mb"], json!({"x": {"k": "a"}}));
}

#[test]
fn stored_map_blocks_pad_each_block() {
    let schema = json!({"block": {"block_types": [{"type_name": "mb", "nesting": 4, "block": {
        "attributes": [{"name": "k", "type": "string"}, {"name": "v", "type": "string"}]
    }}]}});
    assert_eq!(
        build_full_resource_config(&json!({"mb": {"x": {"k": "a"}}}), &schema),
        json!({"mb": {"x": {"k": "a", "v": null}}})
    );
}

#[test]
fn null_list_block_rows_pad_and_encode() {
    use oxid::cty::Type;
    use oxid::provider::protocol::encode_json_msgpack;
    let schema = json!({"block": block_schema()});
    let padded = build_full_resource_config(&json!({"name": "a", "rule": null}), &schema);
    let ty = Type::implied_by_block(&schema["block"]).unwrap();
    encode_json_msgpack(&padded, &ty).unwrap();
}

#[test]
fn provider_blocks_decode_like_resources() {
    use oxid::executor::engine::build_full_provider_config;
    let ws = parse(
        r#"provider "p" {
  region = "x"
  endpoint { a = "1" }
  endpoint { b = "2" }
}"#,
    );
    let p = &ws.providers[0];
    let blocks = p.block_paths.as_ref().expect("native syntax");
    assert!(blocks.contains("endpoint"));
    let schema = json!({"provider": {"block": {"attributes": [
        {"name": "region", "type": "string", "optional": true},
        {"name": "endpoint", "type": ["list", ["object", {"a": "string", "b": "string"}]],
         "optional": true}
    ]}}});
    let config = json!({"region": "x", "endpoint": [{"a": "1"}, {"b": "2"}]});
    // blocktoattr, as OpenTofu applies it to provider blocks: unset attributes null
    assert_eq!(
        build_full_provider_config(&config, &schema, Some(blocks)).unwrap(),
        json!({"region": "x", "endpoint": [{"a": "1", "b": null}, {"a": null, "b": "2"}]})
    );
    // In .tf.json the value is the value
    let e = build_full_provider_config(&config, &schema, None).unwrap_err();
    assert!(
        format!("{e:#}").contains("attribute \"b\" is required"),
        "{e:#}"
    );
    let json_ws = oxid::hcl::json_parser::parse_tf_json(
        r#"{"provider": {"p": [{"region": "x"}]}}"#,
        Path::new("main.tf.json"),
    )
    .unwrap();
    assert!(json_ws.providers[0].block_paths.is_none());
}

// ─── Proposed new state ────────────────────────────────────────────────────

fn block_schema() -> Value {
    json!({
        "attributes": [
            {"name": "name", "type": "string", "required": true},
            {"name": "id", "type": "string", "computed": true},
            {"name": "rfc3339", "type": "string", "optional": true, "computed": true},
            {"name": "tags", "type": ["map", "string"], "optional": true}
        ],
        "block_types": [
            {"type_name": "rule", "nesting": 2, "block": {"attributes": [
                {"name": "port", "type": "number", "required": true},
                {"name": "arn", "type": "string", "computed": true}
            ]}},
            {"type_name": "port", "nesting": 3, "block": {"attributes": [
                {"name": "internal", "type": "number", "required": true},
                {"name": "ip", "type": "string", "optional": true, "computed": true}
            ]}},
            {"type_name": "env", "nesting": 4, "block": {"attributes": [
                {"name": "v", "type": "string", "optional": true},
                {"name": "h", "type": "string", "computed": true}
            ]}},
            {"type_name": "single", "nesting": 1, "block": {"attributes": [
                {"name": "x", "type": "string", "optional": true},
                {"name": "y", "type": "string", "computed": true}
            ]}}
        ]
    })
}

#[test]
fn computed_attributes_left_null_keep_their_prior_value() {
    let prior = json!({
        "name": "a", "id": "i-1", "rfc3339": "2026-01-01T00:00:00Z", "tags": {"k": "v"},
        "rule": [{"port": 80, "arn": "arn:1"}, {"port": 81, "arn": "arn:2"}],
        "port": [{"internal": 1, "ip": "1.1.1.1"}, {"internal": 2, "ip": "2.2.2.2"}],
        "env": {"a": {"v": "x", "h": "hash"}},
        "single": {"x": "s", "y": "computed"}
    });
    let config = json!({
        "name": "b", "id": null, "rfc3339": null, "tags": null,
        "rule": [{"port": 80, "arn": null}, {"port": 82, "arn": null}],
        "port": [{"internal": 2, "ip": null}, {"internal": 3, "ip": null}],
        "env": {"a": {"v": "x", "h": null}, "b": {"v": "y", "h": null}},
        "single": {"x": "s", "y": null}
    });
    assert_eq!(
        proposed_new(&block_schema(), &prior, &config),
        json!({
            // config wins for non-computed (including a removed optional map)
            "name": "b", "id": "i-1", "rfc3339": "2026-01-01T00:00:00Z", "tags": null,
            // lists pair by index
            "rule": [{"port": 80, "arn": "arn:1"}, {"port": 82, "arn": "arn:2"}],
            // sets pair by configured values; new elements stay as configured
            "port": [{"internal": 2, "ip": "2.2.2.2"}, {"internal": 3, "ip": null}],
            // maps pair by key
            "env": {"a": {"v": "x", "h": "hash"}, "b": {"v": "y", "h": null}},
            "single": {"x": "s", "y": "computed"}
        })
    );
}

#[test]
fn configured_value_overrides_computed_prior() {
    let prior = json!({"name": "a", "id": "i-1", "rfc3339": "old"});
    let config = json!({"name": "a", "id": null, "rfc3339": "new"});
    let p = proposed_new(&block_schema(), &prior, &config);
    assert_eq!(p["rfc3339"], json!("new"));
    assert_eq!(p["id"], json!("i-1"));
}

#[test]
fn create_proposes_the_config_and_ignore_changes_still_applies() {
    let config = json!({"name": "a", "id": null});
    assert_eq!(proposed_new(&block_schema(), &Value::Null, &config), config);

    let schema = json!({"block": block_schema()});
    let prior = json!({"name": "old", "id": "i-1", "tags": {"k": "v"}});
    let config = json!({"name": "new", "id": null, "tags": {"k": "w"}});
    let p = proposed_state(Some(&schema), &prior, &config, &["tags".to_string()]);
    assert_eq!(p, json!({"name": "new", "id": "i-1", "tags": {"k": "v"}}));
    // Without a schema the config is proposed unchanged
    assert_eq!(proposed_state(None, &prior, &config, &[]), config);
}

// ─── Block normalization ───────────────────────────────────────────────────

#[test]
fn null_collection_blocks_normalize_to_empty() {
    let v = json!({
        "name": "a", "rule": null, "port": null, "env": null, "single": null,
        "tags": null
    });
    assert_eq!(
        normalize_blocks(&block_schema(), v),
        json!({
            "name": "a", "rule": [], "port": [], "env": {}, "single": null,
            "tags": null
        })
    );
    // Recurses into nested blocks
    let schema = json!({"block_types": [{"type_name": "outer", "nesting": 2,
        "block": {"block_types": [{"type_name": "inner", "nesting": 3, "block": {}}]}}]});
    assert_eq!(
        normalize_blocks(&schema, json!({"outer": [{"inner": null}]})),
        json!({"outer": [{"inner": []}]})
    );
}

#[test]
fn null_blocks_in_stored_state_pad_to_empty() {
    let schema = json!({"block": block_schema()});
    let padded = build_full_resource_config(&json!({"name": "a", "rule": null}), &schema);
    assert_eq!(padded["rule"], json!([]));
    assert_eq!(padded["env"], json!({}));
    assert_eq!(padded["single"], Value::Null);
}

// ─── Walker ────────────────────────────────────────────────────────────────

/// Walk the graph of `src`; `dep[0]` finishes last, `fail` makes those addresses fail.
async fn walk(src: &str, fail: &'static [&'static str]) -> (usize, Vec<NodeResult>, usize) {
    let ws = parse(src);
    let (graph, _) = build_resource_dag(&ws, &HashMap::new(), &HashMap::new()).unwrap();
    let total = Arc::new(AtomicUsize::new(0));
    let t = Arc::clone(&total);
    let exec: NodeExecutor = Box::new(move |_, node| {
        t.fetch_add(1, Ordering::SeqCst);
        let addr = node.address().to_string();
        Box::pin(async move {
            if addr == "a_b.dep[0]" {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            if fail.contains(&addr.as_str()) {
                anyhow::bail!("boom");
            }
            Ok(None)
        })
    });
    let results = DagWalker::new(4)
        .walk(&graph, Arc::new(exec), WalkMode::Apply)
        .await
        .unwrap();
    let edges = graph.edge_count();
    (total.load(Ordering::SeqCst), results, edges)
}

#[tokio::test]
async fn node_with_several_edges_to_one_dependency_runs_once() {
    let (runs, results, edges) = walk(
        r#"resource "a_b" "dep" { count = 2 }
resource "a_b" "x" {
  one   = a_b.dep[0].id
  again = a_b.dep[0].id
  all   = a_b.dep[*].id
}"#,
        &[],
    )
    .await;
    assert!(edges > 2, "test needs parallel edges, got {}", edges);
    assert_eq!(runs, 3);
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r.status == NodeStatus::Succeeded));
}

#[tokio::test]
async fn dependent_of_two_failed_nodes_is_skipped_once() {
    let (runs, results, _) = walk(
        r#"resource "a_b" "dep" { count = 2 }
resource "a_b" "x" { all = a_b.dep[*].id }"#,
        &["a_b.dep[0]", "a_b.dep[1]"],
    )
    .await;
    assert_eq!(runs, 2);
    let skipped: Vec<_> = results
        .iter()
        .filter(|r| matches!(r.status, NodeStatus::Skipped(_)))
        .collect();
    assert_eq!(skipped.len(), 1, "{:?}", results);
    assert_eq!(results.len(), 3);
    let failed = results.iter().find(|r| r.address == "a_b.dep[1]").unwrap();
    assert_eq!(failed.status, NodeStatus::Failed("boom".into()));
}

#[test]
fn set_elements_match_through_nested_blocks_with_computed_values() {
    let schema = json!({"block_types": [{"type_name": "rule", "nesting": 3, "block": {
        "attributes": [
            {"name": "port", "type": "number", "required": true},
            {"name": "id", "type": "string", "computed": true}
        ],
        "block_types": [{"type_name": "target", "nesting": 2, "block": {"attributes": [
            {"name": "host", "type": "string", "required": true},
            {"name": "ip", "type": "string", "computed": true}
        ]}}]
    }}]});
    let prior = json!({"rule": [
        {"port": 1, "id": "r1", "target": [{"host": "a", "ip": "1.1.1.1"}]},
        {"port": 2, "id": "r2", "target": [{"host": "b", "ip": "2.2.2.2"}]}
    ]});
    let config = json!({"rule": [
        {"port": 2, "id": null, "target": [{"host": "b", "ip": null}]},
        {"port": 1, "id": null, "target": [{"host": "changed", "ip": null}]}
    ]});
    assert_eq!(
        proposed_new(&schema, &prior, &config),
        json!({"rule": [
            {"port": 2, "id": "r2", "target": [{"host": "b", "ip": "2.2.2.2"}]},
            {"port": 1, "id": null, "target": [{"host": "changed", "ip": null}]}
        ]})
    );
}

#[test]
fn cache_paths_and_lock_addresses_are_per_registry_host() {
    let cache = ProviderCache::new("/c".into());
    assert_eq!(
        cache.version_dir("hashicorp", "random", "3.7.2"),
        Path::new("/c/registry.terraform.io/hashicorp/random/3.7.2")
    );
    assert_eq!(
        cache
            .for_host("registry.opentofu.org")
            .version_dir("hashicorp", "random", "3.7.2"),
        Path::new("/c/registry.opentofu.org/hashicorp/random/3.7.2")
    );
}

#[tokio::test]
async fn unsafe_registry_host_is_rejected_before_any_download() {
    let dir = tempfile::tempdir().unwrap();
    let pm = ProviderManager::new(dir.path().to_path_buf());
    for src in ["../evil/x", "..a/evil/x", "a..b/evil/x", "ev il/n/x"] {
        let e = pm.ensure_provider(src, "1.0.0").await.unwrap_err();
        assert!(
            format!("{:#}", e).contains("invalid registry host"),
            "{}: {:#}",
            src,
            e
        );
    }
}

#[test]
fn config_is_checked_against_the_schema() {
    use oxid::executor::engine::check_config_against_schema;
    use std::collections::HashSet;
    let schema = json!({"block": {
        "attributes": [{"name": "name", "type": "string"}, {"name": "tags", "type": ["map", "string"]}],
        "block_types": [
            {"type_name": "rule", "nesting": 2, "block": {"attributes": [{"name": "port", "type": "number"}]}},
            {"type_name": "named", "nesting": 4, "block": {"attributes": [{"name": "v", "type": "string"}]}},
            {"type_name": "timeouts", "nesting": 1, "block": {"attributes": [{"name": "create", "type": "string"}]}}
        ]
    }});
    let ok = json!({
        "name": "a",
        "tags": {"anything": "goes"},
        "rule": [{"port": 1}, {"port": 2}],
        "named": {"x": {"v": "1"}, "y": {"v": "2"}},
        "timeouts": {"create": "5m"}
    });
    let blocks =
        |paths: &[&str]| -> HashSet<String> { paths.iter().map(|p| p.to_string()).collect() };
    check_config_against_schema("t.a", &ok, &blocks(&["rule", "timeouts"]), &schema).unwrap();
    let arg = |name: &str| {
        format!("t.a: Unsupported argument: An argument named \"{name}\" is not expected here.")
    };
    let block = |name: &str| {
        format!("t.a: Unsupported block type: Blocks of type \"{name}\" are not expected here.")
    };
    for (config, paths, expected) in [
        (json!({"bogus": 1}), blocks(&[]), arg("bogus")),
        // `trigers = { a = "1" }`: an object-valued argument, not a block (as in OpenTofu)
        (json!({"trigers": {"a": "1"}}), blocks(&[]), arg("trigers")),
        (json!({"foo": {}}), blocks(&["foo"]), block("foo")),
        (
            json!({"rule": [{"port": 1, "nope": 2}]}),
            blocks(&["rule"]),
            arg("rule.nope"),
        ),
        (
            json!({"rule": {"nope": 2}}),
            blocks(&["rule"]),
            arg("rule.nope"),
        ),
        (
            json!({"rule": {"nope": {}}}),
            blocks(&["rule", "rule.nope"]),
            block("rule.nope"),
        ),
        (
            json!({"rule": {"nope": {}}}),
            blocks(&["rule"]),
            arg("rule.nope"),
        ),
        (
            json!({"named": {"x": {"nope": "1"}}}),
            blocks(&["named"]),
            arg("named.nope"),
        ),
    ] {
        let e = check_config_against_schema("t.a", &config, &paths, &schema).unwrap_err();
        assert_eq!(format!("{e:#}"), expected);
    }
}

/// A provider's warn/error log line (go-hclog JSON) is shown as oxid's own log lines are, its
/// message then its fields as `key=value`, not as raw JSON.
#[test]
fn hclog_lines_show_as_message_and_fields() {
    use oxid::provider::protocol::hclog_text;
    let line = serde_json::json!({
        "@caller": ".../customdiff/force_new.go:32",
        "@level": "warn",
        "@message": "unable to require attribute replacement",
        "@module": "sdk.helper_schema",
        "attribute": "metadata_startup_script",
        "count": 2,
    });
    assert_eq!(
        hclog_text(&line).as_deref(),
        Some(
            r#"unable to require attribute replacement attribute="metadata_startup_script" count=2"#
        )
    );
    // A provider's newlines and terminal escapes are shown escaped, never raw.
    let line = serde_json::json!({
        "@message": "two\nlines \u{1b}[31mred",
        "v": "a\r\n\u{1b}[2J",
    });
    assert_eq!(
        hclog_text(&line).as_deref(),
        Some(r#"two\nlines \u{1b}[31mred v="a\r\n\u{1b}[2J""#)
    );
    assert_eq!(hclog_text(&serde_json::json!({"@level": "warn"})), None);
    assert_eq!(hclog_text(&serde_json::json!("text")), None);
}

/// Provider stderr: the level of go-hclog lines is read without a JSON parse, so only
/// warn/error/fatal lines are parsed.
#[test]
fn hclog_level_reads_the_level_key() {
    use oxid::provider::protocol::hclog_level;
    let line = r#"{"@caller":"/x/y.go:12","@level":"trace","@message":"say \"@level\":\"warn\"","@module":"sdk"}"#;
    assert_eq!(hclog_level(line), Some("trace"));
    assert_eq!(
        hclog_level(r#"{"@level":"error","@message":"boom"}"#),
        Some("error")
    );
    // Not hclog JSON: left to the full check
    assert_eq!(hclog_level(r#"panic: "@level":"debug""#), None);
    assert_eq!(hclog_level(r#"{"@message":"no level"}"#), None);
    assert_eq!(hclog_level(r#"{"@level":"unterminated}"#), None);
    assert_eq!(hclog_level(r#"{"@level":"debug" and then not JSON"#), None);
    assert_eq!(
        hclog_level(r#"{"0":{"@level":"debug"},"@level":"error"}"#),
        None
    );
}

/// Write-only attributes (`write_only` in the schema) are nulled wherever the schema puts them,
/// in nested blocks and nested attributes too, and the paths that held a value are named as
/// OpenTofu names them in "Invalid provider response".
#[test]
fn write_only_attributes_are_nulled_at_any_depth() {
    let wo = json!({"name": "secret", "type": "string", "optional": true, "write_only": true});
    let schema = json!({
        "attributes": [
            wo,
            {"name": "name", "type": "string", "optional": true},
            {"name": "items", "nested_type": {"nesting": 2, "attributes": [wo]}},
        ],
        "block_types": [
            {"type_name": "single", "nesting": 1, "block": {"attributes": [wo]}},
            {"type_name": "map", "nesting": 4, "block": {"attributes": [wo]}},
        ],
    });
    assert_eq!(write_only_names(&schema), ["secret"]);
    let mut v = json!({
        "secret": "s1",
        "name": "n",
        "items": [{"secret": null}, {"secret": "s2"}],
        "single": {"secret": "s3"},
        "map": {"k": {"secret": "s4"}},
    });
    let held = take_write_only(&schema, &mut v);
    assert_eq!(
        held,
        [
            ".secret",
            ".items[1].secret",
            ".single.secret",
            ".map[\"k\"].secret"
        ]
    );
    assert_eq!(
        v,
        json!({
            "secret": null,
            "name": "n",
            "items": [{"secret": null}, {"secret": null}],
            "single": {"secret": null},
            "map": {"k": {"secret": null}},
        })
    );
    assert!(take_write_only(&schema, &mut v).is_empty());

    // A configuration holds a list block written once as a bare object.
    let schema = json!({"block_types": [
        {"type_name": "rule", "nesting": 2, "block": {"attributes": [wo]}},
    ]});
    let mut config = json!({"rule": {"secret": "s5"}});
    assert_eq!(take_write_only(&schema, &mut config), [".rule[0].secret"]);
    assert_eq!(config, json!({"rule": {"secret": null}}));
}
