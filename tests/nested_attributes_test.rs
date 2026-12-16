//! Protocol 6 nested attributes: schema parsing, padding, proposed new state, encoding.

use std::collections::HashSet;

use oxid::cty::Type;
use oxid::executor::engine::{decode_config, schema_version_of};
use oxid::executor::objchange::proposed_new;
use oxid::provider::protocol::{decode_msgpack_json, encode_json_msgpack, ProviderSchema};
use oxid::provider::tfplugin6::schema::{object::NestingMode, Attribute, Block, Object};
use oxid::provider::tfplugin6::{get_provider_schema, Schema};
use oxid::provider::ProtocolVersion;
use prost::Message;
use serde_json::{json, Value};

fn attr(name: &str, cty: &str, required: bool, computed: bool) -> Attribute {
    Attribute {
        name: name.into(),
        r#type: cty.as_bytes().to_vec(),
        required,
        optional: !required && !computed,
        computed,
        ..Default::default()
    }
}

fn nested(name: &str, nesting: NestingMode, attributes: Vec<Attribute>) -> Attribute {
    Attribute {
        name: name.into(),
        nested_type: Some(Object {
            attributes,
            nesting: nesting as i32,
            ..Default::default()
        }),
        optional: true,
        ..Default::default()
    }
}

/// A resource schema as a plugin-framework provider serves it, through the same decode path
/// as the on-disk schema cache.
fn schema() -> Value {
    (*provider_schema().resource("x_thing").unwrap()).clone()
}

/// The implied type of `x_thing`, as the codec encodes it with.
fn implied() -> Type {
    provider_schema().resource_type("x_thing").unwrap()
}

fn provider_schema() -> ProviderSchema {
    let kv = || {
        vec![
            attr("key", "\"string\"", true, false),
            attr("value", "\"string\"", true, false),
        ]
    };
    let resource = Schema {
        version: 2,
        block: Some(Block {
            attributes: vec![
                attr("name", "\"string\"", true, false),
                attr("id", "\"string\"", false, true),
                nested("tags", NestingMode::List, kv()),
                nested(
                    "settings",
                    NestingMode::Single,
                    vec![
                        attr("mode", "\"string\"", false, false),
                        attr("arn", "\"string\"", false, true),
                        nested(
                            "limits",
                            NestingMode::Map,
                            vec![attr("max", "\"number\"", true, false)],
                        ),
                    ],
                ),
                nested(
                    "rules",
                    NestingMode::Set,
                    vec![
                        attr("port", "\"number\"", true, false),
                        attr("rule_id", "\"string\"", false, true),
                    ],
                ),
            ],
            ..Default::default()
        }),
    };
    let response = get_provider_schema::Response {
        resource_schemas: [("x_thing".to_string(), resource)].into(),
        ..Default::default()
    };
    ProviderSchema::decode(ProtocolVersion::V6, &response.encode_to_vec()).unwrap()
}

fn decode(config: &Value) -> anyhow::Result<Value> {
    decode_config(config, &schema(), Some(&HashSet::new()))
}

fn attribute<'a>(schema: &'a Value, name: &str) -> &'a Value {
    schema["block"]["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["name"] == name)
        .unwrap()
}

#[test]
fn nested_attributes_get_their_implied_cty_type() {
    let s = schema();
    assert_eq!(schema_version_of(&s), Some(2));
    let kv = json!(["object", {"key": "string", "value": "string"}]);
    assert_eq!(attribute(&s, "tags")["type"], json!(["list", kv]));
    assert_eq!(attribute(&s, "tags")["nested_type"]["nesting"], 2);
    assert_eq!(
        attribute(&s, "settings")["type"],
        json!(["object", {
            "mode": "string",
            "arn": "string",
            "limits": ["map", ["object", {"max": "number"}]]
        }])
    );
    assert_eq!(
        attribute(&s, "rules")["type"],
        json!(["set", ["object", {"port": "number", "rule_id": "string"}]])
    );
    // Plain attributes are unchanged
    assert_eq!(attribute(&s, "name")["type"], json!("string"));
    assert_eq!(attribute(&s, "name")["nested_type"], Value::Null);
}

#[test]
fn nested_attributes_imply_object_types() {
    let kv = "[\"object\",{\"key\":\"string\",\"value\":\"string\"}]";
    let rule = "[\"object\",{\"port\":\"number\",\"rule_id\":\"string\"}]";
    let settings = "[\"object\",{\"arn\":\"string\",\"limits\":[\"map\",[\"object\",{\"max\":\"number\"}]],\"mode\":\"string\"}]";
    assert_eq!(
        implied().to_json().to_string(),
        format!(
            "[\"object\",{{\"id\":\"string\",\"name\":\"string\",\"rules\":[\"set\",{rule}],\"settings\":{settings},\"tags\":[\"list\",{kv}]}}]"
        )
    );
}

#[test]
fn config_inside_nested_attributes_is_padded_and_converted() {
    let config = json!({
        "name": "a",
        "tags": [{"key": "env", "value": "prod"}],
        "settings": {"mode": "fast", "limits": {"cpu": {"max": "2"}}},
        "rules": [{"port": "443"}]
    });
    let full = decode(&config).unwrap();
    assert_eq!(
        full,
        json!({
            "name": "a",
            "id": null,
            "tags": [{"key": "env", "value": "prod"}],
            "settings": {"mode": "fast", "arn": null, "limits": {"cpu": {"max": 2}}},
            "rules": [{"port": 443, "rule_id": null}]
        })
    );
    // Unset nested attributes are null (not empty collections: they are attributes)
    let unset = decode(&json!({"name": "a"})).unwrap();
    assert_eq!(unset["tags"], Value::Null);
    assert_eq!(unset["settings"], Value::Null);

    // Encoded as msgpack maps/arrays with every attribute key, which cty decodes with the
    // implied object/list/set/map types.
    let bytes = encode_json_msgpack(&full, &implied()).unwrap();
    let raw: rmpv::Value = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
    let settings = raw
        .as_map()
        .unwrap()
        .iter()
        .find(|(k, _)| k.as_str() == Some("settings"))
        .unwrap()
        .1
        .as_map()
        .unwrap();
    let keys: Vec<_> = settings.iter().filter_map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys.len(), 3);
    assert!(["mode", "arn", "limits"].iter().all(|k| keys.contains(k)));
    assert_eq!(decode_msgpack_json(&bytes, &implied()).unwrap(), full);
}

#[test]
fn nested_attributes_need_their_required_attributes() {
    // `key` and `value` are required inside `tags`; optional and computed ones may be left out
    let e = decode(&json!({"name": "a", "tags": [{"key": "env"}]})).unwrap_err();
    assert_eq!(
        format!("{e:#}"),
        "Inappropriate value for attribute \"tags\": element 0: attribute \"value\" is required."
    );
    // A block is not an element of a nested attribute (no blocktoattr)
    let blocks: HashSet<String> = ["tags".to_string()].into();
    let e = decode_config(
        &json!({"name": "a", "tags": {"key": "env", "value": "prod"}}),
        &schema(),
        Some(&blocks),
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").starts_with("Unsupported block type"),
        "{e:#}"
    );
}

#[test]
fn computed_values_inside_nested_attributes_keep_their_prior_value() {
    let s = schema();
    let block = &s["block"];
    let prior = json!({
        "name": "a", "id": "i-1",
        "tags": [{"key": "env", "value": "prod"}],
        "settings": {"mode": "fast", "arn": "arn:1", "limits": {"cpu": {"max": 2}}},
        "rules": [{"port": 80, "rule_id": "r80"}, {"port": 443, "rule_id": "r443"}]
    });
    let config = json!({
        "name": "a", "id": null,
        "tags": [{"key": "env", "value": "prod"}],
        "settings": {"mode": "fast", "arn": null, "limits": {"cpu": {"max": 2}}},
        "rules": [{"port": 443, "rule_id": null}, {"port": 22, "rule_id": null}]
    });
    assert_eq!(
        proposed_new(block, &prior, &config),
        json!({
            "name": "a", "id": "i-1",
            "tags": [{"key": "env", "value": "prod"}],
            "settings": {"mode": "fast", "arn": "arn:1", "limits": {"cpu": {"max": 2}}},
            // set elements pair by configured values; new ones stay as configured
            "rules": [{"port": 443, "rule_id": "r443"}, {"port": 22, "rule_id": null}]
        })
    );
    // An unchanged config against its prior proposes exactly the prior (no perpetual diff)
    let same = json!({
        "name": "a", "id": null,
        "tags": [{"key": "env", "value": "prod"}],
        "settings": {"mode": "fast", "arn": null, "limits": {"cpu": {"max": 2}}},
        "rules": [{"port": 80, "rule_id": null}, {"port": 443, "rule_id": null}]
    });
    assert_eq!(proposed_new(block, &prior, &same), prior);
    // A removed nested attribute stays removed
    let removed = json!({"name": "a", "id": null, "tags": null, "settings": null, "rules": null});
    assert_eq!(
        proposed_new(block, &prior, &removed),
        json!({"name": "a", "id": "i-1", "tags": null, "settings": null, "rules": null})
    );
}

#[test]
fn removed_optional_computed_nested_attribute_with_configured_values_is_removed() {
    let block = json!({"attributes": [{
        "name": "settings", "computed": true, "optional": true,
        "nested_type": {"nesting": 1, "attributes": [
            {"name": "mode", "type": "string", "optional": true},
            {"name": "arn", "type": "string", "computed": true}
        ]},
        "type": ["object", {"mode": "string", "arn": "string"}]
    }]});
    // The prior holds a configured value: removing it from config is a change
    let prior = json!({"settings": {"mode": "fast", "arn": "arn:1"}});
    assert_eq!(
        proposed_new(&block, &prior, &json!({"settings": null})),
        json!({"settings": null})
    );
    // Only computed values inside: the provider chose them, keep them
    let prior = json!({"settings": {"mode": null, "arn": "arn:1"}});
    assert_eq!(
        proposed_new(&block, &prior, &json!({"settings": null})),
        prior
    );
}

#[test]
fn computed_nested_attribute_left_null_keeps_prior() {
    let block = json!({"attributes": [{
        "name": "status", "computed": true, "optional": true,
        "nested_type": {"nesting": 1, "attributes": [{"name": "s", "type": "string", "computed": true}]},
        "type": ["object", {"s": "string"}]
    }]});
    let prior = json!({"status": {"s": "ok"}});
    assert_eq!(
        proposed_new(&block, &prior, &json!({"status": null})),
        prior
    );
}
