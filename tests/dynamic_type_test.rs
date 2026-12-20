//! Dynamically typed attributes (design 0002, 4.8): values at a `dynamic` schema position keep
//! their type through the msgpack codec, oxid's JSON (plans, rows), configuration decoding,
//! `terraform_data` and `state export`, as OpenTofu 1.11.5 keeps them.

#[cfg(feature = "postgres")]
mod common;
#[path = "common/tofu.rs"]
mod tofu;

use std::collections::HashSet;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use oxid::cty::number::Number;
use oxid::cty::{json, msgpack, Type, Value};
use oxid::executor::builtin_provider;
use oxid::executor::engine::ConfigSpec;
use oxid::executor::unknown::UNKNOWN_SENTINEL;

fn s(x: &str) -> Value {
    Value::string(x)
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

fn list(elem: Type, items: Vec<Value>) -> Value {
    Value::list(elem, items).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Values in a dynamic position as go-cty v1.16.2 (OpenTofu 1.11.5's) writes them:
/// `msgpack.Marshal(v, cty.DynamicPseudoType)` in hex, and `ctyjson.Marshal` (state's form)
/// of the wholly known ones. Captured with a Go program against go-cty itself.
fn go_cty_cases() -> Vec<(&'static str, Value, &'static str, &'static str)> {
    let map = Value::map(Type::String, [("a".to_string(), s("1"))].into()).unwrap();
    vec![
        (
            "string",
            s("hello"),
            "92c40822737472696e6722a568656c6c6f",
            r#"{"value":"hello","type":"string"}"#,
        ),
        (
            "number",
            int(42),
            "92c408226e756d626572222a",
            r#"{"value":42,"type":"number"}"#,
        ),
        (
            "bool",
            Value::Bool(true),
            "92c40622626f6f6c22c3",
            r#"{"value":true,"type":"bool"}"#,
        ),
        (
            "list",
            list(Type::String, vec![s("a"), s("b")]),
            "92c4115b226c697374222c22737472696e67225d92a161a162",
            r#"{"value":["a","b"],"type":["list","string"]}"#,
        ),
        (
            "set",
            Value::set(Type::String, vec![s("a")]).unwrap(),
            "92c4105b22736574222c22737472696e67225d91a161",
            r#"{"value":["a"],"type":["set","string"]}"#,
        ),
        (
            "map",
            map,
            "92c4105b226d6170222c22737472696e67225d81a161a131",
            r#"{"value":{"a":"1"},"type":["map","string"]}"#,
        ),
        (
            "tuple",
            Value::tuple(vec![s("a"), int(1)]),
            "92c41d5b227475706c65222c5b22737472696e67222c226e756d626572225d5d92a16101",
            r#"{"value":["a",1],"type":["tuple",["string","number"]]}"#,
        ),
        (
            "object",
            obj(&[
                ("a", s("x")),
                ("l", list(Type::Bool, vec![Value::Bool(true)])),
            ]),
            "92c42d5b226f626a656374222c7b2261223a22737472696e67222c226c223a5b226c697374222c\
             22626f6f6c225d7d5d82a161a178a16c91c3",
            r#"{"value":{"a":"x","l":[true]},"type":["object",{"a":"string","l":["list","bool"]}]}"#,
        ),
        ("null_dynamic", Value::null(Type::Dynamic), "c0", "null"),
        (
            "null_string",
            Value::null(Type::String),
            "92c40822737472696e6722c0",
            r#"{"value":null,"type":"string"}"#,
        ),
        (
            "unknown_dynamic",
            Value::unknown(Type::Dynamic),
            "d40000",
            "",
        ),
        (
            "unknown_list",
            Value::unknown(Type::list(Type::String)),
            "92c4115b226c697374222c22737472696e67225dd40000",
            "",
        ),
        (
            "object_with_unknown",
            obj(&[("a", Value::unknown(Type::String))]),
            "92c4195b226f626a656374222c7b2261223a22737472696e67227d5d81a161d40000",
            "",
        ),
    ]
}

/// The msgpack codec writes a dynamic value as `[type JSON, value]` byte for byte as go-cty,
/// and reads it back with its type; cty's JSON writes `{"value", "type"}` as go-cty.
#[test]
fn test_dynamic_values_match_go_cty() {
    for (name, v, mp, cty_json) in go_cty_cases() {
        let bytes = msgpack::encode(&v, &Type::Dynamic).unwrap();
        assert_eq!(hex(&bytes), mp, "{name}: msgpack");
        let back = msgpack::decode(&bytes, &Type::Dynamic).unwrap();
        assert_eq!(back, v, "{name}: decoded");
        assert_eq!(back.ty(), v.ty(), "{name}: type");
        if !cty_json.is_empty() {
            let text = json::encode(&v, &Type::Dynamic).unwrap();
            assert_eq!(text, cty_json, "{name}: cty JSON");
            assert_eq!(json::decode(&text, &Type::Dynamic).unwrap(), v, "{name}");
        }
    }
    // Inside an object type, as a provider schema implies it (azapi's `body`).
    let ty = Type::object(
        [
            ("body".to_string(), Type::Dynamic),
            ("name".to_string(), Type::String),
        ]
        .into(),
    );
    let inner = Value::map(Type::String, [("k".to_string(), s("v"))].into()).unwrap();
    let v = obj(&[("body", obj(&[("p", inner)])), ("name", s("n"))]);
    let bytes = msgpack::encode(&v, &ty).unwrap();
    assert_eq!(
        hex(&bytes),
        "82a4626f647992c4215b226f626a656374222c7b2270223a5b226d6170222c22737472696e67225d7d5d81\
         a17081a16ba176a46e616d65a16e"
    );
    assert_eq!(msgpack::decode(&bytes, &ty).unwrap(), v);
}

/// oxid's JSON keeps every dynamic value's type (unknowns and typed nulls too), so plans,
/// journals and rows read it back as it was; a null or unknown of no type stays plain.
#[test]
fn test_oxid_json_keeps_dynamic_types() {
    for (name, v, _, _) in go_cty_cases() {
        let (j, _) = json::to_oxid_json(&v, &Type::Dynamic).unwrap();
        assert_eq!(
            json::wrapped_json(&j).is_some(),
            v.ty() != Type::Dynamic,
            "{name}: {j}"
        );
        let back = json::from_oxid_json(&j, &Type::Dynamic).unwrap();
        assert_eq!(back, v, "{name}");
        assert_eq!(back.ty(), v.ty(), "{name}: type");
    }
    // Written alike known or not (an approved plan is compared with apply's by its form).
    let known = json::to_oxid_json(&obj(&[("a", s("x"))]), &Type::Dynamic)
        .unwrap()
        .0;
    let unknown = json::to_oxid_json(&obj(&[("a", Value::unknown(Type::String))]), &Type::Dynamic)
        .unwrap()
        .0;
    assert_eq!(known[json::TYPED_KEY][0], unknown[json::TYPED_KEY][0]);
    // Shown as Terraform shows it, and exported in cty's form.
    let mut shown = known.clone();
    json::strip_wrappers(&mut shown);
    assert_eq!(shown, serde_json::json!({"a": "x"}));
}

/// A schema with dynamic attributes at the top and in a nested block: decoding with the
/// configuration's typed value keeps `tolist`/`toset`/`tomap` there, which the JSON alone does
/// not hold, and the result goes to the provider with that type.
#[test]
fn test_configuration_keeps_dynamic_types() {
    let schema = serde_json::json!({"block": {
        "attributes": [
            {"name": "body", "type": "dynamic", "optional": true},
            {"name": "tags", "type": ["map", "string"], "optional": true}
        ],
        "block_types": [{"type_name": "rule", "nesting": 2, "block": {
            "attributes": [{"name": "v", "type": "dynamic", "optional": true}]
        }}]
    }});
    let spec = ConfigSpec::new(&schema).unwrap().unwrap();
    let set = Value::set(Type::String, vec![s("a")]).unwrap();
    let typed = obj(&[
        ("body", obj(&[("l", list(Type::String, vec![s("x")]))])),
        ("tags", obj(&[("k", s("v"))])),
        ("rule", Value::tuple(vec![obj(&[("v", set.clone())])])),
    ]);
    let config = oxid::executor::eval::to_json(&typed).unwrap();
    let blocks: HashSet<String> = ["rule".to_string()].into();
    let decoded = spec.decode(&config, Some(&typed), Some(&blocks)).unwrap();
    let body = json::from_oxid_json(&decoded["body"], &Type::Dynamic).unwrap();
    assert_eq!(
        body.ty(),
        Type::object([("l".to_string(), Type::list(Type::String))].into())
    );
    let v = json::from_oxid_json(&decoded["rule"][0]["v"], &Type::Dynamic).unwrap();
    assert_eq!(v, set);
    // Not a dynamic attribute: converted to its type, plain.
    assert_eq!(decoded["tags"], serde_json::json!({"k": "v"}));
    // Without the typed value (JSON only) a list reads as a tuple, as before.
    let untyped = spec.decode(&config, None, Some(&blocks)).unwrap();
    let body = json::from_oxid_json(&untyped["body"], &Type::Dynamic).unwrap();
    assert!(matches!(body.ty(), Type::Object(o) if matches!(o.attrs["l"], Type::Tuple(_))));

    // Through the provider codec: msgpack `[type, value]` and back with the type.
    let ty = Type::object(
        [
            ("body".to_string(), Type::Dynamic),
            ("tags".to_string(), Type::map(Type::String)),
            (
                "rule".to_string(),
                Type::list(Type::object([("v".to_string(), Type::Dynamic)].into())),
            ),
        ]
        .into(),
    );
    let bytes = oxid::provider::protocol::encode_json_msgpack(&decoded, &ty).unwrap();
    let back = oxid::provider::protocol::decode_msgpack_json(&bytes, &ty).unwrap();
    assert_eq!(back, decoded);
}

/// `terraform_data` plans `output` as an unknown of `input`'s type (null for a null input),
/// compares values with their types, and applies `output` as `input`.
#[test]
fn test_terraform_data_keeps_types() {
    let wrapped = |v: &Value| json::to_oxid_json(v, &Type::Dynamic).unwrap().0;
    let l = list(Type::String, vec![s("a")]);
    let proposed = serde_json::json!({"id": null, "input": wrapped(&l), "output": null,
        "triggers_replace": null});
    let planned = builtin_provider::plan("terraform_data", None, Some(&proposed))
        .unwrap()
        .planned_state
        .unwrap();
    let output = json::from_oxid_json(&planned["output"], &Type::Dynamic).unwrap();
    assert_eq!(output, Value::unknown(Type::list(Type::String)));
    let applied = builtin_provider::apply("terraform_data", Some(&planned))
        .unwrap()
        .new_state
        .unwrap();
    assert_eq!(applied["output"], wrapped(&l));
    assert_eq!(applied["id"].as_str().map(str::len), Some(36));

    // No change for the same value and type; an update for another type of the same
    // elements (cty's `RawEquals`), whose output is unknown of the new type.
    let again = builtin_provider::plan("terraform_data", Some(&applied), Some(&applied))
        .unwrap()
        .planned_state
        .unwrap();
    assert_eq!(again, applied);
    let as_set = Value::set(Type::String, vec![s("a")]).unwrap();
    let mut changed = applied.clone();
    changed["input"] = wrapped(&as_set);
    let planned = builtin_provider::plan("terraform_data", Some(&applied), Some(&changed))
        .unwrap()
        .planned_state
        .unwrap();
    assert_eq!(
        json::from_oxid_json(&planned["output"], &Type::Dynamic).unwrap(),
        Value::unknown(Type::set(Type::String))
    );
    // A null input: a new object's output is that null; an update to null is unknown.
    let mut null_input = proposed.clone();
    null_input["input"] = serde_json::Value::Null;
    let planned = builtin_provider::plan("terraform_data", None, Some(&null_input))
        .unwrap()
        .planned_state
        .unwrap();
    assert_eq!(planned["output"], serde_json::Value::Null);
    let mut to_null = applied.clone();
    to_null["input"] = serde_json::Value::Null;
    let planned = builtin_provider::plan("terraform_data", Some(&applied), Some(&to_null))
        .unwrap()
        .planned_state
        .unwrap();
    assert_eq!(planned["output"], serde_json::json!(UNKNOWN_SENTINEL));
}

/// A stored state's dynamic values in cty's form for an export: with their type, or their
/// JSON's type for a value an earlier version stored plain; nulls stay null.
#[test]
fn test_stored_dynamic_values_export_in_cty_form() {
    let ty = Type::object(
        [
            ("id".to_string(), Type::String),
            ("input".to_string(), Type::Dynamic),
            ("output".to_string(), Type::Dynamic),
            ("triggers_replace".to_string(), Type::Dynamic),
        ]
        .into(),
    );
    let l = json::to_oxid_json(&list(Type::String, vec![s("a")]), &Type::Dynamic)
        .unwrap()
        .0;
    let mut state = serde_json::json!({"id": "x", "input": l, "output": {"a": 1},
        "triggers_replace": null});
    oxid::provider::protocol::dynamic_values_as_cty(&mut state, &ty).unwrap();
    assert_eq!(
        state,
        serde_json::json!({
            "id": "x",
            "input": {"value": ["a"], "type": ["list", "string"]},
            "output": {"value": {"a": 1}, "type": ["object", {"a": "number"}]},
            "triggers_replace": null
        })
    );
}

/// An `ignore_changes` path inside a dynamic value (`body.properties.a`, as azapi users write
/// it) keeps that part of the stored value, through the type it is written with.
#[test]
fn test_ignore_changes_paths_inside_dynamic_values() {
    use oxid::executor::engine::apply_ignore_changes;
    let wrapped = |v: &Value| json::to_oxid_json(v, &Type::Dynamic).unwrap().0;
    let body = |a: &str| obj(&[("properties", obj(&[("a", s(a)), ("b", s("x"))]))]);
    let config = serde_json::json!({"body": wrapped(&body("new"))});
    let prior = serde_json::json!({"body": wrapped(&body("old"))});
    let kept = apply_ignore_changes(&config, &prior, &["body.properties.a".to_string()]);
    assert_eq!(kept, prior);
    let other = apply_ignore_changes(&config, &prior, &["body.properties.c".to_string()]);
    assert_eq!(other, config);
}

/// The part an `ignore_changes` path keeps gives the dynamic value its type: more or fewer
/// attributes, a longer list (the cold review's cases; OpenTofu keeps the prior part as is).
#[test]
fn test_ignore_changes_retypes_dynamic_values() {
    use oxid::executor::engine::apply_ignore_changes;
    let wrapped = |v: &Value| json::to_oxid_json(v, &Type::Dynamic).unwrap().0;
    let read = |j: &serde_json::Value| json::from_oxid_json(j, &Type::Dynamic).unwrap();
    let ignore = ["input.a".to_string()];
    let with = |a: Value| obj(&[("a", a), ("b", s("d"))]);
    let cases = [
        (obj(&[("k", s("v"))]), obj(&[("k", s("v")), ("j", s("w"))])),
        (obj(&[("k", s("v")), ("j", s("w"))]), obj(&[("k", s("v"))])),
        (
            list(Type::String, vec![s("a")]),
            list(Type::String, vec![s("a"), s("b")]),
        ),
    ];
    for (config_a, prior_a) in cases {
        let config = serde_json::json!({"input": wrapped(&with(config_a))});
        let prior = serde_json::json!({"input": wrapped(&with(prior_a.clone()))});
        let kept = apply_ignore_changes(&config, &prior, &ignore);
        assert_eq!(read(&kept["input"]), with(prior_a));
    }
    // A row an earlier version stored plain: its part, by its JSON's type.
    let config = serde_json::json!({"input": wrapped(&with(s("new")))});
    let prior = serde_json::json!({"input": {"a": "old", "b": "d"}});
    let kept = apply_ignore_changes(&config, &prior, &ignore);
    assert_eq!(read(&kept["input"]), with(s("old")));
}

/// Values written with their types compare with them (cty's `RawEquals`), one stored plain by
/// an earlier version by its value; the approved-plan check looks into dynamic values.
#[test]
fn test_dynamic_values_compare_with_their_types() {
    use oxid::executor::engine::same_values;
    use oxid::executor::unknown::known_values_match;
    let wrapped = |v: &Value| json::to_oxid_json(v, &Type::Dynamic).unwrap().0;
    let l = wrapped(&list(Type::String, vec![s("a")]));
    let st = wrapped(&Value::set(Type::String, vec![s("a")]).unwrap());
    assert!(!same_values(&l, &st));
    assert!(
        same_values(&l, &serde_json::json!(["a"])),
        "a row stored plain"
    );
    assert!(same_values(
        &wrapped(&Value::null(Type::String)),
        &serde_json::Value::Null
    ));
    // `terraform_data`: a row stored plain plans no change; a change of type replaces.
    let row = serde_json::json!({"id": "i", "input": ["a"], "output": ["a"],
        "triggers_replace": ["t"]});
    let mut config = row.clone();
    config["input"] = l.clone();
    config["triggers_replace"] = wrapped(&list(Type::String, vec![s("t")]));
    let p = builtin_provider::plan("terraform_data", Some(&row), Some(&config)).unwrap();
    assert!(p.requires_replace.is_empty());
    assert_eq!(p.planned_state.unwrap()["output"], row["output"]);
    let mut stored = config.clone();
    stored["output"] = l.clone();
    let mut retyped = stored.clone();
    retyped["triggers_replace"] = wrapped(&Value::set(Type::String, vec![s("t")]).unwrap());
    let p = builtin_provider::plan("terraform_data", Some(&stored), Some(&retyped)).unwrap();
    assert_eq!(p.requires_replace, ["triggers_replace"]);
    let paths = oxid::executor::engine::replace_paths(
        Some(&stored),
        p.planned_state.as_ref(),
        &p.requires_replace,
    );
    assert_eq!(paths, ["triggers_replace"]);
    // Approved with an unknown part: the known parts must still match.
    let approved = wrapped(&obj(&[("a", Value::unknown(Type::String)), ("b", s("x"))]));
    let same = wrapped(&obj(&[("a", s("1")), ("b", s("x"))]));
    let changed = wrapped(&obj(&[("a", s("1")), ("b", s("y"))]));
    assert!(known_values_match(&approved, &same));
    assert!(!known_values_match(&approved, &changed));
    assert!(!known_values_match(&l, &st));
}

/// `ignore_changes` with a string index into a dynamic value, as OpenTofu 1.11.5's
/// `processIgnoreChangesIndividual` (checked with `tofu plan`): the last step into an object
/// ignores the whole object; a step in the middle into an object ignores nothing; into a map
/// it names the element.
#[test]
fn test_ignore_changes_string_indexes_in_dynamic_values() {
    use oxid::executor::engine::apply_ignore_changes;
    let wrapped = |v: &Value| json::to_oxid_json(v, &Type::Dynamic).unwrap().0;
    let read = |j: &serde_json::Value| json::from_oxid_json(j, &Type::Dynamic).unwrap();
    let prior_v = obj(&[("a", s("1")), ("b", list(Type::String, vec![s("x")]))]);
    let config_v = obj(&[
        ("a", int(2)),
        ("b", list(Type::String, vec![s("y"), s("z")])),
        ("c", Value::Bool(true)),
    ]);
    let prior = serde_json::json!({"input": wrapped(&prior_v)});
    let config = serde_json::json!({"input": wrapped(&config_v)});
    let ignore = |p: &str| read(&apply_ignore_changes(&config, &prior, &[p.to_string()])["input"]);
    assert_eq!(ignore(r#"input["a"]"#), prior_v, "tofu: No changes");
    assert_eq!(ignore(r#"input["b"][0]"#), config_v, "tofu: b replaced");
    let mut kept = config_v.clone();
    if let Value::Object(m) = &mut kept {
        let mut m2 = (**m).clone();
        m2.insert("a".into(), s("1"));
        kept = Value::object(m2);
    }
    assert_eq!(ignore("input.a"), kept);
    // Into a map: the element.
    let map = |v: &str| {
        Value::map(
            Type::String,
            [("k".into(), s(v)), ("j".into(), s(v))].into(),
        )
        .unwrap()
    };
    let prior = serde_json::json!({"m": wrapped(&map("old"))});
    let config = serde_json::json!({"m": wrapped(&map("new"))});
    let kept = apply_ignore_changes(&config, &prior, &[r#"m["k"]"#.to_string()]);
    let want = Value::map(
        Type::String,
        [("k".into(), s("old")), ("j".into(), s("new"))].into(),
    )
    .unwrap();
    assert_eq!(read(&kept["m"]), want);
}

/// A typed null in a dynamic position is null to ProposedNew (cty's `IsNull`): an optional and
/// computed attribute keeps its prior value.
#[test]
fn test_typed_null_dynamic_config_keeps_the_prior_value() {
    let schema = serde_json::json!({"block": {"attributes": [
        {"name": "body", "type": "dynamic", "optional": true, "computed": true}
    ]}});
    let null_typed = json::to_oxid_json(&Value::null(Type::object([].into())), &Type::Dynamic)
        .unwrap()
        .0;
    assert!(json::wrapped_json(&null_typed).is_some());
    let prior = serde_json::json!({"body": {"a": 1}});
    for config in [
        serde_json::json!({"body": null}),
        serde_json::json!({ "body": null_typed }),
    ] {
        let proposed = oxid::executor::engine::proposed_state(Some(&schema), &prior, &config, &[]);
        assert_eq!(proposed, prior, "{config}");
    }
}

// ─── end to end, with OpenTofu ─────────────────────────────────────────────────

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// oxid's stdout and stderr; it must succeed.
fn oxid(dir: &Path, args: &[&str]) -> String {
    let o = run(dir, args);
    let t = text(&o);
    assert!(o.status.success(), "oxid {args:?} failed:\n{t}");
    t
}

/// oxid's stdout alone (JSON); it must succeed.
fn stdout(dir: &Path, args: &[&str]) -> String {
    let o = run(dir, args);
    assert!(o.status.success(), "oxid {args:?} failed:\n{}", text(&o));
    String::from_utf8_lossy(&o.stdout).to_string()
}

fn run(dir: &Path, args: &[&str]) -> Output {
    run_env(dir, args, &[])
}

fn run_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

/// A mark inside a dynamic value that `ignore_changes` keeps stays on its part: `nonsensitive`
/// of the whole value still refuses the output, as `tofu apply` does ("Output refers to
/// sensitive values"); the second cold review found it shown.
#[test]
fn test_marks_kept_by_ignore_changes_stay_inside_dynamic_values() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = r#"
resource "terraform_data" "a" {
  input = { a = sensitive("s3cr3t"), b = "p" }
  lifecycle { ignore_changes = [input] }
}
"#;
    std::fs::write(d.join("main.tf"), config).unwrap();
    oxid(d, &["init"]);
    oxid(d, &["apply", "--auto-approve"]);
    let output = "output \"o\" { value = nonsensitive(terraform_data.a.input) }\n";
    std::fs::write(d.join("main.tf"), format!("{config}{output}")).unwrap();
    let o = run(d, &["apply", "--auto-approve"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(!t.contains("s3cr3t"), "{t}");
}

const TERRAFORM_DATA: &str = r#"
resource "terraform_data" "obj" {
  input = { a = "x", b = 1, c = [1, 2], d = { k = "v" } }
}
resource "terraform_data" "lst" { input = tolist(["a", "b"]) }
resource "terraform_data" "mp" { input = tomap({ a = "1" }) }
resource "terraform_data" "st" { input = toset(["a"]) }
resource "terraform_data" "str" { input = "hello" }
resource "terraform_data" "nul" { input = null }
resource "terraform_data" "trig" {
  triggers_replace = { x = "y" }
  input            = { n = 1, l = tolist([true]) }
}
output "o" { value = terraform_data.obj.output }
"#;

/// `terraform_data` as OpenTofu 1.11.5 runs it (`tofu plan`, `tofu show -json`, its state):
/// the plan shows dynamic maps and objects as objects; plan JSON gives an unknown `output`
/// its type's sensitive shape; state export writes `{"value", "type"}`; the state applied
/// plans no changes with oxid and with `tofu plan`.
#[test]
fn test_terraform_data_matches_opentofu() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), TERRAFORM_DATA).unwrap();
    oxid(d, &["init"]);
    let plan = oxid(d, &["plan", "--out", "p"]);
    // Captured from `tofu plan` of the same configuration.
    for block in [
        "      + input  = {\n          + a = \"1\"\n        }\n",
        "      + input  = {\n          + a = \"x\"\n          + b = 1\n          + c = [\n              \
         + 1,\n              + 2,\n            ]\n          + d = {\n              + k = \"v\"\n\
         \x20           }\n        }\n",
        "      + triggers_replace = {\n          + x = \"y\"\n        }\n",
    ] {
        assert!(plan.contains(block), "{block}\n{plan}");
    }
    let shown: serde_json::Value = {
        let out = stdout(d, &["show", "--json", "p"]);
        serde_json::from_str(&out[out.find('{').unwrap()..]).unwrap()
    };
    let change = |name: &str| {
        shown["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()["change"]
            .clone()
    };
    // `tofu show -json`: an unknown output of a list or set is `[]`, of a map or object
    // `{}`, of a primitive left out.
    assert_eq!(
        change("lst")["after_sensitive"],
        serde_json::json!({"input": [false, false], "output": []})
    );
    assert_eq!(
        change("mp")["after_sensitive"],
        serde_json::json!({"input": {}, "output": {}})
    );
    assert_eq!(
        change("obj")["after_sensitive"],
        serde_json::json!({"input": {"c": [false, false], "d": {}}, "output": {}})
    );
    assert_eq!(change("str")["after_sensitive"], serde_json::json!({}));
    assert_eq!(change("nul")["after_sensitive"], serde_json::json!({}));
    assert_eq!(
        change("st")["after"]["input"],
        serde_json::json!(["a"]),
        "plain in plan JSON"
    );

    let apply = oxid(d, &["apply", "p"]);
    assert!(apply.contains("7 added, 0 changed, 0 destroyed"), "{apply}");
    assert!(oxid(d, &["plan"]).contains("No changes"));
    let exported = stdout(d, &["state", "export"]);
    let exported = &exported[exported.find('{').unwrap()..];
    let state: serde_json::Value = serde_json::from_str(exported).unwrap();
    let attrs = |name: &str| {
        state["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .unwrap()["instances"][0]["attributes"]
            .clone()
    };
    // As `tofu apply` writes them into terraform.tfstate.
    assert_eq!(
        attrs("st")["input"],
        serde_json::json!({"value": ["a"], "type": ["set", "string"]})
    );
    assert_eq!(attrs("st")["output"], attrs("st")["input"]);
    assert_eq!(
        attrs("mp")["output"],
        serde_json::json!({"value": {"a": "1"}, "type": ["map", "string"]})
    );
    assert_eq!(
        attrs("str")["input"],
        serde_json::json!({"value": "hello", "type": "string"})
    );
    assert_eq!(attrs("nul")["input"], serde_json::Value::Null);
    assert_eq!(attrs("nul")["output"], serde_json::Value::Null);
    assert_eq!(
        attrs("trig")["triggers_replace"],
        serde_json::json!({"value": {"x": "y"}, "type": ["object", {"x": "string"}]})
    );

    let files: [(&str, &[u8]); 1] = [("main.tf", TERRAFORM_DATA.as_bytes())];
    let checked: Vec<String> = ["tofu", "terraform"]
        .iter()
        .filter_map(|tool| tofu::plans_no_changes(tool, d, &files, exported.as_bytes()))
        .collect();
    tofu::require_checked(&checked);
}

/// Applies [`TERRAFORM_DATA`] with `env` (the state backend), then plans no changes and
/// exports each dynamic value with its type.
fn apply_terraform_data(d: &Path, env: &[(&str, &str)]) {
    let ok = |args: &[&str]| {
        let o = run_env(d, args, env);
        let t = text(&o);
        assert!(o.status.success(), "oxid {args:?} failed:\n{t}");
        String::from_utf8_lossy(&o.stdout).to_string()
    };
    std::fs::write(d.join("main.tf"), TERRAFORM_DATA).unwrap();
    ok(&["init"]);
    let apply = ok(&["apply", "--auto-approve"]);
    assert!(apply.contains("7 added, 0 changed, 0 destroyed"), "{apply}");
    check_terraform_data_state(d, env);
}

/// The state [`apply_terraform_data`] left plans no changes and exports with its types.
fn check_terraform_data_state(d: &Path, env: &[(&str, &str)]) {
    let ok = |args: &[&str]| {
        let o = run_env(d, args, env);
        assert!(o.status.success(), "oxid {args:?} failed:\n{}", text(&o));
        String::from_utf8_lossy(&o.stdout).to_string()
    };
    let plan = ok(&["plan"]);
    assert!(plan.contains("No changes"), "{plan}");
    let exported = ok(&["state", "export"]);
    let state: serde_json::Value =
        serde_json::from_str(&exported[exported.find('{').unwrap()..]).unwrap();
    let str_attrs = state["resources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "str")
        .unwrap()["instances"][0]["attributes"]
        .clone();
    let hello = serde_json::json!({"value": "hello", "type": "string"});
    assert_eq!(str_attrs["input"], hello);
    assert_eq!(str_attrs["output"], hello);
}

/// PostgreSQL JSONB holds no NUL character, in keys or values: the PostgreSQL backend stores
/// the typed-value key (`TYPED_KEY`, with NUL) as `JSONB_TYPED_KEY`, or the journal and state
/// writes of `terraform_data` fail.
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn test_terraform_data_applies_on_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let (u, s) = (url.clone(), schema.clone());
    let result = tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir().unwrap();
        apply_terraform_data(
            dir.path(),
            &[
                ("OXID_DATABASE_URL", u.as_str()),
                ("OXID_DATABASE_SCHEMA", s.as_str()),
            ],
        );
    })
    .await;
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let (mut stored, mut read_back, mut history) = (vec![], None, None);
    if result.is_ok() {
        // Read back as the encoder writes it (and SQLite stores it), so a stored row equals
        // a freshly encoded one.
        use oxid::state::backend::StateBackend;
        let b = oxid::state::postgres::PostgresBackend::connect(&url, &schema)
            .await
            .unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        let str_row = b.get_resource(&ws, "terraform_data.str").await.unwrap();
        read_back = str_row.map(|r| r.attributes_json);
        let h = b.get_resource_history(&ws, "terraform_data.str", 1).await;
        history = h.unwrap().pop().and_then(|h| h.attributes_json);
        for table in ["resources", "resource_history"] {
            let n: i64 = sqlx::query_scalar(&format!(
                "SELECT count(*) FROM {schema}.{table} WHERE strpos(attributes_json::text, $1) > 0"
            ))
            .bind(r"\u0001oxid:typed")
            .fetch_one(&pool)
            .await
            .unwrap();
            stored.push(n);
        }
    }
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    result.unwrap();
    // 6 of the 7 hold a typed value (`nul` is plain).
    assert!(stored.iter().all(|n| *n >= 6), "{stored:?}");
    let typed = r#""input":{"\u0000oxid:typed":["string","hello"]}"#;
    for row in [read_back, history] {
        let row = row.unwrap();
        assert!(row.contains(typed) && !row.contains("\\u0001"), "{row}");
    }
}

/// SQLite rows keep the typed-value key 0.7.1 writes and reads (`TYPED_KEY`, with NUL), byte
/// for byte, so a downgrade reads them; a row holding the PostgreSQL form of the key
/// (`JSONB_TYPED_KEY`) reads the same.
#[test]
fn test_sqlite_rows_keep_the_typed_key_of_0_7_1() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    apply_terraform_data(d, &[]);
    let db = rusqlite::Connection::open(d.join(".oxid/oxid.db")).unwrap();
    let str_row: String = db
        .query_row(
            "SELECT attributes_json FROM resources WHERE address = 'terraform_data.str'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        str_row.contains(r#""input":{"\u0000oxid:typed":["string","hello"]}"#),
        "{str_row}"
    );
    db.execute(
        "UPDATE resources SET attributes_json = replace(attributes_json, ?1, ?2)",
        [r"\u0000oxid:typed", r"\u0001oxid:typed"],
    )
    .unwrap();
    let jsonb: i64 = db
        .query_row(
            "SELECT count(*) FROM resources WHERE instr(attributes_json, ?1) > 0",
            [r"\u0001oxid:typed"],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(jsonb, 6, "rows holding the PostgreSQL key");
    drop(db);
    check_terraform_data_state(d, &[]);
}
