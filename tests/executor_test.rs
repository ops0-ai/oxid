use oxid::config::types::YamlModuleConfig;
use oxid::executor::output_parser::{extract_errors, parse_plan_output};
use oxid::executor::terraform::generate_terraform_files;
use std::collections::HashMap;
use tempfile::TempDir;

#[test]
fn test_generate_terraform_files_basic() {
    let dir = TempDir::new().unwrap();
    let module_dir = dir.path().join("vpc");

    let module_config = YamlModuleConfig {
        source: "terraform-aws-modules/vpc/aws".to_string(),
        version: Some("5.0.0".to_string()),
        depends_on: vec![],
        variables: HashMap::new(),
        outputs: vec!["vpc_id".to_string(), "subnet_ids".to_string()],
    };

    let mut vars = HashMap::new();
    vars.insert(
        "cidr".to_string(),
        serde_json::Value::String("10.0.0.0/16".to_string()),
    );
    vars.insert(
        "name".to_string(),
        serde_json::Value::String("my-vpc".to_string()),
    );

    generate_terraform_files("vpc", &module_config, &vars, &module_dir, Some("us-east-1")).unwrap();

    let main_tf = std::fs::read_to_string(module_dir.join("main.tf")).unwrap();

    assert!(main_tf.contains("terraform-aws-modules/vpc/aws"));
    assert!(main_tf.contains("version = \"5.0.0\""));
    assert!(main_tf.contains("module \"this\""));
    assert!(main_tf.contains("output \"vpc_id\""));
    assert!(main_tf.contains("output \"subnet_ids\""));
    assert!(main_tf.contains("module.this.vpc_id"));
    assert!(main_tf.contains("module.this.subnet_ids"));
    assert!(main_tf.contains("provider \"aws\""));
    assert!(main_tf.contains("region = \"us-east-1\""));
}

#[test]
fn test_generate_terraform_files_no_version() {
    let dir = TempDir::new().unwrap();
    let module_dir = dir.path().join("local-mod");

    let module_config = YamlModuleConfig {
        source: "./modules/my-module".to_string(),
        version: None,
        depends_on: vec![],
        variables: HashMap::new(),
        outputs: vec![],
    };

    let vars = HashMap::new();
    generate_terraform_files("local-mod", &module_config, &vars, &module_dir, None).unwrap();

    let main_tf = std::fs::read_to_string(module_dir.join("main.tf")).unwrap();
    assert!(main_tf.contains("./modules/my-module"));
    assert!(!main_tf.contains("version ="));
}

#[test]
fn test_generate_terraform_with_complex_variables() {
    let dir = TempDir::new().unwrap();
    let module_dir = dir.path().join("complex");

    let module_config = YamlModuleConfig {
        source: "hashicorp/test".to_string(),
        version: Some("1.0.0".to_string()),
        depends_on: vec![],
        variables: HashMap::new(),
        outputs: vec![],
    };

    let mut vars = HashMap::new();
    vars.insert("enabled".to_string(), serde_json::Value::Bool(true));
    vars.insert("count".to_string(), serde_json::Value::Number(42.into()));
    vars.insert("tags".to_string(), serde_json::json!(["a", "b", "c"]));

    generate_terraform_files("complex", &module_config, &vars, &module_dir, None).unwrap();

    let main_tf = std::fs::read_to_string(module_dir.join("main.tf")).unwrap();
    assert!(main_tf.contains("true"));
    assert!(main_tf.contains("42"));
    assert!(main_tf.contains("[\"a\", \"b\", \"c\"]"));
}

#[test]
fn test_parse_plan_output_with_changes() {
    let lines = vec![
        r#"{"@level":"info","@message":"Plan: 3 to add, 1 to change, 0 to destroy.","type":"change_summary"}"#.to_string(),
        r#"{"@level":"info","type":"planned_change","change":{"action":"create","resource":{"addr":"aws_vpc.main"}}}"#.to_string(),
        r#"{"@level":"info","type":"planned_change","change":{"action":"create","resource":{"addr":"aws_subnet.a"}}}"#.to_string(),
        r#"{"@level":"info","type":"planned_change","change":{"action":"update","resource":{"addr":"aws_sg.main"}}}"#.to_string(),
        r#"{"@level":"info","type":"planned_change","change":{"action":"delete","resource":{"addr":"aws_old.remove"}}}"#.to_string(),
    ];

    let summary = parse_plan_output(&lines);
    assert_eq!(summary.to_create, 2);
    assert_eq!(summary.to_update, 1);
    assert_eq!(summary.to_destroy, 1);
}

#[test]
fn test_parse_plan_output_empty() {
    let lines: Vec<String> = vec![];
    let summary = parse_plan_output(&lines);
    assert_eq!(summary.to_create, 0);
    assert_eq!(summary.to_update, 0);
    assert_eq!(summary.to_destroy, 0);
}

#[test]
fn test_extract_errors_from_output() {
    let lines = vec![
        r#"{"@level":"error","diagnostic":{"severity":"error","summary":"Invalid resource type","detail":"No such resource"}}"#.to_string(),
        r#"{"@level":"info","@message":"Apply complete!"}"#.to_string(),
        r#"{"@level":"error","diagnostic":{"severity":"error","summary":"Auth failure"}}"#.to_string(),
    ];

    let errors = extract_errors(&lines);
    assert_eq!(errors.len(), 2);
    assert_eq!(errors[0], "Invalid resource type");
    assert_eq!(errors[1], "Auth failure");
}

#[test]
fn test_extract_errors_none() {
    let lines = vec![r#"{"@level":"info","@message":"Apply complete!"}"#.to_string()];

    let errors = extract_errors(&lines);
    assert!(errors.is_empty());
}

/// A value shows a secret when it equals it or, for secrets of 4+ characters, contains it,
/// at any depth; matched against thousands of secrets at once.
#[test]
fn secrets_match_exactly_or_contained() {
    use oxid::executor::engine::{reveals, Secrets};
    use serde_json::json;
    let mut list: Vec<String> = (0..5000).map(|i| format!("pw-{i:05}-x")).collect();
    list.push("abc".into());
    let secrets = Secrets::new(&list).unwrap();
    assert!(reveals(&json!("abc"), &secrets));
    assert!(
        !reveals(&json!("xabcx"), &secrets),
        "short secrets match whole values only"
    );
    assert!(reveals(&json!("user:pw-04999-x@host"), &secrets));
    assert!(reveals(&json!({"a": [1, {"b": "pw-00000-x"}]}), &secrets));
    assert!(!reveals(&json!({"a": ["pw-0000", 4, null]}), &secrets));
    assert!(!reveals(&json!("abc"), &Secrets::new(&[]).unwrap()));
}

/// A provider may list a RequiresReplace path whose value did not change (the AWS provider
/// lists `region` on a tags-only edit): as in Terraform, only changed paths force a replace.
#[test]
fn unchanged_requires_replace_paths_do_not_force_replacement() {
    use oxid::executor::engine::{determine_action, replace_paths, ResourceAction};
    use oxid::executor::unknown::unknown;
    use serde_json::json;

    let prior =
        json!({"region": "us-east-1", "tags": {"a": "1"}, "rule": [{"port": 80}], "m": null});
    let planned =
        json!({"region": "us-east-1", "tags": {"a": "2"}, "rule": [{"port": 80}], "m": null});
    let listed = [
        "region".to_string(),
        r#"rule[0]["port"]"#.to_string(),
        r#"m["k"]"#.to_string(),
    ];
    let kept = replace_paths(Some(&prior), Some(&planned), &listed);
    assert!(kept.is_empty(), "{kept:?}");
    assert_eq!(
        determine_action(Some(&prior), Some(&planned), &kept),
        ResourceAction::Update
    );

    // A changed path, one unknown until apply, or one missing on a side still replaces.
    let mut changed = planned.clone();
    changed["rule"][0]["port"] = json!(443);
    changed["region"] = unknown();
    changed["m"] = json!({"k": "v"});
    let kept = replace_paths(Some(&prior), Some(&changed), &listed);
    assert_eq!(kept, listed);
    assert_eq!(
        determine_action(Some(&prior), Some(&changed), &kept),
        ResourceAction::Replace
    );
    // A path into a block unknown until apply is changed, as in OpenTofu.
    let path = [r#"rule[0]["port"]"#.to_string()];
    for prior in [json!({"rule": null}), json!({"rule": [{"port": null}]})] {
        let planned = json!({"rule": unknown()});
        assert_eq!(replace_paths(Some(&prior), Some(&planned), &path), path);
    }
    // A path this version cannot walk is kept, to be safe.
    let odd = ["tags[?]".to_string(), "nope".to_string()];
    assert_eq!(replace_paths(Some(&prior), Some(&planned), &odd), odd);
}

/// A block holding a schema-sensitive attribute (GCP `attached_disk.disk_encryption_key_raw`)
/// is masked only at that attribute, in each element, so a change to the block's other
/// attributes (`source`) shows (Q-3). Nested attributes and map nesting likewise.
#[test]
fn test_schema_sensitive_parts_mask_only_sensitive_leaves() {
    use oxid::executor::engine::{schema_sensitive_keys, schema_sensitive_parts};
    use serde_json::json;
    let schema = json!({"block": {
        "attributes": [
            {"name": "name"},
            {"name": "password", "sensitive": true},
            {"name": "conn", "nested_type": {"nesting": 4, "attributes": [
                {"name": "host"}, {"name": "token", "sensitive": true}]}},
            {"name": "whole", "sensitive": true, "nested_type": {"nesting": 1, "attributes": [
                {"name": "a"}]}}
        ],
        "block_types": [
            {"type_name": "attached_disk", "nesting": 2, "block": {"attributes": [
                {"name": "source"}, {"name": "disk_encryption_key_raw", "sensitive": true}]}},
            {"type_name": "boot_disk", "nesting": 2, "block": {"attributes": [{"name": "size"}],
                "block_types": [{"type_name": "params", "nesting": 1, "block": {"attributes": [
                    {"name": "key", "sensitive": true}]}}]}},
            {"type_name": "plain", "nesting": 2, "block": {"attributes": [{"name": "x"}]}}
        ]
    }});
    assert_eq!(
        schema_sensitive_keys(&schema),
        ["password", "conn", "whole", "attached_disk", "boot_disk"]
    );
    let prior = Some(json!({
        "attached_disk": [{"source": "d1", "disk_encryption_key_raw": "k"}],
        "boot_disk": [{"size": 10, "params": {"key": "p"}}],
        "conn": {"x": {"host": "h", "token": "t"}},
        "plain": [{"x": 1}],
    }));
    let planned = Some(json!({
        "attached_disk": [
            {"source": "d2", "disk_encryption_key_raw": "k"},
            {"source": "d3", "disk_encryption_key_raw": null}
        ],
        "boot_disk": [],
        "conn": {"x": {"host": "h", "token": "t"}},
    }));
    let (whole, paths) = schema_sensitive_parts(&schema, &[&None, &planned, &prior]);
    assert_eq!(whole, ["conn", "attached_disk", "boot_disk"]);
    assert_eq!(
        paths,
        [
            r#"attached_disk[0]["disk_encryption_key_raw"]"#,
            r#"attached_disk[1]["disk_encryption_key_raw"]"#,
            r#"boot_disk[0]["params"]["key"]"#,
            r#"conn["x"]["token"]"#,
        ]
    );
}

/// `state export` without a configuration keeps the stored marks inside a block the schema
/// marks for a sensitive part (a secret the configuration put in `source`), replacing only
/// the schema's whole-block mark by its leaf paths.
#[test]
fn test_export_marks_keep_stored_marks_inside_blocks() {
    use oxid::executor::engine::export_marks;
    use serde_json::json;
    let schema = json!({"block": {
        "attributes": [{"name": "password", "sensitive": true}, {"name": "name"}],
        "block_types": [
            {"type_name": "attached_disk", "nesting": 2, "block": {"attributes": [
                {"name": "source"}, {"name": "key", "sensitive": true}]}}
        ]
    }});
    let attributes = Some(json!({
        "password": "p", "name": "n",
        "attached_disk": [{"source": "s", "key": "k"}]
    }));
    let stored = [
        "attached_disk".to_string(),
        r#"attached_disk[0]["source"]"#.to_string(),
        "password".to_string(),
    ];
    assert_eq!(
        export_marks(&schema, &attributes, None, &stored),
        [
            r#"attached_disk[0]["key"]"#,
            r#"attached_disk[0]["source"]"#,
            "password"
        ]
    );
    // With a configuration, its marks are added: never fewer than are stored.
    assert_eq!(
        export_marks(&schema, &attributes, Some(vec!["name".into()]), &stored),
        [
            r#"attached_disk[0]["key"]"#,
            r#"attached_disk[0]["source"]"#,
            "name",
            "password"
        ]
    );
}

/// A mark into a set by position covers the whole set: the provider orders set elements, so
/// `excludes[1]` of the configuration may hold the secret at position 0 in state, and masking
/// position 1 would show it. Lists and maps keep their precise marks; without a schema, a
/// mark ends before any position.
#[test]
fn test_set_safe_marks_end_at_sets() {
    use oxid::state::models::set_safe_marks;
    use serde_json::json;
    let schema = json!({"block": {
        "attributes": [
            {"name": "excludes", "type": ["set", "string"]},
            {"name": "l", "type": ["list", "string"]},
            {"name": "m", "type": ["map", "string"]}
        ],
        "block_types": [
            {"type_name": "source", "nesting": 3, "block": {"attributes": [
                {"name": "content", "type": "string"}]}},
            {"type_name": "disk", "nesting": 2, "block": {"attributes": [
                {"name": "key", "type": "string"}]}}
        ]
    }});
    let attributes = json!({
        "excludes": ["secret", "~plain"], "l": ["a", "b"], "m": {"k": "v"},
        "source": [{"content": "secret"}, {"content": "b"}],
        "disk": [{"key": "k"}, {"key": "k2"}]
    });
    let marks = [
        "excludes[1]".to_string(),
        r#"source[1]["content"]"#.to_string(),
        "l[1]".to_string(),
        r#"m["k"]"#.to_string(),
        r#"disk[1]["key"]"#.to_string(),
    ];
    assert_eq!(
        set_safe_marks(&marks, Some(&schema), Some(&attributes)),
        [
            r#"disk[1]["key"]"#,
            "excludes",
            "l[1]",
            r#"m["k"]"#,
            "source"
        ]
    );
    assert_eq!(
        set_safe_marks(&marks, None, Some(&attributes)),
        ["disk", "excludes", "l", r#"m["k"]"#, "source"]
    );
}
