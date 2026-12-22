//! The `--json` payloads and the error document of design 0007 section 5.12: their exact
//! JSON, pinned against hand-built values, and the code table they draw on.

use oxid::agent::codes::{self, CODES};
use oxid::cli_json::*;
use oxid::state::error::{Refused, StateError};
use serde_json::json;

fn doc<T: serde::Serialize>(payload: T) -> String {
    serde_json::to_string(&Document::new(payload)).unwrap()
}

#[test]
fn test_error_document_from_a_refusal_carries_its_details() {
    let e = Refused::with_details(
        "lock_held",
        "aws_vpc.main is locked",
        json!({"address": "aws_vpc.main"}),
    );
    assert_eq!(
        serde_json::to_string(&ErrorDocument::from_error(&e)).unwrap(),
        r#"{"format_version":"1","error":{"code":"lock_held","message":"aws_vpc.main is locked","hint":"Another run holds the lock; retry when it has finished.","next":"retry","details":{"address":"aws_vpc.main"}}}"#
    );
}

#[test]
fn test_error_document_of_a_plain_error_is_internal() {
    let e = anyhow::anyhow!("boom").context("loading");
    assert_eq!(
        serde_json::to_value(ErrorDocument::from_error(&e)).unwrap(),
        json!({"format_version": "1", "error": {
            "code": "internal", "message": "loading: boom",
            "hint": "Not classified: read the message; if it is an oxid bug, report it.",
            "next": "unknown", "details": null}})
    );
}

#[test]
fn test_error_document_takes_details_only_from_the_refusal_that_gave_the_code() {
    // `unsupported` by its text wins over the refusal inside: that refusal's details are not
    // the unsupported construct's.
    let e = Refused::with_details("plan_stale", "stale", json!({"address": "a.b"}))
        .context("x is not supported yet");
    let doc = ErrorDocument::from_error(&e);
    assert_eq!(doc.error.code, "unsupported");
    assert_eq!(doc.error.next, "ask_human");
    assert_eq!(doc.error.details, None);
    assert_eq!(doc.error.message, "x is not supported yet: stale");

    // A lazy refusal (`Refused` with `unsupported`) keeps its details, also under context.
    let e = Refused::with_details(
        "unsupported",
        "ephemeral resources are not supported yet",
        json!({"construct": "ephemeral"}),
    )
    .context("planning");
    let doc = ErrorDocument::from_error(&e);
    assert_eq!(doc.error.code, "unsupported");
    assert_eq!(doc.error.details, Some(json!({"construct": "ephemeral"})));
}

#[test]
fn test_resolve_typed_errors_and_innermost_refusal() {
    let e = anyhow::Error::from(StateError::SchemaTooNew {
        found: 9,
        supported: 8,
    });
    assert_eq!(codes::resolve(&e), "schema_too_new");
    let e = anyhow::Error::from(StateError::NotLocked {
        address: "a.b".into(),
    });
    assert_eq!(codes::resolve(&e), "locks_lost");
    // A refusal under context. (A `Refused` given as context is not a `Refused` in the
    // chain, so the code only ever comes from the root one, as `src/` raises them.)
    let e = Refused::error("plan_stale", "stale").context("apply");
    assert_eq!(codes::resolve(&e), "plan_stale");
    assert_eq!(ErrorObject::from_error(&e).message, "apply: stale");
}

#[test]
fn test_code_table_is_well_formed() {
    let nexts = ["none", "retry", "replan", "fix", "ask_human", "unknown"];
    let mut seen = std::collections::HashSet::new();
    for c in CODES {
        assert!(seen.insert(c.code), "{} twice", c.code);
        assert!(nexts.contains(&c.next), "{}: next {}", c.code, c.next);
        assert!(!c.hint.is_empty());
        assert_eq!(codes::lookup(c.code), Some(c));
    }
    for code in [
        "lockfile_readonly",
        "import_failed",
        "provisioner_failed",
        "ephemeral_value",
        "encryption_enforced",
        "unsupported",
        "internal",
    ] {
        assert!(codes::lookup(code).is_some(), "{code} missing");
    }
    assert_eq!(codes::lookup("no_such_code"), None);
}

/// Every code a `Refused` is built with in `src/` is in the table, so no error document
/// falls back to `internal`'s advice. Literal codes only: one passed on (`code: r.code`) or
/// named by a constant is not checked.
#[test]
fn test_every_raised_code_is_in_the_table() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
    let mut files = Vec::new();
    walk(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    // The constructors, and a struct literal's `code: "..."`.
    let raised = regex::Regex::new(
        r#"Refused::(?:error|with_details)\(\s*"([a-z_]+)"|Refused \{\s*code: "([a-z_]+)""#,
    )
    .unwrap();
    let mut found = 0;
    for f in files {
        let text = std::fs::read_to_string(&f).unwrap();
        for c in raised.captures_iter(&text) {
            let code = c.get(1).or(c.get(2)).unwrap().as_str();
            found += 1;
            assert!(
                codes::lookup(code).is_some(),
                "{} raises `{code}`, which is not in agent::codes",
                f.display()
            );
        }
    }
    assert!(found > 5, "the scan found only {found} refusals");
}

#[test]
fn test_state_payloads() {
    assert_eq!(
        doc(StateList {
            resources: vec![StateListEntry {
                address: "module.a.aws_vpc.main[0]".into(),
                resource_type: "aws_vpc".into(),
                status: "created".into(),
                module_path: "module.a".into(),
            }],
        }),
        r#"{"format_version":"1","resources":[{"address":"module.a.aws_vpc.main[0]","resource_type":"aws_vpc","status":"created","module_path":"module.a"}]}"#
    );
    assert_eq!(
        doc(StateList { resources: vec![] }),
        r#"{"format_version":"1","resources":[]}"#
    );
    assert_eq!(
        doc(StateShow {
            resource: ResourceObject {
                address: "aws_vpc.main[\"a\"]".into(),
                mode: "managed".into(),
                resource_type: "aws_vpc".into(),
                name: "main".into(),
                index: Some(json!("a")),
                provider_name: "registry.opentofu.org/hashicorp/aws".into(),
                schema_version: 1,
                tainted: true,
                values: json!({"id": "vpc-1", "password": "(sensitive value)"}),
                sensitive_values: json!({"password": true}),
            },
            status: "tainted".into(),
            created_at: "2026-12-01T00:00:00Z".into(),
            updated_at: "2026-12-02T00:00:00Z".into(),
        }),
        r#"{"format_version":"1","resource":{"address":"aws_vpc.main[\"a\"]","mode":"managed","type":"aws_vpc","name":"main","index":"a","provider_name":"registry.opentofu.org/hashicorp/aws","schema_version":1,"tainted":true,"values":{"id":"vpc-1","password":"(sensitive value)"},"sensitive_values":{"password":true}},"status":"tainted","created_at":"2026-12-01T00:00:00Z","updated_at":"2026-12-02T00:00:00Z"}"#
    );
    // Not tainted: no `tainted` key, as OpenTofu writes a resource.
    let untainted = serde_json::to_value(ResourceObject {
        address: "a.b".into(),
        mode: "managed".into(),
        resource_type: "a".into(),
        name: "b".into(),
        index: None,
        provider_name: "p".into(),
        schema_version: 0,
        tainted: false,
        values: json!({}),
        sensitive_values: json!({}),
    })
    .unwrap();
    assert!(untainted.get("tainted").is_none() && untainted.get("index").is_none());
    assert_eq!(
        doc(StateRm {
            removed: vec!["a.b".into(), "a.c".into()]
        }),
        r#"{"format_version":"1","removed":["a.b","a.c"]}"#
    );
    assert_eq!(
        doc(StateMv {
            moved: vec![Moved {
                from: "a.b".into(),
                to: "a.c".into()
            }]
        }),
        r#"{"format_version":"1","moved":[{"from":"a.b","to":"a.c"}]}"#
    );
    assert_eq!(
        doc(StateUnlock {
            address: Some("a.b".into()),
            run: None,
            released: 0
        }),
        r#"{"format_version":"1","address":"a.b","run":null,"released":0}"#
    );
    assert_eq!(
        doc(StateUnlock {
            address: None,
            run: Some("r1".into()),
            released: 3
        }),
        r#"{"format_version":"1","address":null,"run":"r1","released":3}"#
    );
    assert_eq!(
        doc(StateReplaceProvider {
            from: "hashicorp/aws".into(),
            to: "example.com/acme/aws".into(),
            replaced: vec!["aws_vpc.main".into()],
        }),
        r#"{"format_version":"1","from":"hashicorp/aws","to":"example.com/acme/aws","replaced":["aws_vpc.main"]}"#
    );
    assert_eq!(
        doc(StateMigrate {
            dry_run: true,
            versions: vec![6, 7]
        }),
        r#"{"format_version":"1","dry_run":true,"versions":[6,7]}"#
    );
}

#[test]
fn test_taint_and_workspace_payloads() {
    assert_eq!(
        doc(Taint {
            address: "a.b".into(),
            tainted: true
        }),
        r#"{"format_version":"1","address":"a.b","tainted":true}"#
    );
    assert_eq!(
        doc(WorkspaceList {
            workspaces: vec!["default".into(), "dev".into()],
            selected: "dev".into(),
            overridden_by: Some("TF_WORKSPACE".into()),
        }),
        r#"{"format_version":"1","workspaces":["default","dev"],"selected":"dev","overridden_by":"TF_WORKSPACE"}"#
    );
    assert_eq!(
        doc(WorkspaceShow {
            workspace: "dev".into()
        }),
        r#"{"format_version":"1","workspace":"dev"}"#
    );
    assert_eq!(
        doc(WorkspaceChange {
            workspace: "dev".into(),
            created: true,
            selected: true,
            deleted: false,
        }),
        r#"{"format_version":"1","workspace":"dev","created":true,"selected":true,"deleted":false}"#
    );
}

#[test]
fn test_providers_drift_import_init_refresh_payloads() {
    assert_eq!(
        doc(Providers {
            providers: vec![ProviderEntry {
                address: "registry.opentofu.org/hashicorp/aws".into(),
                constraint: None,
                locked_version: Some("6.32.1".into()),
            }],
        }),
        r#"{"format_version":"1","providers":[{"address":"registry.opentofu.org/hashicorp/aws","constraint":null,"locked_version":"6.32.1"}]}"#
    );
    assert_eq!(
        doc(Drift {
            has_drift: true,
            resource_drift: vec![
                DriftEntry {
                    address: "local_file.f".into(),
                    mode: "managed".into(),
                    resource_type: "local_file".into(),
                    name: "f".into(),
                    index: None,
                    provider_name: Some("registry.opentofu.org/hashicorp/local".into()),
                    change: DriftChange {
                        actions: vec!["update"],
                    },
                    reason: "changed_outside",
                    attributes: vec![DriftAttribute {
                        path: "tags.Name".into(),
                        before: "\"a\"".into(),
                        after: "(sensitive value)".into(),
                    }],
                },
                DriftEntry {
                    address: "local_file.g[0]".into(),
                    mode: "managed".into(),
                    resource_type: "local_file".into(),
                    name: "g".into(),
                    index: Some(json!(0)),
                    provider_name: None,
                    change: DriftChange {
                        actions: vec!["create"],
                    },
                    reason: "not_in_state",
                    attributes: vec![],
                },
            ],
            refresh_failed: vec!["local_file.h".into()],
        }),
        concat!(
            r#"{"format_version":"1","has_drift":true,"resource_drift":["#,
            r#"{"address":"local_file.f","mode":"managed","type":"local_file","name":"f","provider_name":"registry.opentofu.org/hashicorp/local","change":{"actions":["update"]},"reason":"changed_outside","attributes":[{"path":"tags.Name","before":"\"a\"","after":"(sensitive value)"}]},"#,
            r#"{"address":"local_file.g[0]","mode":"managed","type":"local_file","name":"g","index":0,"provider_name":null,"change":{"actions":["create"]},"reason":"not_in_state","attributes":[]}],"refresh_failed":["local_file.h"]}"#
        )
    );
    assert_eq!(
        doc(ImportTfstate {
            imported: 2,
            skipped: 1,
            warnings: vec!["w".into()]
        }),
        r#"{"format_version":"1","imported":2,"skipped":1,"warnings":["w"]}"#
    );
    assert_eq!(
        doc(ImportResource {
            address: "a.b".into(),
            id: "i-1".into()
        }),
        r#"{"format_version":"1","address":"a.b","id":"i-1"}"#
    );
    assert_eq!(
        doc(Init {
            providers: vec![InitProvider {
                source: "hashicorp/aws".into(),
                status: "cached",
                path: "/p/aws".into(),
            }],
            imported_state: Some(InitImport {
                source: "terraform.tfstate".into(),
                imported: 3,
                skipped: 0,
            }),
            warnings: vec!["w".into()],
        }),
        r#"{"format_version":"1","providers":[{"source":"hashicorp/aws","status":"cached","path":"/p/aws"}],"imported_state":{"source":"terraform.tfstate","imported":3,"skipped":0},"warnings":["w"]}"#
    );
    assert_eq!(
        doc(Init {
            providers: vec![],
            imported_state: None,
            warnings: vec![],
        }),
        r#"{"format_version":"1","providers":[],"imported_state":null,"warnings":[]}"#
    );
    assert_eq!(
        doc(Refresh {
            refreshed: vec!["a.b".into()],
            removed: vec![]
        }),
        r#"{"format_version":"1","refreshed":["a.b"],"removed":[]}"#
    );
}

/// The document's shape, as `tofu show -json` (1.11.5) prints an empty state and one with an
/// output and a resource (the comparison with real tofu output comes with the wiring).
#[test]
fn test_show_state_has_tofus_shape() {
    for empty in [
        ShowState::new(None),
        ShowState::new(Some(StateValues {
            outputs: Default::default(),
            root_module: json!({}),
        })),
    ] {
        assert_eq!(
            serde_json::to_string(&empty).unwrap(),
            r#"{"format_version":"1.0"}"#
        );
    }
    let state = ShowState::new(Some(StateValues {
        outputs: [(
            "o".to_string(),
            json!({"sensitive": false, "value": "x", "type": "string"}),
        )]
        .into(),
        root_module: json!({"resources": [{
                "address": "terraform_data.a", "mode": "managed", "type": "terraform_data",
                "name": "a", "provider_name": "terraform.io/builtin/terraform",
                "schema_version": 0,
                "values": {"id": "5f18e738", "input": "v", "output": "v", "triggers_replace": null},
                "sensitive_values": {}}]}),
    }));
    // Equal to tofu's document as a value: oxid's `serde_json::Value`s sort their keys, so only
    // the struct's own fields keep tofu's key order (checked by the prefix below).
    let tofu = r#"{"format_version":"1.0","terraform_version":"1.11.5","values":{"outputs":{"o":{"sensitive":false,"value":"x","type":"string"}},"root_module":{"resources":[{"address":"terraform_data.a","mode":"managed","type":"terraform_data","name":"a","provider_name":"terraform.io/builtin/terraform","schema_version":0,"values":{"id":"5f18e738","input":"v","output":"v","triggers_replace":null},"sensitive_values":{}}]}}}"#;
    assert_eq!(
        serde_json::to_value(&state).unwrap(),
        serde_json::from_str::<serde_json::Value>(tofu).unwrap()
    );
    assert!(serde_json::to_string(&state).unwrap().starts_with(
        r#"{"format_version":"1.0","terraform_version":"1.11.5","values":{"outputs":{"o":"#
    ));
}
