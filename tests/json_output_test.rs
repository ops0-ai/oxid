//! The `--json` payloads and the error document of design 0007 section 5.12: their exact
//! JSON, pinned against hand-built values, and the code table they draw on; then each command
//! end to end (one document on stdout, success and failure; the codes; no sensitive value),
//! on SQLite and, with `OXID_TEST_PG_URL`, on PostgreSQL. Offline: `terraform_data` only.

#[cfg(feature = "postgres")]
mod common;

use oxid::agent::codes::{self, CODES};
use oxid::cli_json::*;
use oxid::state::error::{Refused, StateError};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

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
                values: Some(json!({"id": "vpc-1", "password": "(sensitive value)"})),
                sensitive_values: json!({"password": true}),
                depends_on: Vec::new(),
            },
            status: "tainted".into(),
            created_at: "2026-12-01T00:00:00Z".into(),
            updated_at: "2026-12-02T00:00:00Z".into(),
        }),
        r#"{"format_version":"1","resource":{"address":"aws_vpc.main[\"a\"]","mode":"managed","type":"aws_vpc","name":"main","index":"a","provider_name":"registry.opentofu.org/hashicorp/aws","schema_version":1,"tainted":true,"values":{"id":"vpc-1","password":"(sensitive value)"},"sensitive_values":{"password":true}},"status":"tainted","created_at":"2026-12-01T00:00:00Z","updated_at":"2026-12-02T00:00:00Z"}"#
    );
    // Not tainted, no key, no values: none of those keys, as OpenTofu writes a resource.
    let untainted = serde_json::to_value(ResourceObject {
        address: "a.b".into(),
        mode: "managed".into(),
        resource_type: "a".into(),
        name: "b".into(),
        index: None,
        provider_name: "p".into(),
        schema_version: 0,
        tainted: false,
        values: None,
        sensitive_values: json!({}),
        depends_on: Vec::new(),
    })
    .unwrap();
    for key in ["tainted", "index", "values"] {
        assert!(untainted.get(key).is_none(), "{key}: {untainted}");
    }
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
            versions: vec![6, 7],
            functions: None,
        }),
        r#"{"format_version":"1","dry_run":true,"versions":[6,7],"functions":null}"#
    );
    assert_eq!(
        doc(StateMigrate {
            dry_run: false,
            versions: vec![],
            functions: Some(oxid::cli_json::FunctionsUpdate { from: 1, to: 2 }),
        }),
        r#"{"format_version":"1","dry_run":false,"versions":[],"functions":{"from":1,"to":2}}"#
    );
}

#[test]
fn test_taint_and_workspace_payloads() {
    assert_eq!(
        doc(Taint {
            address: "a.b".into(),
            tainted: Some(true),
            changed: true,
        }),
        r#"{"format_version":"1","address":"a.b","tainted":true,"changed":true}"#
    );
    assert_eq!(
        doc(Taint {
            address: "a.b".into(),
            tainted: None,
            changed: false,
        }),
        r#"{"format_version":"1","address":"a.b","tainted":null,"changed":false}"#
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
            workspace: "dev".into(),
            pin: None,
        }),
        r#"{"format_version":"1","workspace":"dev","pin":null}"#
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
            warnings: vec!["w".into()],
            fidelity: Default::default(),
        }),
        r#"{"format_version":"1","imported":2,"skipped":1,"warnings":["w"],"fidelity":{"addresses":0,"outputs":0,"differences":[],"unknown":[],"not_kept":[],"notes":[]}}"#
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
                fidelity: Default::default(),
            }),
        }),
        r#"{"format_version":"1","providers":[{"source":"hashicorp/aws","status":"cached","path":"/p/aws"}],"imported_state":{"source":"terraform.tfstate","imported":3,"skipped":0,"fidelity":{"addresses":0,"outputs":0,"differences":[],"unknown":[],"not_kept":[],"notes":[]}}}"#
    );
    assert_eq!(
        doc(Init {
            providers: vec![],
            imported_state: None,
        }),
        r#"{"format_version":"1","providers":[],"imported_state":null}"#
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

// ─── End to end ──────────────────────────────────────────────────────────────

/// Where the state lives: the test's SQLite file, or its own PostgreSQL schema (dropped when
/// the test ends).
enum Db {
    Sqlite,
    #[cfg(feature = "postgres")]
    Pg {
        url: String,
        schema: String,
    },
}

impl Db {
    fn env(&self) -> Vec<(&'static str, String)> {
        match self {
            Db::Sqlite => Vec::new(),
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => vec![
                ("OXID_DATABASE_URL", url.clone()),
                ("OXID_DATABASE_SCHEMA", schema.clone()),
            ],
        }
    }
}

#[cfg(feature = "postgres")]
impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    // Never a panic here: this may run while a failed test unwinds.
                    if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                        let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                            .execute(&pool)
                            .await;
                    }
                });
        }
    }
}

/// A SQLite test, and its PostgreSQL twin in a schema of its own.
macro_rules! both {
    ($scenario:ident, $sqlite:ident, $postgres:ident) => {
        #[test]
        fn $sqlite() {
            $scenario(&Db::Sqlite);
        }

        #[cfg(feature = "postgres")]
        #[test]
        fn $postgres() {
            let Some(url) = common::pg_url() else {
                return;
            };
            let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            $scenario(&Db::Pg { url, schema });
        }
    };
}

/// `oxid` in `dir` on `db`, with `stdin` (none: closed).
fn run(db: &Db, dir: &Path, args: &[&str], stdin: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_TEST_FAULT")
        .env_remove("TF_CLI_ARGS")
        .env_remove("TF_WORKSPACE")
        .env_remove("OXID_WORKSPACE")
        .envs(db.env())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(match stdin {
            Some(_) => Stdio::piped(),
            None => Stdio::null(),
        });
    let mut child = cmd.spawn().unwrap();
    if let Some(input) = stdin {
        let mut pipe = child.stdin.take().unwrap();
        if let Err(e) = pipe.write_all(input.as_bytes()) {
            assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe, "{e}");
        }
    }
    child.wait_with_output().unwrap()
}

/// What a command printed, for failure messages.
fn shown(o: &Output) -> String {
    format!(
        "status {}\nstdout:\n{}\nstderr:\n{}",
        o.status,
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// The one JSON document on stdout (exactly one line), and the exit code.
#[track_caller]
fn document(o: &Output) -> (Value, i32) {
    let out = String::from_utf8(o.stdout.clone()).unwrap();
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), 1, "not one document:\n{}", shown(o));
    let doc: Value =
        serde_json::from_str(lines[0]).unwrap_or_else(|e| panic!("not JSON ({e}):\n{}", shown(o)));
    // Never the text output's internal mask marker.
    assert!(!out.contains("\\u0001"), "{out}");
    (doc, o.status.code().unwrap_or(-1))
}

/// A successful command's document, its `format_version` checked.
#[track_caller]
fn success(o: Output) -> Value {
    let (doc, code) = document(&o);
    assert_eq!(code, 0, "{}", shown(&o));
    assert_eq!(doc["format_version"], "1", "{doc}");
    assert!(doc.get("error").is_none(), "{doc}");
    doc
}

/// A failed command's error document: exit 1 and `code`.
#[track_caller]
fn failure(o: Output, code: &str) -> Value {
    let (doc, status) = document(&o);
    assert_eq!(status, 1, "{}", shown(&o));
    assert_eq!(doc["format_version"], "1", "{doc}");
    let error = &doc["error"];
    assert_eq!(error["code"], code, "{doc}");
    for key in ["message", "hint", "next"] {
        assert!(error[key].is_string(), "{key}: {doc}");
    }
    assert!(error.get("details").is_some(), "{doc}");
    doc
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

#[track_caller]
fn ok(o: Output) {
    assert!(o.status.success(), "{}", shown(&o));
}

const SECRET: &str = "hunter2-very-secret";

fn config() -> String {
    format!(
        r#"
variable "pw" {{
  type      = string
  sensitive = true
  default   = "{SECRET}"
}}
resource "terraform_data" "a" {{
  input = var.pw
}}
resource "terraform_data" "b" {{
  count = 2
  input = "x${{count.index}}"
}}
output "o" {{
  value = "v"
}}
"#
    )
}

/// Every command of 5.12 with `--json`: one document on stdout, success and failure; no
/// sensitive value in any of oxid's own payloads.
fn json_documents(db: &Db) {
    let dir = project(&config());
    let d = dir.path();
    let oxid = |args: &[&str]| run(db, d, args, None);
    let mut outputs = Vec::new();
    let mut keep = |o: Output| {
        outputs.push(String::from_utf8_lossy(&o.stdout).into_owned());
        o
    };

    let init = success(keep(oxid(&["init", "--json"])));
    assert_eq!(init["providers"], json!([]), "{init}");
    assert_eq!(init["imported_state"], Value::Null, "{init}");
    ok(oxid(&["apply", "-auto-approve"]));

    // `-json`, as OpenTofu spells it, too.
    let list = success(keep(oxid(&["state", "list", "-json"])));
    let listed: Vec<&str> = (list["resources"].as_array().unwrap().iter())
        .map(|r| r["address"].as_str().unwrap())
        .collect();
    assert_eq!(
        listed,
        [
            "terraform_data.a",
            "terraform_data.b[0]",
            "terraform_data.b[1]"
        ]
    );
    assert_eq!(list["resources"][0]["status"], "created");
    assert_eq!(list["resources"][0]["module_path"], "");

    let show = success(keep(oxid(&["state", "show", "--json", "terraform_data.a"])));
    let r = &show["resource"];
    assert_eq!(r["address"], "terraform_data.a");
    assert_eq!(r["type"], "terraform_data");
    assert_eq!(r["provider_name"], "terraform.io/builtin/terraform");
    // Masked by its mark (`input`) and by the variable's value (`output` holds it too).
    assert_eq!(r["values"]["input"], "(sensitive value)", "{show}");
    assert_eq!(r["values"]["output"], "(sensitive value)", "{show}");
    assert_eq!(r["sensitive_values"]["input"], true, "{show}");
    assert_eq!(show["status"], "created");
    let indexed = success(keep(oxid(&[
        "state",
        "show",
        "--json",
        "terraform_data.b[1]",
    ])));
    assert_eq!(indexed["resource"]["index"], 1, "{indexed}");
    let e = failure(
        keep(oxid(&["state", "show", "--json", "terraform_data.zz"])),
        "internal",
    );
    assert!(
        (e["error"]["message"].as_str().unwrap()).contains("not found in state"),
        "{e}"
    );

    let t = success(keep(oxid(&["taint", "--json", "terraform_data.b[1]"])));
    assert_eq!(
        t,
        json!({"format_version": "1", "address": "terraform_data.b[1]", "tainted": true, "changed": true})
    );
    let t = success(keep(oxid(&["taint", "--json", "terraform_data.b[1]"])));
    assert_eq!(
        (&t["tainted"], &t["changed"]),
        (&json!(true), &json!(false))
    );
    let tainted = success(keep(oxid(&[
        "state",
        "show",
        "--json",
        "terraform_data.b[1]",
    ])));
    assert_eq!(tainted["resource"]["tainted"], true, "{tainted}");
    let t = success(keep(oxid(&["untaint", "--json", "terraform_data.b[1]"])));
    assert_eq!(
        (&t["tainted"], &t["changed"]),
        (&json!(false), &json!(true))
    );
    failure(
        keep(oxid(&["untaint", "--json", "terraform_data.b[1]"])),
        "internal",
    );
    let t = success(keep(oxid(&[
        "untaint",
        "--json",
        "-allow-missing",
        "terraform_data.zz",
    ])));
    assert_eq!(
        (&t["tainted"], &t["changed"]),
        (&Value::Null, &json!(false))
    );

    let ws = success(keep(oxid(&["workspace", "list", "--json"])));
    assert_eq!(
        ws,
        json!({"format_version": "1", "workspaces": ["default"], "selected": "default", "overridden_by": null})
    );
    let ws = success(keep(oxid(&["workspace", "show", "--json"])));
    assert_eq!(ws["workspace"], "default");
    let ws = success(keep(oxid(&["workspace", "new", "--json", "dev"])));
    assert_eq!(
        (&ws["workspace"], &ws["created"], &ws["selected"]),
        (&json!("dev"), &json!(true), &json!(true))
    );
    failure(
        keep(oxid(&["workspace", "new", "--json", "dev"])),
        "internal",
    );
    let ws = success(keep(oxid(&["workspace", "select", "--json", "default"])));
    assert_eq!(
        (&ws["created"], &ws["selected"]),
        (&json!(false), &json!(true))
    );
    let ws = success(keep(oxid(&["workspace", "delete", "--json", "dev"])));
    assert_eq!(ws["deleted"], true);
    failure(
        keep(oxid(&["workspace", "delete", "--json", "default"])),
        "internal",
    );

    let p = success(keep(oxid(&["providers", "--json"])));
    assert!(p["providers"].is_array(), "{p}");

    let drift = success(keep(oxid(&["drift", "--json", "--no-refresh"])));
    assert_eq!(drift["has_drift"], false, "{drift}");

    let mv = success(keep(oxid(&[
        "state",
        "mv",
        "--json",
        "terraform_data.b[1]",
        "terraform_data.c",
    ])));
    assert_eq!(
        mv["moved"],
        json!([{"from": "terraform_data.b[1]", "to": "terraform_data.c"}])
    );
    let rm = success(keep(oxid(&["state", "rm", "--json", "terraform_data.c"])));
    assert_eq!(rm["removed"], json!(["terraform_data.c"]));
    failure(
        keep(oxid(&["state", "rm", "--json", "terraform_data.c"])),
        "internal",
    );

    // Drift's exit status 2 with its payload: b[1] is configured but no longer in state.
    let o = keep(oxid(&["drift", "--json", "--no-refresh"]));
    let (drift, code) = document(&o);
    assert_eq!(code, 2, "{}", shown(&o));
    assert_eq!(drift["has_drift"], true, "{drift}");
    assert_eq!(
        drift["resource_drift"],
        json!([{
            "address": "terraform_data.b[1]", "mode": "managed", "type": "terraform_data",
            "name": "b", "index": 1, "provider_name": null,
            "change": {"actions": ["create"]}, "reason": "not_in_state", "attributes": []
        }]),
        "{drift}"
    );

    let u = success(keep(oxid(&[
        "state",
        "unlock",
        "--json",
        "terraform_data.a",
    ])));
    assert_eq!(
        u,
        json!({"format_version": "1", "address": "terraform_data.a", "run": null, "released": 0})
    );
    let m = success(keep(oxid(&["state", "migrate", "--json", "--dry-run"])));
    assert_eq!((&m["dry_run"], &m["versions"]), (&json!(true), &json!([])));
    let rp = success(keep(oxid(&[
        "state",
        "replace-provider",
        "--json",
        "-auto-approve",
        "hashicorp/nothing",
        "hashicorp/other",
    ])));
    assert_eq!(rp["replaced"], json!([]), "{rp}");
    assert_eq!(
        rp["from"], "registry.terraform.io/hashicorp/nothing",
        "{rp}"
    );

    let state = json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 1, "lineage": "l",
        "outputs": {},
        "resources": [{
            "mode": "managed", "type": "terraform_data", "name": "imported",
            "provider": "provider[\"terraform.io/builtin/terraform\"]",
            "instances": [{"schema_version": 0, "attributes": {"id": "i1"}, "sensitive_attributes": []}]
        }]
    })
    .to_string();
    let i = run(db, d, &["import", "tfstate", "--json", "-"], Some(&state));
    let i = success(keep(i));
    assert_eq!(
        (&i["imported"], &i["skipped"]),
        (&json!(1), &json!(0)),
        "{i}"
    );
    let e = failure(
        keep(oxid(&["import", "--json", "terraform_data.nowhere", "x"])),
        "internal",
    );
    assert!(
        (e["error"]["message"].as_str().unwrap()).contains("is not in the configuration"),
        "{e}"
    );
    failure(
        keep(oxid(&[
            "import",
            "resource",
            "--json",
            "terraform_data.nowhere",
            "x",
        ])),
        "internal",
    );

    // `refresh`: nothing drifted, so every object refreshed and kept, nothing removed.
    let doc = success(keep(oxid(&["refresh", "--json"])));
    assert_eq!(
        doc["refreshed"],
        json!([
            "terraform_data.a",
            "terraform_data.b[0]",
            "terraform_data.imported"
        ]),
        "{doc}"
    );
    assert_eq!(doc["removed"], json!([]), "{doc}");

    // Refused before the command runs: `-state`.
    let e = failure(
        keep(oxid(&["state", "list", "--json", "-state=x"])),
        "usage",
    );
    assert_eq!(e["error"]["next"], "fix", "{e}");

    for out in &outputs {
        assert!(
            !out.contains(SECRET),
            "a sensitive value in a payload: {out}"
        );
    }

    // `show -json` without a plan file: OpenTofu's state format (sensitive values as tofu
    // shows them, marked).
    let o = oxid(&["show", "-json"]);
    let (shown_state, code) = document(&o);
    assert_eq!(code, 0, "{}", shown(&o));
    assert_eq!(shown_state["format_version"], "1.0");
    assert_eq!(shown_state["terraform_version"], "1.11.5");
    let resources = shown_state["values"]["root_module"]["resources"]
        .as_array()
        .unwrap();
    let addresses: Vec<&str> = (resources.iter())
        .map(|r| r["address"].as_str().unwrap())
        .collect();
    assert_eq!(
        addresses,
        [
            "terraform_data.a",
            "terraform_data.b[0]",
            "terraform_data.imported"
        ]
    );
    assert_eq!(resources[0]["sensitive_values"], json!({"input": true}));
    assert_eq!(resources[1]["index"], 0);
    assert_eq!(
        shown_state["values"]["outputs"]["o"],
        json!({"sensitive": false, "type": "string", "value": "v"})
    );
    // A missing plan file keeps today's failure: no document.
    let o = oxid(&["show", "--json", "nowhere.tfplan"]);
    assert!(!o.status.success() && o.stdout.is_empty(), "{}", shown(&o));
}
both!(
    json_documents,
    json_documents_sqlite,
    json_documents_postgres
);

/// An empty state: `show -json` prints tofu's `{"format_version":"1.0"}`.
#[test]
fn show_json_of_an_empty_state() {
    let dir = project("");
    ok(run(&Db::Sqlite, dir.path(), &["init"], None));
    let o = run(&Db::Sqlite, dir.path(), &["show", "-json"], None);
    let (doc, code) = document(&o);
    assert_eq!(code, 0, "{}", shown(&o));
    assert_eq!(doc, json!({"format_version": "1.0"}));
}

/// The commands that had `--json` before keep their own output: a failure prints no error
/// document on stdout.
#[test]
fn existing_json_outputs_print_no_error_document() {
    let dir = project("resource \"terraform_data\" \"a\" {\n  input = var.missing\n}\n");
    let d = dir.path();
    let db = Db::Sqlite;
    ok(run(&db, d, &["init"], None));
    for args in [
        &["plan", "--json"][..],
        &["output", "--json", "nope"],
        &["history", "--json", "terraform_data.a"],
        &["show", "--json", "nowhere.tfplan"],
    ] {
        let o = run(&db, d, args, None);
        let out = String::from_utf8_lossy(&o.stdout);
        assert!(
            !out.contains("\"error\":{\"code\""),
            "{args:?} printed an error document:\n{}",
            shown(&o)
        );
    }
    // `validate -json` stays `tofu validate -json`'s document.
    let o = run(&db, d, &["validate", "-json"], None);
    let doc: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["valid"], false, "{doc}");
    assert!(doc.get("error").is_none(), "{doc}");
}

/// In the `-json` UI stream an error diagnostic carries its code beside OpenTofu's keys:
/// `usage` for `-state`, refused before parsing.
#[test]
fn ui_stream_diagnostics_carry_the_code() {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    let d = dir.path();
    let db = Db::Sqlite;
    let o = run(&db, d, &["plan", "-json", "-state=x"], None);
    assert_eq!(o.status.code(), Some(1), "{}", shown(&o));
    let lines: Vec<Value> = String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let diagnostic = (lines.iter())
        .find(|l| l["type"] == "diagnostic")
        .unwrap_or_else(|| panic!("no diagnostic:\n{}", shown(&o)));
    assert_eq!(diagnostic["diagnostic"]["code"], "usage", "{diagnostic}");
    assert_eq!(
        diagnostic["diagnostic"]["severity"], "error",
        "{diagnostic}"
    );
    // Without -json, the text error as before, and nothing on stdout.
    let o = run(&db, d, &["plan", "-state=x"], None);
    assert!(o.stdout.is_empty(), "{}", shown(&o));
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("`-state` is not supported"),
        "{}",
        shown(&o)
    );
}

/// `init --json` that cannot install a provider fails with each provider's error in
/// `details.failed`.
#[test]
fn init_failure_names_each_provider() {
    let dir = project(
        "terraform {\n  required_providers {\n    x = {\n      source = \"example.invalid/acme/x\"\n    }\n  }\n}\n",
    );
    let o = run(&Db::Sqlite, dir.path(), &["init", "--json"], None);
    let doc = failure(o, "internal");
    let failed = doc["error"]["details"]["failed"].as_array().unwrap();
    assert_eq!(failed.len(), 1, "{doc}");
    assert_eq!(failed[0]["source"], "example.invalid/acme/x", "{doc}");
    assert!(
        failed[0]["error"].as_str().is_some_and(|e| !e.is_empty()),
        "{doc}"
    );
}

/// `show -json` without a plan file prints what `tofu show -json` prints for the same state
/// (exported with `state export`), sensitive values included as tofu shows them. Skipped
/// when tofu is not on PATH.
#[test]
fn show_json_matches_tofu_show_json() {
    if common::require("tofu", "compares with `tofu show -json`").is_none() {
        return;
    }
    let config = r#"
variable "pw" {
  type      = string
  sensitive = true
  default   = "pw-value"
}
resource "terraform_data" "a" {
  input = var.pw
}
resource "terraform_data" "b" {
  count = 2
  input = { k = "v${count.index}" }
}
output "o" {
  value = "v"
}
output "s" {
  value     = var.pw
  sensitive = true
}
"#;
    let dir = project(config);
    let d = dir.path();
    let db = Db::Sqlite;
    ok(run(&db, d, &["init"], None));
    ok(run(&db, d, &["apply", "-auto-approve"], None));
    let o = run(&db, d, &["show", "-json"], None);
    let (oxid_doc, code) = document(&o);
    assert_eq!(code, 0, "{}", shown(&o));

    let tofu_dir = tempfile::tempdir().unwrap();
    let t = tofu_dir.path();
    std::fs::write(t.join("main.tf"), config).unwrap();
    let exported = run(&db, d, &["state", "export"], None);
    assert!(exported.status.success(), "{}", shown(&exported));
    std::fs::write(t.join("terraform.tfstate"), &exported.stdout).unwrap();
    let tofu = |args: &[&str]| {
        Command::new("tofu")
            .current_dir(t)
            .args(args)
            .env("TF_IN_AUTOMATION", "1")
            .env_remove("TF_CLI_ARGS")
            .output()
            .unwrap()
    };
    let init = tofu(&["init", "-input=false"]);
    assert!(init.status.success(), "{}", shown(&init));
    let shown_by_tofu = tofu(&["show", "-json"]);
    assert!(shown_by_tofu.status.success(), "{}", shown(&shown_by_tofu));
    let tofu_doc: Value = serde_json::from_slice(&shown_by_tofu.stdout).unwrap();
    assert_eq!(oxid_doc["format_version"], tofu_doc["format_version"]);
    assert_eq!(
        oxid_doc["values"], tofu_doc["values"],
        "oxid:\n{oxid_doc:#}\ntofu:\n{tofu_doc:#}"
    );
}

/// A command line clap refuses (a missing argument) under `--json`: the error document, code
/// `usage`.
#[test]
fn clap_usage_errors_under_json_print_the_document() {
    let dir = project("");
    let d = dir.path();
    let db = Db::Sqlite;
    let e = failure(run(&db, d, &["state", "rm", "--json"], None), "usage");
    assert!(
        (e["error"]["message"].as_str().unwrap()).contains("required"),
        "{e}"
    );
    // `--help` stays help.
    let o = run(&db, d, &["state", "rm", "--json", "--help"], None);
    assert!(o.status.success(), "{}", shown(&o));
    assert!(!String::from_utf8_lossy(&o.stdout).contains("\"error\""));
}

/// The remaining paths of the 5.12 commands: `workspace select -or-create`, `state unlock
/// --run` of no such run, `state migrate` (nothing pending).
fn more_json_paths(db: &Db) {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    let d = dir.path();
    ok(run(db, d, &["init"], None));
    let ws = success(run(
        db,
        d,
        &["workspace", "select", "--json", "-or-create", "fresh"],
        None,
    ));
    assert_eq!(
        (&ws["workspace"], &ws["created"], &ws["selected"]),
        (&json!("fresh"), &json!(true), &json!(true)),
        "{ws}"
    );
    let e = failure(
        run(
            db,
            d,
            &["state", "unlock", "--json", "--run", "no-such-run"],
            None,
        ),
        "internal",
    );
    assert!(
        (e["error"]["message"].as_str().unwrap()).contains("No run no-such-run"),
        "{e}"
    );
    let m = success(run(db, d, &["state", "migrate", "--json"], None));
    assert_eq!((&m["dry_run"], &m["versions"]), (&json!(false), &json!([])));
}
both!(
    more_json_paths,
    more_json_paths_sqlite,
    more_json_paths_postgres
);

/// Constructs oxid refuses for now carry `unsupported`, so an agent knows not to retry. (`cloud`
/// and `gcs` are read since 0.11: tests/backend_import_test.rs.)
#[test]
fn test_unsupported_constructs_carry_their_code() {
    let consul = project("terraform {\n  backend \"consul\" {\n    path = \"p\"\n  }\n}\n");
    failure(
        run(&Db::Sqlite, consul.path(), &["init", "--json"], None),
        "unsupported",
    );
    let backend = project("terraform {\n  backend \"consul\" {\n    path = \"p\"\n  }\n}\n");
    let _ = run(&Db::Sqlite, backend.path(), &["init"], None);
    failure(
        run(
            &Db::Sqlite,
            backend.path(),
            &["import", "tfstate", "--json"],
            None,
        ),
        "unsupported",
    );
}
