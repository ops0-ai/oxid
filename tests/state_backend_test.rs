//! StateBackend tests: migrations, optimistic concurrency, multi-resource locks,
//! read-only queries. Postgres variants run only when OXID_TEST_PG_URL is set;
//! each uses its own schema so tests can run in parallel.

#[cfg(feature = "postgres")]
mod common;

use oxid::state::backend::StateBackend;
use oxid::state::error::{redact_url, StateError};
use oxid::state::models::{ResourceState, RunProvenance, WORKSPACE_LOCK_ADDRESS};
use oxid::state::query::{execute_query, QueryFormat};
use oxid::state::schema;
use oxid::state::sqlite::SqliteBackend;
use serde_json::json;
use tempfile::TempDir;

/// A run's provenance with only `holder` and `agent_id`, as runs were recorded before 0.9.
fn prov(holder: &str, agent_id: Option<&str>) -> RunProvenance {
    RunProvenance {
        holder: holder.into(),
        agent_id: agent_id.map(String::from),
        ..Default::default()
    }
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

fn state_err(e: &anyhow::Error) -> &StateError {
    e.downcast_ref::<StateError>()
        .unwrap_or_else(|| panic!("expected StateError, got: {e:#}"))
}

// ─── Shared scenarios (run against every backend) ──────────────────────────

/// `oxid query` never shows a secret: sensitive values (by `sensitive_attrs`, each by its
/// path), copies of them, sensitive outputs, unmasked history, journal objects and provider
/// private data are redacted, and the tables themselves cannot be read around that.
/// `bypasses` are queries that try to reach the unredacted tables: each must fail or show
/// no secret.
/// `legacy` makes every history row so far one written before oxid recorded `stored_masked`.
async fn check_query_redacts_secrets(
    b: &dyn StateBackend,
    bypasses: &[String],
    legacy: impl AsyncFnOnce(),
) {
    let ws = b.create_workspace("redact").await.unwrap();
    b.lock_all(&ws).await;
    let mut r = ResourceState::new(&ws, "random_password", "p", "random_password.p");
    let attrs = serde_json::json!({
        "id": "p1", "length": 16, "result": "hunter2-attr",
        "keepers": {"plain": "visible", "key": "hunter2-nested"},
    });
    r.attributes_json = attrs.to_string();
    r.sensitive_attrs = s(&["result", r#"keepers["key"]"#]);
    r.private = b"hunter2-private".to_vec();
    b.upsert(&r).await.unwrap();
    // History rows stored unmasked (as before 0.5.0), of this resource and of one since
    // deleted; a journal entry; a sensitive output.
    for address in [r.address.as_str(), "random_password.gone"] {
        b.record_resource_history(&ws, address, "create", Some(&attrs.to_string()), None, H)
            .await
            .unwrap();
    }
    // Providers copy a marked value into an attribute no mark covers (`terraform_data.output`,
    // a dynamic value written with its type): whole, inside a list or map, or within a string.
    let typed = |t: serde_json::Value, v: serde_json::Value| serde_json::json!({ oxid::cty::json::TYPED_KEY: [t, v] });
    let pair = serde_json::json!(["tuple", ["string", "string"]]);
    let obj = serde_json::json!(["object", {"k": "string", "o": "string"}]);
    let copies = [
        (
            "t",
            "input",
            typed("string".into(), "hunter2-copied".into()),
        ),
        (
            "l",
            "input[1]",
            typed(pair, serde_json::json!(["a", "hunter2-listed"])),
        ),
        (
            "m",
            r#"input["k"]"#,
            typed(
                obj,
                serde_json::json!({"k": "hunter2-mapped", "o": "plain"}),
            ),
        ),
    ];
    let mut copied = Vec::new();
    for (name, mark, value) in copies {
        let attrs = serde_json::json!({
            "id": name, "input": value, "output": value,
            "triggers_replace": null, "note": typed("string".into(), "visible".into()),
        });
        copied.push((
            format!("terraform_data.{name}"),
            attrs,
            s(&[mark]),
            "output",
        ));
    }
    // A number, a copy inside a JSON document (escaped), and one inside a longer string.
    let quoted = "hunter2-\"q\"";
    copied.extend([
        (
            "random_pet.p".into(),
            serde_json::json!({"id": "x", "prefix": "hunter2-pfx", "title": "hunter2-pfx-cat"}),
            s(&["prefix"]),
            "title",
        ),
        (
            "random_integer.n".into(),
            serde_json::json!({"id": "n", "seed": 73519, "result": 73519, "min": 1}),
            s(&["seed"]),
            "result",
        ),
        (
            "terraform_data.e".into(),
            serde_json::json!({
                "id": "e", "input": quoted,
                "output": serde_json::json!({ "pw": quoted }).to_string(),
            }),
            s(&["input"]),
            "output",
        ),
    ]);
    // Only what the mark points to is a secret: a tag beside it that `arn` repeats is not.
    let tagged = serde_json::json!({
        "id": "a", "tags": {"token": "hunter2-token", "Name": "visible-name"},
        "arn": "arn:visible-name",
    });
    let mut t = ResourceState::new(&ws, "aws_thing", "a", "aws_thing.a");
    t.attributes_json = tagged.to_string();
    t.sensitive_attrs = s(&[r#"tags["token"]"#]);
    b.upsert(&t).await.unwrap();
    // A sensitive map copied whole: its keys show in the copy too, so the copy's object is
    // masked where a key shows one.
    let keyed = serde_json::json!({"hunter2-keyname": "v1"});
    copied.push((
        "terraform_data.k".into(),
        serde_json::json!({"id": "k", "input": keyed, "output": {"inner": keyed}}),
        s(&["input"]),
        "output",
    ));
    // Number and boolean secrets in strings (`"port-${nonsensitive(var.n)}"`), numbers
    // written another way, a negative one, a number showing a string of digits, a boolean.
    let n_obj = serde_json::json!(["object", {"n": "number", "name": "string", "s": "string"}]);
    let n_input = typed(
        n_obj,
        serde_json::json!({"n": 4821377, "s": "port-4821377", "name": "visible"}),
    );
    copied.extend([
        (
            "terraform_data.nb".to_string(),
            serde_json::json!({"id": "nb", "input": n_input, "output": n_input}),
            s(&[r#"input["n"]"#]),
            "output",
        ),
        (
            "aws_num.f".into(),
            serde_json::json!({
                "id": "f", "port": 4821377, "a": 4821377.0, "b": 4.821377e6,
                "c": "x-4821377.0",
            }),
            s(&["port"]),
            "a",
        ),
        (
            "aws_neg.n".into(),
            serde_json::json!({"id": "n", "off": -61937, "label": "shift-61937"}),
            s(&["off"]),
            "label",
        ),
        (
            "aws_code.c".into(),
            serde_json::json!({"id": "c", "code": "5550123", "num": 5550123}),
            s(&["code"]),
            "num",
        ),
        (
            "aws_flag.g".into(),
            serde_json::json!({"id": "g", "flag": true, "remark": "flag-is-true", "other": true}),
            s(&["flag"]),
            "remark",
        ),
    ]);
    // Only the marked key of a dynamic value is masked; the value shows without its type
    // wrapper, as `show -json` gives it.
    let both = serde_json::json!(["object", {"name": "string", "pw": "string"}]);
    let input = typed(
        both,
        serde_json::json!({"pw": "hunter2-pw", "name": "visible-name"}),
    );
    copied.push((
        "terraform_data.s".into(),
        serde_json::json!({"id": "s", "input": input, "output": input}),
        s(&[r#"input["pw"]"#]),
        "output",
    ));
    for (address, attrs, marks, _) in &copied {
        let (ty, name) = address.split_once('.').unwrap();
        let mut c = ResourceState::new(&ws, ty, name, address);
        c.attributes_json = attrs.to_string();
        c.sensitive_attrs = marks.clone();
        b.upsert(&c).await.unwrap();
        b.record_resource_history(&ws, address, "create", Some(&attrs.to_string()), None, H)
            .await
            .unwrap();
    }
    // A history row with the secret at a path the resource's marks name no longer
    // (`ingress[0]`, now `ingress[1]`): made legacy below, masked by whole attribute.
    let mut g = ResourceState::new(&ws, "aws_sg", "g", "aws_sg.g");
    g.attributes_json =
        serde_json::json!({"id": "g", "ingress": ["open", "hunter2-new"]}).to_string();
    g.sensitive_attrs = s(&["ingress[1]"]);
    b.upsert(&g).await.unwrap();
    let moved = serde_json::json!({"id": "g", "ingress": ["hunter2-old", "x"]}).to_string();
    b.record_resource_history(&ws, "aws_sg.g", "create", Some(&moved), None, H)
        .await
        .unwrap();
    legacy().await;
    // A row stored masked by marks only, as before 0.11.1: its copy is masked when shown.
    let old = serde_json::json!({
        "id": "t", "input": "(sensitive value)",
        "output": typed("string".into(), "hunter2-copied".into()),
    });
    b.record_resource_history(
        &ws,
        "terraform_data.t",
        "update",
        Some(&old.to_string()),
        None,
        H,
    )
    .await
    .unwrap();
    // And history stored masked, as every row is now.
    for (address, attrs, marks, _) in &copied {
        let stored = oxid::executor::engine::history_attributes(attrs, marks).unwrap();
        b.record_resource_history(&ws, address, "update", Some(&stored), None, H)
            .await
            .unwrap();
    }
    // A row stored masked by marks only by a 0.11.0 run, of a resource since deleted: no
    // current row holds the secret its copy shows, so it shows nothing but `id`.
    let run_by = |v: &str| RunProvenance {
        oxid_version: Some(v.into()),
        ..prov("h", None)
    };
    let old_run = b
        .start_run(&ws, "apply", 1, &run_by("0.11.0"))
        .await
        .unwrap();
    let new_run = b
        .start_run(&ws, "apply", 1, &run_by("0.11.2"))
        .await
        .unwrap();
    let gone = serde_json::json!({
        "id": "g", "input": "(sensitive value)",
        "output": typed("string".into(), "hunter2-gone-copy".into()),
    });
    b.record_resource_history(
        &ws,
        "terraform_data.gone",
        "delete",
        Some(&gone.to_string()),
        Some(&old_run),
        H,
    )
    .await
    .unwrap();
    let shown = b
        .query_raw("SELECT address, attributes_json FROM resources ORDER BY address")
        .await
        .unwrap();
    // History is checked below with every table: no secret anywhere.
    for (address, _, _, copy) in &copied {
        let row = shown.iter().find(|r| r["address"] == *address).unwrap();
        let a = &row["attributes_json"];
        assert!(
            a[*copy].to_string().contains("(sensitive value)"),
            "{row:?}"
        );
        assert_ne!(a["id"], "(sensitive value)", "{row:?}");
        if a.get("note").is_some() {
            assert_eq!(a["note"], "visible", "{row:?}");
        }
    }
    // The list and map copies: only the copied element.
    let a = |address: &str| {
        let row = shown.iter().find(|r| r["address"] == address).unwrap();
        row["attributes_json"].clone()
    };
    assert_eq!(
        a("terraform_data.l")["output"],
        json!(["a", "(sensitive value)"])
    );
    assert_eq!(
        a("terraform_data.m")["output"],
        json!({"k": "(sensitive value)", "o": "plain"})
    );
    let nb = a("terraform_data.nb");
    for attr in ["input", "output"] {
        let shown = &nb[attr];
        assert_eq!(shown["s"], "(sensitive value)", "{nb}");
        assert_eq!(shown["name"], "visible", "{nb}");
    }
    let f = a("aws_num.f");
    for attr in ["a", "b", "c"] {
        assert_eq!(f[attr], "(sensitive value)", "{f}");
    }
    assert_eq!(a("aws_flag.g")["other"], "(sensitive value)");
    let masked_pw = json!({"pw": "(sensitive value)", "name": "visible-name"});
    assert_eq!(a("terraform_data.s")["input"], masked_pw);
    assert_eq!(a("terraform_data.s")["output"], masked_pw);
    // JSON operators read the plain value (both backends have `->` and `->>`).
    let name = b
        .query_raw(
            "SELECT attributes_json -> 'input' ->> 'name' AS n FROM resources \
             WHERE address = 'terraform_data.s'",
        )
        .await
        .unwrap();
    assert_eq!(name[0]["n"], "visible-name", "{name:?}");
    let row = shown
        .iter()
        .find(|r| r["address"] == "aws_thing.a")
        .unwrap();
    let a = &row["attributes_json"];
    assert_eq!(
        a["tags"],
        json!({"token": "(sensitive value)", "Name": "visible-name"}),
        "{row:?}"
    );
    assert_eq!(a["arn"], "arn:visible-name", "{row:?}");
    let n = shown
        .iter()
        .find(|r| r["address"] == "random_integer.n")
        .unwrap();
    assert_eq!(n["attributes_json"]["min"], 1, "{n:?}");
    // A row stored masked, as every row is now, of a resource since replaced or deleted: shown
    // as stored, its non-secret attributes included.
    let masked = serde_json::json!({
        "id": "m1", "triggers": {"gateway": "visible-trigger"}, "result": "(sensitive value)",
    });
    b.record_resource_history(
        &ws,
        "random_pet.gone",
        "delete",
        Some(&masked.to_string()),
        Some(&new_run),
        H,
    )
    .await
    .unwrap();
    let rows = b
        .query_raw("SELECT address, attributes_json FROM resource_history ORDER BY address")
        .await
        .unwrap();
    let row = |a: &str| &rows.iter().find(|r| r["address"] == a).unwrap()["attributes_json"];
    assert_eq!(row("random_pet.gone"), &masked, "{rows:?}");
    assert_eq!(row("random_password.gone")["length"], "(sensitive value)");
    assert_eq!(row("aws_sg.g")["ingress"], "(sensitive value)", "{rows:?}");
    assert_eq!(
        row("terraform_data.gone"),
        &json!({"id": "g", "input": "(sensitive value)", "output": "(sensitive value)"})
    );
    b.add_pending_op(
        &oxid::state::models::PendingOp {
            id: "op-redact".into(),
            workspace_id: ws.clone(),
            run_id: None,
            address: r.address.clone(),
            action: "update".into(),
            planned_json: Some(attrs.to_string()),
            created_at: chrono::Utc::now().to_rfc3339(),
        },
        H,
    )
    .await
    .unwrap();
    b.set_output(&ws, "", "pw", "\"hunter2-output\"", true, H)
        .await
        .unwrap();
    b.set_output(&ws, "", "plain", "\"shown\"", false, H)
        .await
        .unwrap();

    let rows = b
        .query_raw(
            "SELECT attributes_json, private FROM resources WHERE address = 'random_password.p'",
        )
        .await
        .unwrap();
    let a = &rows[0]["attributes_json"];
    assert_eq!(a["result"], "(sensitive value)", "{rows:?}");
    assert_eq!(
        a["keepers"],
        json!({"plain": "visible", "key": "(sensitive value)"}),
        "{rows:?}"
    );
    assert_eq!((&a["id"], &a["length"]), (&"p1".into(), &16.into()));
    assert!(rows[0]["private"].is_null(), "{rows:?}");
    let outputs = b
        .query_raw("SELECT output_name, output_value FROM resource_outputs ORDER BY output_name")
        .await
        .unwrap();
    assert_ne!(outputs[0]["output_value"], "(sensitive value)");
    assert_eq!(outputs[1]["output_value"], "(sensitive value)");
    // Nothing anywhere: every column of every table that holds a secret.
    for table in [
        "resources",
        "resource_history",
        "pending_ops",
        "resource_outputs",
    ] {
        let count = format!("SELECT COUNT(*) AS n FROM {table}");
        let n = b.query_raw(&count).await.unwrap();
        assert!(n[0]["n"].as_i64() >= Some(1), "{table}");
        let all = b
            .query_raw(&format!("SELECT * FROM {table}"))
            .await
            .unwrap();
        assert!(!all.is_empty(), "{table}");
        let text = serde_json::to_string(&all).unwrap();
        // `private` would show as hex on SQLite.
        let private_hex = hex::encode(b"hunter2-private");
        assert!(
            !text.contains("hunter2") && !text.contains(&private_hex),
            "{table}: {text}"
        );
        // The digit secrets in the columns that hold values only: a timestamp or row id can
        // hold the same digits by chance (`captured_at` 16:32:37.619378 holds 61937).
        let values: Vec<&serde_json::Value> = (all.iter())
            .flat_map(|r| ["attributes_json", "output_value", "planned_json"].map(|c| &r[c]))
            .collect();
        let values = serde_json::to_string(&values).unwrap();
        for secret in ["4821377", "61937", "5550123", "flag-is-true"] {
            assert!(!values.contains(secret), "{table}: {secret}: {values}");
        }
    }
    for sql in bypasses {
        let text = match b.query_raw(sql).await {
            Ok(rows) => serde_json::to_string(&rows).unwrap(),
            Err(e) => format!("{e:#}"),
        };
        assert!(!text.contains("hunter2"), "{sql}: {text}");
    }
}

/// Redaction reads each row's secrets once: many strings and many marks per resource stay
/// quick (a guard against matching every string against every mark's values again).
async fn check_query_redaction_scales(b: &dyn StateBackend) {
    let ws = b.create_workspace("scale").await.unwrap();
    b.lock_all(&ws).await;
    let marks: Vec<String> = (0..20).map(|j| format!(r#"input["k{j}"]"#)).collect();
    for i in 0..200 {
        let input: serde_json::Map<String, serde_json::Value> = (0..200)
            .map(|j| {
                (
                    format!("k{j}"),
                    format!("value-{i}-{j}-of-the-input").into(),
                )
            })
            .collect();
        // `other` shows none of them: every one of its strings is looked at.
        let other: Vec<String> = (0..200).map(|j| format!("plain-{i}-{j}")).collect();
        let attrs = serde_json::json!({
            "id": i.to_string(), "input": input, "output": input, "other": other,
        });
        let address = format!("terraform_data.r{i}");
        let mut r = ResourceState::new(&ws, "terraform_data", &format!("r{i}"), &address);
        r.attributes_json = attrs.to_string();
        r.sensitive_attrs = marks.clone();
        b.upsert(&r).await.unwrap();
        let stored = oxid::executor::engine::history_attributes(&attrs, &marks).unwrap();
        b.record_resource_history(&ws, &address, "create", Some(&stored), None, H)
            .await
            .unwrap();
    }
    let start = std::time::Instant::now();
    for table in ["resources", "resource_history"] {
        let sql = format!("SELECT attributes_json FROM {table} WHERE workspace_id = '{ws}'");
        let rows = b.query_raw(&sql).await.unwrap();
        assert_eq!(rows.len(), 200, "{table}");
        let text = serde_json::to_string(&rows).unwrap();
        // `input["k0"]`'s values (history keeps the unmarked keys of `input`).
        assert!(!text.contains("-0-of-the-input"), "{table}");
        assert!(text.contains("plain-0-0"), "{table}");
    }
    let took = start.elapsed();
    assert!(took < std::time::Duration::from_secs(10), "{took:?}");
}

/// Provider private data and the resource schema version round-trip through every write path.
async fn check_private_and_schema_version(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let mut r = ResourceState::new(&ws, "random_password", "p", "random_password.p");
    r.private = vec![0, 1, 2, 255];
    r.schema_version = Some(3);
    b.upsert(&r).await.unwrap();
    let got = b.get_resource(&ws, &r.address).await.unwrap().unwrap();
    assert_eq!(got.private, vec![0, 1, 2, 255]);
    assert_eq!(got.schema_version, Some(3));

    // Checked update replaces both; empty private is stored as NULL and reads back empty.
    let mut next = got.clone();
    next.private = vec![];
    next.schema_version = Some(4);
    b.upsert_resource_checked(&next, Some(got.version), H)
        .await
        .unwrap();
    let got = &b.list_resources(&ws, &Default::default()).await.unwrap()[0];
    assert!(got.private.is_empty());
    assert_eq!(got.schema_version, Some(4));
    let rows = b
        .query_raw("SELECT COUNT(*) AS n FROM resources WHERE private IS NULL")
        .await
        .unwrap();
    assert_eq!(rows[0]["n"], 1);

    // Terraform state carries private as base64 and the schema version per instance.
    let tfstate = r#"{"version":4,"resources":[{"mode":"managed","type":"aws_sqs_queue","name":"q",
        "provider":"provider[\"registry.terraform.io/hashicorp/aws\"]",
        "instances":[{"schema_version":1,"private":"eyJhIjoxfQ==","attributes":{"id":"q1"}}]}]}"#;
    b.import_tfstate(&ws, tfstate, None, H).await.unwrap();
    let q = b
        .get_resource(&ws, "aws_sqs_queue.q")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(q.private, br#"{"a":1}"#);
    assert_eq!(q.schema_version, Some(1));
    // Sync updates them for an existing address too.
    b.sync_tfstate(
        &ws,
        &tfstate
            .replace("eyJhIjoxfQ==", "eyJhIjoyfQ==")
            .replace("\"schema_version\":1", "\"schema_version\":2"),
        None,
        H,
    )
    .await
    .unwrap();
    let q = b
        .get_resource(&ws, "aws_sqs_queue.q")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(q.private, br#"{"a":2}"#);
    assert_eq!(q.schema_version, Some(2));
}

async fn addresses(b: &dyn StateBackend, ws: &str) -> Vec<String> {
    let mut v: Vec<String> = b
        .list_resources(ws, &Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.address)
        .collect();
    v.sort();
    v
}

/// Imported and synced Terraform state is stored at the addresses the configuration expands
/// to: `for_each` keys quoted, `count` indexes bare, data sources prefixed with `data.`.
async fn check_tfstate_addresses(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let tfstate = r#"{"version":4,"resources":[
        {"mode":"managed","type":"null_resource","name":"x","instances":[
            {"index_key":"a","attributes":{"id":"1"}},{"index_key":"b","attributes":{"id":"2"}}]},
        {"mode":"managed","type":"null_resource","name":"n","instances":[
            {"index_key":0,"attributes":{"id":"3"}}]},
        {"mode":"data","type":"null_data_source","name":"d","instances":[
            {"attributes":{"id":"4"}}]}],
        "outputs":{"o":{"value":"v","type":"string"}}}"#;
    let want = [
        "data.null_data_source.d",
        "null_resource.n[0]",
        "null_resource.x[\"a\"]",
        "null_resource.x[\"b\"]",
    ];
    let imported = b.import_tfstate(&ws, tfstate, None, H).await.unwrap();
    assert_eq!(addresses(b, &ws).await, want);
    // What it wrote, for the fidelity report (design 0010, 7).
    let written: Vec<&str> = (imported.written.rows.iter())
        .map(|r| r.address.as_str())
        .collect();
    assert_eq!(written, want);
    assert_eq!(imported.written.rows[2].attributes_json, r#"{"id":"1"}"#);
    let o = &imported.written.outputs[0];
    assert_eq!(
        (o.output_name.as_str(), o.output_value.as_str()),
        ("o", "\"v\"")
    );
    let a = b
        .get_resource(&ws, "null_resource.x[\"a\"]")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.index_key.as_deref(), Some("a"));
    // Syncing the same state finds every row where it is: nothing removed or added.
    let synced = b.sync_tfstate(&ws, tfstate, None, H).await.unwrap();
    assert_eq!((synced.added, synced.removed), (0, 0));
    assert_eq!(synced.written.rows.len(), want.len());
    assert_eq!(addresses(b, &ws).await, want);
}

/// A Terraform state oxid would import wrongly is refused by import and sync, writing
/// nothing: a module path it cannot read (it would become part of addresses), a deposed
/// object (it would replace the current one, also in a module), and a format other than 4 (a
/// pre-0.12 state has no `resources`, so nothing would be imported).
async fn check_tfstate_refusals(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let root = r#"{"mode":"managed","type":"random_id","name":"x","instances":[{"attributes":{"id":"root"}}]}"#;
    let cases = [
        (
            format!(
                r#"{{"version":4,"resources":[{root},
                {{"module":"module.m[x]","mode":"managed","type":"random_id","name":"x",
                  "instances":[{{"attributes":{{"id":"in-module"}}}}]}}]}}"#
            ),
            "module `module.m[x]`",
        ),
        // Keys holding `"` or `\` (oxid writes keys unescaped, so they would not read back).
        (
            format!(
                r#"{{"version":4,"resources":[{root},
                {{"mode":"managed","type":"random_id","name":"k",
                  "instances":[{{"index_key":"p\"]q","attributes":{{"id":"1"}}}}]}}]}}"#
            ),
            "cannot store: random_id.k[\"p\"]q\"]",
        ),
        // Reads back as the same address, but its key holds `"`.
        (
            format!(
                r#"{{"version":4,"resources":[{root},
                {{"mode":"managed","type":"random_id","name":"k",
                  "instances":[{{"index_key":"x[\"y","attributes":{{"id":"1"}}}}]}}]}}"#
            ),
            "cannot store: random_id.k[\"x[\"y\"]",
        ),
        (
            format!(
                r#"{{"version":4,"resources":[{root},
                {{"module":"module.s[\"a\\\"b\"]","mode":"managed","type":"random_id","name":"x",
                  "instances":[{{"attributes":{{"id":"1"}}}}]}}]}}"#
            ),
            "cannot store: module.s[\"a\\\"b\"].random_id.x",
        ),
        (
            r#"{"version":3,"modules":[{"path":["root"],"resources":{"random_id.x":{}}}]}"#
                .to_string(),
            "format version 3",
        ),
        (
            format!(r#"{{"resources":[{root}]}}"#),
            "format version (none)",
        ),
    ];
    for (state, names) in &cases {
        let e = b.import_tfstate(&ws, state, None, H).await.unwrap_err();
        assert!(format!("{e:#}").contains(names), "{e:#}");
        let e = b.sync_tfstate(&ws, state, None, H).await.unwrap_err();
        assert!(format!("{e:#}").contains(names), "{e:#}");
        assert!(addresses(b, &ws).await.is_empty(), "{state}");
    }
    assert_eq!(b.get_workspace(ws_name).await.unwrap().unwrap().serial, 0);
}

/// Terraform state at `serial` with one `aws_instance` instance per (name, index key, id).
fn instances_state(serial: u64, instances: &[(&str, Option<u64>, &str)]) -> String {
    let resources: Vec<serde_json::Value> = instances
        .iter()
        .map(|(name, key, id)| {
            let mut instance = json!({ "schema_version": 1, "attributes": { "id": id } });
            if let Some(key) = key {
                instance["index_key"] = json!(key);
            }
            json!({
                "mode": "managed", "type": "aws_instance", "name": name,
                "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
                "instances": [instance],
            })
        })
        .collect();
    json!({ "version": 4, "serial": serial, "lineage": "l-moved", "resources": resources })
        .to_string()
}

/// A newer state that moved an object (`count = 1` added: `x` is `x[0]` now) is not imported
/// next to the rows: that would track `i-1` twice, and the next plan would destroy it as `x`.
async fn check_reimport_moved(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    b.import_tfstate(&ws, &instances_state(10, &[("x", None, "i-1")]), None, H)
        .await
        .unwrap();
    let moved = instances_state(11, &[("x", Some(0), "i-1"), ("y", None, "i-2")]);
    let e = b.import_tfstate(&ws, &moved, None, H).await.unwrap_err();
    let e = format!("{e:#}");
    assert!(
        e.contains("aws_instance.x -> aws_instance.x[0] (aws_instance \"i-1\")")
            && e.contains("`oxid sync`"),
        "{e}"
    );
    // Nothing written, also not the other, new object.
    assert_eq!(addresses(b, &ws).await, ["aws_instance.x"]);
    // Another object at a new address is imported as before.
    let other = instances_state(11, &[("x", None, "i-1"), ("z", None, "i-3")]);
    b.import_tfstate(&ws, &other, None, H).await.unwrap();
    assert_eq!(
        addresses(b, &ws).await,
        ["aws_instance.x", "aws_instance.z"]
    );
}

/// Importing into an emptied workspace keeps the serial (it never goes back) and gives new
/// versions above every earlier one.
async fn check_import_into_emptied_workspace(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    b.import_tfstate(&ws, &instances_state(50, &[("x", None, "i-1")]), None, H)
        .await
        .unwrap();
    let old = b
        .get_resource(&ws, "aws_instance.x")
        .await
        .unwrap()
        .unwrap();
    b.delete(&ws, "aws_instance.x").await.unwrap();
    let before = b.get_workspace(ws_name).await.unwrap().unwrap().serial;
    assert!(before >= 50, "{before}");
    b.import_tfstate(&ws, &instances_state(3, &[("x", None, "i-9")]), None, H)
        .await
        .unwrap();
    let after = b.get_workspace(ws_name).await.unwrap().unwrap().serial;
    assert!(after >= before, "serial went from {before} to {after}");
    let new = b
        .get_resource(&ws, "aws_instance.x")
        .await
        .unwrap()
        .unwrap();
    assert!(
        new.version > old.version,
        "{} after {}",
        new.version,
        old.version
    );
}

/// A mirror's state: `aws_instance.x` (with a deposed object, with `deposed`) and `outputs`.
fn mirror_state(serial: i64, outputs: serde_json::Value, deposed: bool) -> String {
    let mut instances = vec![json!({"schema_version": 0, "attributes": {"id": "i-1"}})];
    if deposed {
        instances
            .push(json!({"deposed": "00000001", "schema_version": 0, "attributes": {"id": "i-0"}}));
    }
    json!({
        "version": 4, "serial": serial, "lineage": "l-mirror", "outputs": outputs,
        "resources": [{
            "mode": "managed", "type": "aws_instance", "name": "x",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": instances,
        }],
    })
    .to_string()
}

/// A sync leaves the outputs and deposed objects of the state it syncs, not those of earlier
/// ones: a removed output (a password) or a deposed object the source destroyed is gone.
async fn check_sync_prunes_outputs_and_deposed(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let both = json!({
        "kept": {"value": "a", "type": "string"},
        "gone": {"value": "b", "type": "string"},
    });
    let deposed = || async {
        let ops = b.list_pending_ops(&ws, H).await.unwrap();
        ops.iter().filter(|o| o.action == "deposed").count()
    };
    let names = || async {
        let outputs = b.list_outputs(&ws, None).await.unwrap();
        outputs
            .into_iter()
            .map(|o| o.output_name)
            .collect::<Vec<_>>()
    };
    b.sync_tfstate(&ws, &mirror_state(1, both.clone(), true), None, H)
        .await
        .unwrap();
    assert_eq!(deposed().await, 1);
    // Synced again: still once.
    b.sync_tfstate(&ws, &mirror_state(2, both, true), None, H)
        .await
        .unwrap();
    assert_eq!(deposed().await, 1);
    assert_eq!(names().await, ["gone", "kept"]);
    let kept = json!({"kept": {"value": "a", "type": "string"}});
    b.sync_tfstate(&ws, &mirror_state(3, kept, false), None, H)
        .await
        .unwrap();
    assert_eq!(deposed().await, 0);
    assert_eq!(names().await, ["kept"]);
}

/// One state's lineage goes into one workspace: of two imports of it at once into two
/// workspaces (`a` and `b` are two connections, as two processes have), each in its run,
/// exactly one succeeds, and a sync into the other is refused too.
async fn check_one_lineage_one_workspace(a: &dyn StateBackend, b: &dyn StateBackend) {
    let wa = a.create_workspace("a").await.unwrap();
    a.lock_all(&wa).await;
    let wb = a.create_workspace("b").await.unwrap();
    a.lock_all(&wb).await;
    let source = RunProvenance {
        details: Some(json!({"state_source": {"lineage": "l-mirror"}})),
        ..prov(H, None)
    };
    for ws in [&wa, &wb] {
        a.start_run(ws, "import", 0, &source).await.unwrap();
    }
    let state = mirror_state(1, json!({}), false);
    let (ra, rb) = tokio::join!(
        a.import_tfstate(&wa, &state, None, H),
        b.import_tfstate(&wb, &state, None, H)
    );
    let (loser, e) = match (ra, rb) {
        (Ok(_), Err(e)) => (&wb, e),
        (Err(e), Ok(_)) => (&wa, e),
        (ra, rb) => panic!("{:?} {:?}", ra.map(drop), rb.map(drop)),
    };
    assert!(
        format!("{e:#}").contains("is already imported as workspace"),
        "{e:#}"
    );
    assert_eq!(a.count_resources(loser).await.unwrap(), 0);
    let e = b.sync_tfstate(loser, &state, None, H).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("is already imported as workspace"),
        "{e:#}"
    );
}

/// A run that failed after it committed rows (a partly failed `destroy -target`) is the
/// workspace's last write, as a succeeded one; a failed run that wrote nothing is not.
async fn check_failed_run_that_wrote_is_a_write(b: &dyn StateBackend) {
    let ws = b.create_workspace("ws").await.unwrap();
    let source = RunProvenance {
        details: Some(json!({"state_source": {"lineage": "l"}})),
        ..prov(H, None)
    };
    let import = b.start_run(&ws, "import", 0, &source).await.unwrap();
    b.complete_run(&import, "succeeded", 0, 0, None, None)
        .await
        .unwrap();
    let idle = b.start_run(&ws, "apply", 1, &prov(H, None)).await.unwrap();
    b.complete_run(&idle, "failed", 0, 1, None, None)
        .await
        .unwrap();
    let origin = b.workspace_origin(&ws).await.unwrap();
    assert_eq!(origin.last_write, Some((import.clone(), "import".into())));
    let destroy = b
        .start_run(&ws, "destroy", 2, &prov(H, None))
        .await
        .unwrap();
    b.acquire_locks(&ws, &s(&["t.a"]), H, 60).await.unwrap();
    (b.record_resource_history(&ws, "t.a", "delete", None, Some(&destroy), H))
        .await
        .unwrap();
    b.complete_run(&destroy, "failed", 1, 1, None, None)
        .await
        .unwrap();
    let origin = b.workspace_origin(&ws).await.unwrap();
    assert_eq!(origin.last_write, Some((destroy, "destroy".into())));
}

/// Every state write is fenced: once the lease of holder `A` (its workspace lock) has expired,
/// no mutating call of `A`'s succeeds, and nothing changes (the serial stays).
async fn check_lost_lease_writes_nothing(b: &dyn StateBackend) {
    use oxid::state::models::{
        BatchWrite, ChangeCommit, JournalClear, Move, PendingOp, Pin, RowWrite,
    };
    let ws = b.create_workspace("ws").await.unwrap();
    let all = s(&[WORKSPACE_LOCK_ADDRESS]);
    let lease = b.acquire_locks(&ws, &all, "A", 600).await.unwrap();
    let mut r = ResourceState::new(&ws, "t", "a", "t.a");
    r.provider_source = "hashicorp/aws".into();
    let v = b.upsert_resource_checked(&r, None, "A").await.unwrap();
    let op = |address: &str| PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: None,
        address: address.into(),
        action: "update".into(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let journaled = op("t.a");
    b.add_pending_op(&journaled, "A").await.unwrap();
    b.set_output(&ws, "", "o", "1", false, "A").await.unwrap();
    let id = b.get_resource(&ws, "t.a").await.unwrap().unwrap().id;
    // The lease ends: released, then held again with a TTL that runs out.
    let ids: Vec<String> = lease.into_iter().map(|l| l.lock_id).collect();
    b.release_locks(&ids).await.unwrap();
    b.acquire_locks(&ws, &all, "A", 1).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let serial = b.workspace_serial(&ws).await.unwrap();

    let state = mirror_state(1, json!({"o": {"value": "2", "type": "string"}}), false);
    let mut changed = r.clone();
    changed.attributes_json = r#"{"id":"2"}"#.into();
    let change = ChangeCommit {
        workspace_id: &ws,
        address: "t.a",
        run_id: None,
        write: RowWrite::Upsert(&changed, Some(v)),
        history_action: "update",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    };
    let moves = [Move {
        from: "t.a".into(),
        to: "t.b".into(),
        expected_version: v,
        revision: None,
    }];
    let pin = Pin {
        commit: "c".into(),
        tree: None,
        advance: false,
    };
    let outputs = [(
        "o".to_string(),
        "3".to_string(),
        false,
        "\"string\"".to_string(),
    )];
    let (new_op, deps) = (op("t.a"), [(id.clone(), "explicit".to_string())]);
    let writes: Vec<(&str, anyhow::Result<()>)> = vec![
        (
            "set_workspace_pin",
            b.set_workspace_pin(&ws, Some(&pin), None, "A")
                .await
                .map(drop),
        ),
        (
            "set_workspace_lineage",
            b.set_workspace_lineage(&ws, "l", 99, "A").await,
        ),
        (
            "set_dependencies",
            b.set_dependencies(&id, &deps, "A").await,
        ),
        (
            "upsert_resource_checked",
            b.upsert_resource_checked(&changed, Some(v), "A")
                .await
                .map(drop),
        ),
        (
            "delete_resource_checked",
            b.delete_resource_checked(&ws, "t.a", v, "A").await,
        ),
        (
            "move_resources",
            b.move_resources(&ws, &moves, "A").await.map(drop),
        ),
        ("add_pending_op", b.add_pending_op(&new_op, "A").await),
        (
            "clear_pending_ops",
            b.clear_pending_ops(&ws, "t.a", true, "A").await.map(drop),
        ),
        (
            "remove_pending_op",
            b.remove_pending_op(&journaled.id, "A").await,
        ),
        (
            "commit_change",
            b.commit_change(&change, "A").await.map(drop),
        ),
        (
            "commit_batch",
            b.commit_batch(&[BatchWrite::Change(change)], "A")
                .await
                .map(drop),
        ),
        (
            "replace_provider",
            b.replace_provider(&ws, "hashicorp/aws", "example.com/a/aws", None, "A")
                .await
                .map(drop),
        ),
        (
            "record_resource_provider",
            b.record_resource_provider(&ws, "t.a", "hashicorp/aws", "x/aws", "A")
                .await,
        ),
        (
            "record_resource_history",
            b.record_resource_history(&ws, "t.a", "update", None, None, "A")
                .await,
        ),
        (
            "set_output",
            b.set_output(&ws, "", "o", "2", false, "A").await,
        ),
        ("retain_outputs", b.retain_outputs(&ws, "", &[], "A").await),
        ("clear_outputs", b.clear_outputs(&ws, "", "A").await),
        (
            "set_outputs_if_serial",
            b.set_outputs_if_serial(&ws, &outputs, "A", serial)
                .await
                .map(drop),
        ),
        (
            "import_tfstate",
            b.import_tfstate(&ws, &state, None, "A").await.map(drop),
        ),
        (
            "sync_tfstate",
            b.sync_tfstate(&ws, &state, None, "A").await.map(drop),
        ),
    ];
    for (call, written) in writes {
        let e = written
            .err()
            .unwrap_or_else(|| panic!("{call} wrote after the lease was lost"));
        assert!(
            matches!(
                e.downcast_ref::<StateError>(),
                Some(StateError::NotLocked { .. })
            ),
            "{call}: {e:#}"
        );
    }
    assert_eq!(b.workspace_serial(&ws).await.unwrap(), serial);
    let row = b.get_resource(&ws, "t.a").await.unwrap().unwrap();
    assert_eq!(
        (row.version, row.provider_source.as_str()),
        (v, "hashicorp/aws")
    );
    assert_eq!(b.list_pending_ops(&ws, "A").await.unwrap().len(), 1);
    assert_eq!(
        b.get_output(&ws, "", "o")
            .await
            .unwrap()
            .unwrap()
            .output_value,
        "1"
    );
    assert!(b.get_workspace("ws").await.unwrap().unwrap().pin.is_none());
}

/// Re-importing a state whose output became sensitive stores it sensitive.
async fn check_reimport_output_sensitive(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let plain = json!({"o": {"value": "v", "type": "string"}});
    b.import_tfstate(&ws, &mirror_state(1, plain, false), None, H)
        .await
        .unwrap();
    let secret = json!({"o": {"value": "v", "type": "string", "sensitive": true}});
    b.import_tfstate(&ws, &mirror_state(2, secret, false), None, H)
        .await
        .unwrap();
    let o = b.get_output(&ws, "", "o").await.unwrap().unwrap();
    assert!(o.sensitive, "{o:?}");
    assert_eq!(o.output_value, "\"v\"");
}

async fn check_versions(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let serial0 = b.get_workspace(ws_name).await.unwrap().unwrap().serial;
    let mut r = ResourceState::new(&ws, "aws_s3_bucket", "a", "aws_s3_bucket.a");

    assert_eq!(b.upsert_resource_checked(&r, None, H).await.unwrap(), 1);
    let e = b.upsert_resource_checked(&r, None, H).await.unwrap_err();
    assert!(matches!(
        state_err(&e),
        StateError::StaleResource {
            expected: None,
            actual: Some(1),
            ..
        }
    ));

    r.attributes_json = r#"{"id":"x"}"#.into();
    assert_eq!(b.upsert_resource_checked(&r, Some(1), H).await.unwrap(), 2);
    let e = b.upsert_resource_checked(&r, Some(1), H).await.unwrap_err();
    assert!(matches!(
        state_err(&e),
        StateError::StaleResource {
            expected: Some(1),
            actual: Some(2),
            ..
        }
    ));
    let e = ResourceState::new(&ws, "aws_s3_bucket", "zz", "aws_s3_bucket.zz");
    let err = b.upsert_resource_checked(&e, Some(3), H).await.unwrap_err();
    assert!(matches!(
        state_err(&err),
        StateError::StaleResource { actual: None, .. }
    ));

    // Unchecked writes bump the version too.
    b.upsert(&r).await.unwrap();
    let got = b
        .get_resource(&ws, "aws_s3_bucket.a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.version, 3);
    assert_eq!(got.attributes_json, r#"{"id":"x"}"#);

    let v = b
        .get_resource_versions(&ws, &s(&["aws_s3_bucket.a", "missing"]))
        .await
        .unwrap();
    assert_eq!(v.len(), 1);
    assert_eq!(v["aws_s3_bucket.a"], 3);
    assert!(b.get_resource_versions(&ws, &[]).await.unwrap().is_empty());

    let e = b
        .delete_resource_checked(&ws, "aws_s3_bucket.a", 2, H)
        .await
        .unwrap_err();
    assert!(matches!(
        state_err(&e),
        StateError::StaleResource {
            actual: Some(3),
            ..
        }
    ));
    b.delete_resource_checked(&ws, "aws_s3_bucket.a", 3, H)
        .await
        .unwrap();
    assert!(b
        .get_resource(&ws, "aws_s3_bucket.a")
        .await
        .unwrap()
        .is_none());

    // 2 successful checked writes + 1 unchecked + 1 checked delete = 4 serial bumps.
    let w = b.get_workspace(ws_name).await.unwrap().unwrap();
    assert_eq!(w.serial, serial0 + 4);
    assert_eq!(w.lineage.len(), 36);

    // Versions never repeat for an address: a row deleted and written again (a destroy-first
    // replacement) must not get a version a plan made before the delete could hold.
    for checked in [false, true] {
        let before = b
            .get_resource(&ws, "aws_s3_bucket.a")
            .await
            .unwrap()
            .map_or(3, |r| r.version);
        b.delete(&ws, "aws_s3_bucket.a").await.unwrap();
        if checked {
            b.upsert_resource_checked(&r, None, H).await.unwrap();
        } else {
            b.upsert(&r).await.unwrap();
        }
        let again = b
            .get_resource(&ws, "aws_s3_bucket.a")
            .await
            .unwrap()
            .unwrap();
        assert!(again.version > before, "{} after {before}", again.version);
    }
}

/// A move rewrites the row in place, in one version-checked write: never two rows (the
/// object at both addresses) or none.
async fn check_move(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let mut r = ResourceState::new(&ws, "null_resource", "x", "null_resource.x");
    r.attributes_json = r#"{"id":"1"}"#.into();
    let v = b.upsert_resource_checked(&r, None, H).await.unwrap();
    b.record_resource_history(&ws, "null_resource.x", "create", None, None, H)
        .await
        .unwrap();
    let taken = ResourceState::new(&ws, "null_resource", "y", "null_resource.y");
    b.upsert_resource_checked(&taken, None, H).await.unwrap();
    let serial0 = b.get_workspace(ws_name).await.unwrap().unwrap().serial;

    // A stale version or a taken destination changes nothing.
    let e = b
        .move_resource(
            &ws,
            "null_resource.x",
            "null_resource.x[0]",
            "x",
            Some("0"),
            v + 1,
            H,
        )
        .await
        .unwrap_err();
    assert!(matches!(state_err(&e), StateError::StaleResource { .. }));
    let e = b
        .move_resource(&ws, "null_resource.x", "null_resource.y", "y", None, v, H)
        .await
        .unwrap_err();
    assert!(matches!(state_err(&e), StateError::StaleResource { .. }));
    assert_eq!(
        addresses(b, &ws).await,
        ["null_resource.x", "null_resource.y"]
    );

    let moved = b
        .move_resource(
            &ws,
            "null_resource.x",
            "null_resource.x[0]",
            "x",
            Some("0"),
            v,
            H,
        )
        .await
        .unwrap();
    assert!(moved > v);
    assert_eq!(
        addresses(b, &ws).await,
        ["null_resource.x[0]", "null_resource.y"]
    );
    let got = b
        .get_resource(&ws, "null_resource.x[0]")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((got.id, got.version), (r.id, moved));
    assert_eq!(got.index_key.as_deref(), Some("0"));
    assert_eq!(got.attributes_json, r#"{"id":"1"}"#);
    let history = b
        .get_resource_history(&ws, "null_resource.x[0]", 10)
        .await
        .unwrap();
    // The create, then the move's own row (design 0008, 22.5 rule 8).
    let actions: Vec<&str> = history.iter().map(|h| h.action.as_str()).collect();
    assert_eq!(actions, ["move", "create"]);
    assert_eq!(
        b.get_workspace(ws_name).await.unwrap().unwrap().serial,
        serial0 + 1
    );
}

async fn check_locks(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();

    // Sorted, de-duplicated, all-or-nothing.
    let held = b
        .acquire_locks(&ws, &s(&["b", "a", "b"]), "alice", 300)
        .await
        .unwrap();
    let addrs: Vec<_> = held.iter().map(|l| l.resource_address.as_str()).collect();
    assert_eq!(addrs, ["a", "b"]);

    let e = b
        .acquire_locks(&ws, &s(&["c", "b"]), "bob", 300)
        .await
        .unwrap_err();
    match state_err(&e) {
        StateError::LockHeld {
            address, holder, ..
        } => {
            assert_eq!(address, "b");
            assert_eq!(holder, "alice");
        }
        other => panic!("unexpected {other:?}"),
    }
    // Nothing partial was left behind: "c" is still free.
    let c = b.acquire_locks(&ws, &s(&["c"]), "bob", 300).await.unwrap();

    // Workspace lock conflicts with any resource lock, and vice versa.
    assert_held(
        b.acquire_locks(&ws, &s(&[WORKSPACE_LOCK_ADDRESS]), "carol", 300)
            .await,
    );
    let ids: Vec<String> = held.iter().chain(&c).map(|l| l.lock_id.clone()).collect();
    b.release_locks(&ids).await.unwrap();
    b.release_locks(&ids).await.unwrap(); // idempotent
    let wl = b
        .acquire_locks(&ws, &s(&[WORKSPACE_LOCK_ADDRESS]), "carol", 300)
        .await
        .unwrap();
    assert_held(b.acquire_locks(&ws, &s(&["z"]), "dave", 300).await);
    b.release_locks(&[wl[0].lock_id.clone()]).await.unwrap();

    // TTL expiry: an expired lock is reclaimable.
    b.acquire_locks(&ws, &s(&["t"]), "eve", 1).await.unwrap();
    assert_held(b.acquire_locks(&ws, &s(&["t"]), "frank", 1).await);
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    let t = b.acquire_locks(&ws, &s(&["t"]), "frank", 60).await.unwrap();
    assert_eq!(t[0].locked_by, "frank");

    // Legacy single-address API shares the same table and semantics.
    let info = oxid::state::models::LockInfo {
        locked_by: "legacy".into(),
        operation: "apply".into(),
        info: None,
        ttl_secs: None,
    };
    assert!(matches!(
        state_err(&b.acquire_lock("t", &ws, &info).await.unwrap_err()),
        StateError::LockHeld { .. }
    ));
    let l = b.acquire_lock("u", &ws, &info).await.unwrap();
    b.release_lock(&l.lock_id).await.unwrap();

    // Huge or zero TTLs never wrap into an already-expired lock.
    let ttls = [("big", u64::MAX), ("zero", 0)];
    for (addr, ttl) in ttls {
        let l = b.acquire_locks(&ws, &s(&[addr]), "g", ttl).await.unwrap();
        assert!(l[0].expires_at.is_none());
        assert_held(b.acquire_locks(&ws, &s(&[addr]), "h", 1).await);
    }
    let zero = oxid::state::models::LockInfo {
        ttl_secs: Some(0),
        ..info
    };
    assert!(b
        .acquire_lock("v", &ws, &zero)
        .await
        .unwrap()
        .expires_at
        .is_none());
}

/// A run holding locks past their TTL keeps them (heartbeat); a lost lock cannot be renewed.
async fn check_lock_renewal(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    let ttl = 2;
    let ids: Vec<String> = b
        .acquire_locks(&ws, &s(&["a"]), "first", ttl)
        .await
        .unwrap()
        .into_iter()
        .map(|l| l.lock_id)
        .collect();
    let second = oxid::state::lock::hold_locks(b, &ids, ttl, async {
        tokio::time::sleep(std::time::Duration::from_millis(3500)).await;
        Ok(b.acquire_locks(&ws, &s(&["a"]), "second", ttl).await)
    })
    .await
    .unwrap();
    assert_held(second);
    b.release_locks(&ids).await.unwrap();
    assert!(b.renew_locks(&ids, ttl).await.is_err());
}

fn assert_held(r: anyhow::Result<Vec<oxid::state::models::Lock>>) {
    let e = r.expect_err("lock should be held");
    assert!(
        matches!(state_err(&e), StateError::LockHeld { .. }),
        "{e:#}"
    );
}

async fn check_query_read_only(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    b.upsert(&ResourceState::new(&ws, "t", "n", "t.n"))
        .await
        .unwrap();
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('x','x','x','x')",
        "DELETE FROM resources",
        "DROP TABLE resources",
        "SELECT 1; DROP TABLE resources",
        "SELECT 1; DELETE FROM resources",
    ] {
        assert!(b.query_raw(sql).await.is_err(), "should reject: {sql}");
        assert!(
            execute_query(b, sql, QueryFormat::Json).await.is_err(),
            "should reject: {sql}"
        );
    }
    // A data-modifying CTE is refused by the backend; a read-only one runs.
    let cte = "WITH d AS (DELETE FROM resources RETURNING address) SELECT * FROM d";
    assert!(execute_query(b, cte, QueryFormat::Json).await.is_err());
    assert_eq!(b.count_resources(&ws).await.unwrap(), 1);
    let rows = b
        .query_raw("SELECT address FROM resources WHERE address = 't.n'; ")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    // Columns keep their SELECT order in every format.
    let sql = "WITH r AS (SELECT address, resource_type FROM resources) \
               SELECT resource_type, address FROM r";
    let json = execute_query(b, sql, QueryFormat::Json).await.unwrap();
    assert!(json.find("resource_type") < json.find("address"), "{json}");
    let csv = execute_query(b, sql, QueryFormat::Csv).await.unwrap();
    assert!(csv.starts_with("resource_type,address\n"), "{csv}");
    let table = execute_query(b, sql, QueryFormat::Table).await.unwrap();
    assert!(table.starts_with("RESOURCE_TYPE | ADDRESS"), "{table}");
    // Columns sharing a name are all kept, the later ones renamed.
    let sql = "SELECT 1 AS b, 2 AS b_2, 3 AS b";
    let csv = execute_query(b, sql, QueryFormat::Csv).await.unwrap();
    assert_eq!(csv, "b,b_2,b_3\n1,2,3\n");
    let none = "SELECT address FROM resources WHERE address = 'none'";
    assert_eq!(
        execute_query(b, none, QueryFormat::Json).await.unwrap(),
        "[]"
    );
}

/// What another run may be changing: its unexpired locks and the journal rows of live runs
/// (their holder still holds a lock); not the caller's own locks or runs, expired locks, rows
/// of runs whose holder holds nothing (or of no run), or addresses not asked about.
async fn check_locked_by_others(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    let other = b
        .create_workspace(&format!("{ws_name}-other"))
        .await
        .unwrap();
    let asked = s(&["a", "b", "c", "d", "e", "f", "g", "h", "i"]);
    assert!(b
        .locked_by_others(&ws, &asked, "me")
        .await
        .unwrap()
        .is_empty());
    b.acquire_locks(&ws, &s(&["c", "x"]), "them", 300)
        .await
        .unwrap();
    b.acquire_locks(&ws, &s(&["a"]), "me", 300).await.unwrap();
    b.acquire_locks(&ws, &s(&["d"]), "them", 1).await.unwrap();
    b.acquire_locks(&other, &s(&["f"]), "them", 300)
        .await
        .unwrap();
    let alive = b
        .start_run(&ws, "apply", 1, &prov("them", None))
        .await
        .unwrap();
    let dead = b
        .start_run(&ws, "apply", 1, &prov("gone", None))
        .await
        .unwrap();
    let mine = b
        .start_run(&ws, "apply", 1, &prov("me", None))
        .await
        .unwrap();
    let rows = [
        (&ws, "e", Some(&alive)),
        (&ws, "e", Some(&alive)),
        (&ws, "g", Some(&dead)),
        (&ws, "h", None),
        (&ws, "i", Some(&mine)),
        (&other, "b", Some(&alive)),
    ];
    for (workspace_id, address, run_id) in rows {
        b.journal(&oxid::state::models::PendingOp {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: workspace_id.clone(),
            run_id: run_id.cloned(),
            address: address.into(),
            action: "replace-create".into(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        })
        .await
        .unwrap();
    }
    assert_eq!(
        b.locked_by_others(&ws, &asked, "me").await.unwrap(),
        ["c", "d", "e"]
    );
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    assert_eq!(
        b.locked_by_others(&ws, &asked, "me").await.unwrap(),
        ["c", "e"]
    );
    assert!(b.locked_by_others(&ws, &[], "me").await.unwrap().is_empty());
}

async fn pending_addresses(b: &dyn StateBackend, ws: &str) -> Vec<String> {
    let ops = b.list_pending_ops(ws, H).await.unwrap();
    ops.into_iter().map(|p| p.address).collect()
}

/// The intent journal and `commit_change` (row, history and journal in one transaction),
/// and releasing a dead holder's locks and runs.
async fn check_journal_and_holders(b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::{ChangeCommit, JournalClear, PendingOp, RowWrite};
    let ws = b.create_workspace(ws_name).await.unwrap();
    let op = |address: &str| PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: Some("run1".into()),
        address: address.into(),
        action: "create".into(),
        planned_json: Some(r#"{"id":null}"#.into()),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    b.journal(&op("a")).await.unwrap();
    b.journal(&op("b")).await.unwrap();
    assert_eq!(pending_addresses(b, &ws).await, ["a", "b"]);
    let got = &b.list_pending_ops(&ws, H).await.unwrap()[0];
    assert_eq!(got.planned_json.as_deref(), Some(r#"{"id":null}"#));
    assert_eq!(got.run_id.as_deref(), Some("run1"));
    // An address another holder locks is a run at work on it: not left behind. One the
    // caller locks itself is.
    let held = b.acquire_locks(&ws, &s(&["b"]), "h", 60).await.unwrap();
    assert_eq!(pending_addresses(b, &ws).await, ["a"]);
    b.acquire_locks(&ws, &s(&["a", "c"]), H, 60).await.unwrap();
    assert_eq!(pending_addresses(b, &ws).await, ["a"]);

    // The row, its history and the end of its journal commit together.
    let r = ResourceState::new(&ws, "t", "a", "a");
    let commit = |write, action| ChangeCommit {
        workspace_id: &ws,
        address: "a",
        run_id: Some("run1"),
        write,
        history_action: action,
        history_attributes: Some(r#"{"id":"x"}"#),
        clears: JournalClear::Address,
        journal: None,
    };
    let v = b
        .commit_change(&commit(RowWrite::Upsert(&r, None), "create"), H)
        .await
        .unwrap()
        .unwrap();
    assert!(b.get_resource(&ws, "a").await.unwrap().is_some());
    assert!(pending_addresses(b, &ws).await.is_empty());
    let history = b.get_resource_history(&ws, "a", 10).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].action, "create");
    assert_eq!(history[0].run_id.as_deref(), Some("run1"));

    // A stale write saves nothing: no history, the journal stays.
    b.add_pending_op(&op("a"), H).await.unwrap();
    let e = b
        .commit_change(&commit(RowWrite::Upsert(&r, Some(v + 100)), "update"), H)
        .await
        .unwrap_err();
    assert!(matches!(state_err(&e), StateError::StaleResource { .. }));
    assert_eq!(b.get_resource_history(&ws, "a", 10).await.unwrap().len(), 1);
    assert_eq!(pending_addresses(b, &ws).await, ["a"]);

    let e = b
        .commit_change(&commit(RowWrite::Delete(v + 1), "delete"), H)
        .await
        .unwrap_err();
    assert!(matches!(state_err(&e), StateError::StaleResource { .. }));
    assert_eq!(
        b.commit_change(&commit(RowWrite::Delete(v), "delete"), H)
            .await
            .unwrap(),
        None
    );
    assert!(b.get_resource(&ws, "a").await.unwrap().is_none());
    assert!(pending_addresses(b, &ws).await.is_empty());
    b.commit_change(&commit(RowWrite::Keep, "replace-destroy"), H)
        .await
        .unwrap();
    assert_eq!(b.get_resource_history(&ws, "a", 10).await.unwrap().len(), 3);

    // Clearing one operation leaves another run's at the address; a commit can journal the
    // next one (a replacement's old object) with it; an operation is removed by id.
    let (first, second, next) = (op("c"), op("c"), op("c"));
    b.add_pending_op(&first, H).await.unwrap();
    b.add_pending_op(&second, H).await.unwrap();
    b.commit_change(
        &ChangeCommit {
            address: "c",
            clears: JournalClear::Op(&first.id),
            journal: Some(&next),
            ..commit(RowWrite::Keep, "create")
        },
        H,
    )
    .await
    .unwrap();
    let ids = |ops: Vec<PendingOp>| {
        let mut v: Vec<String> = ops.into_iter().map(|p| p.id).collect();
        v.sort();
        v
    };
    let mut want = vec![second.id.clone(), next.id.clone()];
    want.sort();
    assert_eq!(ids(b.list_pending_ops(&ws, H).await.unwrap()), want);
    b.commit_change(
        &ChangeCommit {
            address: "c",
            clears: JournalClear::Nothing,
            ..commit(RowWrite::Keep, "update")
        },
        H,
    )
    .await
    .unwrap();
    assert_eq!(ids(b.list_pending_ops(&ws, H).await.unwrap()), want);
    b.remove_pending_op(&second.id, H).await.unwrap();
    assert_eq!(
        ids(b.list_pending_ops(&ws, H).await.unwrap()),
        std::slice::from_ref(&next.id)
    );
    b.clear_pending_ops(&ws, "c", true, H).await.unwrap();

    b.release_locks(&held.iter().map(|l| l.lock_id.clone()).collect::<Vec<_>>())
        .await
        .unwrap();
    assert_eq!(pending_addresses(b, &ws).await, ["b"]);
    b.acquire_locks(&ws, &s(&["b"]), H, 60).await.unwrap();
    assert_eq!(b.clear_pending_ops(&ws, "b", true, H).await.unwrap(), 1);
    assert!(pending_addresses(b, &ws).await.is_empty());
    b.release_holder(&ws, H).await.unwrap();

    // A dead holder: its locks go and its running runs become crashed; others stay.
    let run = b
        .start_run(&ws, "apply", 1, &prov("dead", None))
        .await
        .unwrap();
    let other = b
        .start_run(&ws, "apply", 1, &prov("alive", None))
        .await
        .unwrap();
    b.acquire_locks(&ws, &s(&["x", "y"]), "dead", 60)
        .await
        .unwrap();
    b.acquire_locks(&ws, &s(&["z"]), "alive", 60).await.unwrap();
    let mut holders = b.lock_holders(&ws).await.unwrap();
    holders.sort();
    assert_eq!(holders, ["alive", "dead"]);
    assert_eq!(b.release_holder(&ws, "dead").await.unwrap(), 2);
    assert_eq!(b.lock_holders(&ws).await.unwrap(), ["alive"]);
    let runs = b.list_runs(&ws, 10).await.unwrap();
    let status = |id: &str| runs.iter().find(|r| r.id == id).unwrap().status.clone();
    assert_eq!(status(&run), "crashed");
    assert_eq!(status(&other), "running");
    let dead = runs.iter().find(|r| r.id == run).unwrap();
    assert_eq!(dead.holder.as_deref(), Some("dead"));
    // It never completed: when it was noticed is not when it stopped.
    assert!(dead.completed_at.is_none());
}

/// Clearing an address's operations (`state pending clear`, a commit's `JournalClear::Address`)
/// keeps the objects journaled there (deposed, replace-destroy: they still exist and no row
/// tracks them) unless `all`; any commit of an address also ends the updates and deletes that
/// runs which crashed left there, but not their creates, nor a running run's rows.
async fn check_journal_keeps_objects(b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::{ChangeCommit, JournalClear, PendingOp, RowWrite};
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let op = |address: &str, action: &str, run: &str| PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: Some(run.into()),
        address: address.into(),
        action: action.into(),
        planned_json: Some(r#"{"id":"old"}"#.into()),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let actions = |address: &'static str| {
        let ws = ws.clone();
        async move {
            let mut v: Vec<String> = (b.list_pending_ops(&ws, H).await.unwrap().into_iter())
                .filter(|o| o.address == address)
                .map(|o| o.action)
                .collect();
            v.sort();
            v
        }
    };
    b.add_pending_op(&op("a", "replace-create", "r1"), H)
        .await
        .unwrap();
    b.add_pending_op(&op("a", "replace-destroy", "r1"), H)
        .await
        .unwrap();
    b.add_pending_op(&op("a", "deposed", "r1"), H)
        .await
        .unwrap();
    assert_eq!(b.clear_pending_ops(&ws, "a", false, H).await.unwrap(), 1);
    assert_eq!(actions("a").await, ["deposed", "replace-destroy"]);
    b.add_pending_op(&op("a", "create", "r1"), H).await.unwrap();
    let r = ResourceState::new(&ws, "t", "a", "a");
    let commit = |address, run_id, clears| ChangeCommit {
        workspace_id: &ws,
        address,
        run_id,
        write: RowWrite::Upsert(&r, None),
        history_action: "import",
        history_attributes: None,
        clears,
        journal: None,
    };
    b.commit_change(&commit("a", Some("r2"), JournalClear::Address), H)
        .await
        .unwrap();
    assert_eq!(actions("a").await, ["deposed", "replace-destroy"]);
    assert_eq!(b.clear_pending_ops(&ws, "a", true, H).await.unwrap(), 2);
    assert!(actions("a").await.is_empty());

    // A run that crashed (its process is known gone) left an update, a delete and a create at
    // `t.b`, and a running run a delete: a later commit there ends the first two.
    let crashed = b
        .start_run(&ws, "apply", 1, &prov("gone", None))
        .await
        .unwrap();
    b.release_holder(&ws, "gone").await.unwrap();
    let running = b
        .start_run(&ws, "apply", 1, &prov("alive", None))
        .await
        .unwrap();
    for (action, run) in [
        ("update", &crashed),
        ("delete", &crashed),
        ("create", &crashed),
        ("delete", &running),
    ] {
        b.add_pending_op(&op("t.b", action, run), H).await.unwrap();
    }
    let rb = ResourceState::new(&ws, "t", "b", "t.b");
    b.commit_change(
        &ChangeCommit {
            address: "t.b",
            write: RowWrite::Upsert(&rb, None),
            ..commit("t.b", Some("r3"), JournalClear::Nothing)
        },
        H,
    )
    .await
    .unwrap();
    assert_eq!(actions("t.b").await, ["create", "delete"]);
    let left = b.list_pending_ops(&ws, H).await.unwrap();
    let delete = left.iter().find(|o| o.action == "delete").unwrap();
    assert_eq!(delete.run_id.as_deref(), Some(running.as_str()));
}

/// `commit_batch`: every write in one transaction, all or none.
async fn check_commit_batch(b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::{BatchWrite, ChangeCommit, JournalClear, PendingOp, RowWrite};
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let op = |address: &str| PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: Some("run1".into()),
        address: address.into(),
        action: "create".into(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let (ra, rb) = (
        ResourceState::new(&ws, "t", "a", "a"),
        ResourceState::new(&ws, "t", "b", "b"),
    );
    let (op_a, mut op_c) = (op("a"), op("c"));
    // A create's planned object holds unknown values (NUL characters, which JSONB refuses).
    op_c.planned_json = Some(
        serde_json::json!({"id": oxid::executor::unknown::UNKNOWN_SENTINEL, "n": 1}).to_string(),
    );
    b.add_pending_op(&op_a, H).await.unwrap();
    let change = |address, write, clears| ChangeCommit {
        workspace_id: &ws,
        address,
        run_id: Some("run1"),
        write,
        history_action: "create",
        history_attributes: Some(r#"{"id":"x"}"#),
        clears,
        journal: None,
    };
    let ws_id = ws.as_str();
    let history = |address: &'static str| async move {
        b.get_resource_history(ws_id, address, 10)
            .await
            .unwrap()
            .len()
    };

    // A batch writes one workspace (its migration guard checks the first write's).
    let mut elsewhere = op("z");
    elsewhere.workspace_id = "another".into();
    let e = b
        .commit_batch(
            &[BatchWrite::Journal(&op_a), BatchWrite::Journal(&elsewhere)],
            H,
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("one workspace"), "{e:#}");

    // A stale change fails the batch: nothing of it is written, the others' writes neither.
    let stale = [
        BatchWrite::Journal(&op_c),
        BatchWrite::Change(change(
            "a",
            RowWrite::Upsert(&ra, None),
            JournalClear::Op(&op_a.id),
        )),
        BatchWrite::Change(change(
            "b",
            RowWrite::Upsert(&rb, Some(5)),
            JournalClear::Nothing,
        )),
    ];
    let e = b.commit_batch(&stale, H).await.unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<StateError>(),
            Some(StateError::StaleResource { .. })
        ),
        "{e:#}"
    );
    assert!(b.get_resource(&ws, "a").await.unwrap().is_none());
    assert_eq!(history("a").await, 0);
    assert_eq!(pending_addresses(b, &ws).await, ["a"]);

    // Without it, every write commits and each change gets its own version.
    let good = [
        stale[0],
        stale[1],
        BatchWrite::Change(change(
            "b",
            RowWrite::Upsert(&rb, None),
            JournalClear::Nothing,
        )),
    ];
    let versions = b.commit_batch(&good, H).await.unwrap();
    assert_eq!(versions.len(), 3);
    assert_eq!(versions[0], None);
    let va = b.get_resource(&ws, "a").await.unwrap().unwrap().version;
    let vb = b.get_resource(&ws, "b").await.unwrap().unwrap().version;
    assert_eq!(versions[1..], [Some(va), Some(vb)]);
    assert_ne!(va, vb);
    assert_eq!((history("a").await, history("b").await), (1, 1));
    // a's journal row ended with it; c's was added.
    assert_eq!(pending_addresses(b, &ws).await, ["c"]);

    // Journal writes that depend on their order are applied in it: a row added then cleared
    // in one batch is gone; one added after its address was cleared stays.
    let (op_d, op_c2) = (op("d"), op("c"));
    let ordered = [
        BatchWrite::Journal(&op_d),
        BatchWrite::Change(change("d", RowWrite::Keep, JournalClear::Op(&op_d.id))),
        BatchWrite::Change(change("c", RowWrite::Keep, JournalClear::Address)),
        BatchWrite::Journal(&op_c2),
    ];
    b.commit_batch(&ordered, H).await.unwrap();
    let pending = b.list_pending_ops(&ws, H).await.unwrap();
    let ids: Vec<&str> = pending.iter().map(|p| p.id.as_str()).collect();
    assert_eq!(ids, [op_c2.id.as_str()]);
}

/// `record_resource_results`: all rows in one write; a repeated address ends as row-by-row
/// upserts leave it.
async fn check_run_results(b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::ResourceResult;
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let run = b
        .start_run(&ws, "apply", 2, &prov("me", None))
        .await
        .unwrap();
    let result = |address: &str, status: &str, error: Option<&str>| ResourceResult {
        address: address.into(),
        action: "create".into(),
        status: status.into(),
        started_at: Some(chrono::Utc::now().to_rfc3339()),
        completed_at: None,
        error_message: error.map(str::to_string),
        diff_json: Some(r#"{"a":1}"#.into()),
    };
    b.record_resource_results(
        &run,
        &[
            result("x", "pending", None),
            result("y", "succeeded", None),
            ResourceResult {
                action: "update".into(),
                ..result("x", "failed", Some("boom"))
            },
        ],
    )
    .await
    .unwrap();
    b.record_resource_results(&run, &[]).await.unwrap();
    let rows = b
        .query_raw(
            "SELECT resource_address, action, status, error_message FROM run_resources \
             ORDER BY resource_address",
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["resource_address"], "x");
    // As row-by-row upserts: inserted from the first result, updated by the last.
    assert_eq!(rows[0]["action"], "create");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["error_message"], "boom");
    assert_eq!(rows[1]["status"], "succeeded");
}

/// Runs record their agent and error code. Refused and plan runs are recorded already completed
/// and are not runs where oxid asks whether a workspace has run: a crashed run behind 60
/// refusals and 60 plans is still among the last 50 runs (so it is still reaped).
async fn check_agent_and_refused_runs(b: &dyn StateBackend, ws_name: &str) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    assert!(b.get_latest_run(&ws).await.unwrap().is_none());
    let crashed = b
        .start_run(&ws, "apply", 1, &prov("gone", Some("agent-a")))
        .await
        .unwrap();
    for _ in 0..60 {
        b.record_refused_run(
            &ws,
            "apply",
            &prov("me", Some("agent-b")),
            "lock_held",
            "held",
        )
        .await
        .unwrap();
        b.record_plan_run(&ws, &prov("me", Some("agent-b")), 1)
            .await
            .unwrap();
    }
    let runs = b.list_runs(&ws, 50).await.unwrap();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0].id, crashed);
    assert_eq!(runs[0].agent_id.as_deref(), Some("agent-a"));
    assert_eq!(b.get_latest_run(&ws).await.unwrap().unwrap().id, crashed);
    let done = b
        .start_run(&ws, "apply", 1, &prov("me", None))
        .await
        .unwrap();
    b.complete_run(&done, "failed", 0, 1, Some("apply_failed"), None)
        .await
        .unwrap();
    let latest = b.get_latest_run(&ws).await.unwrap().unwrap();
    assert_eq!(latest.id, done);
    assert_eq!(latest.error_code.as_deref(), Some("apply_failed"));
    assert_eq!(latest.agent_id, None);
    let refused = b
        .query_raw(
            "SELECT status, agent_id, error_code, error_message, completed_at FROM runs \
             WHERE status = 'refused'",
        )
        .await
        .unwrap();
    assert_eq!(refused.len(), 60);
    assert_eq!(refused[0]["agent_id"], "agent-b");
    assert_eq!(refused[0]["error_code"], "lock_held");
    assert_eq!(refused[0]["error_message"], "held");
    assert!(!refused[0]["completed_at"].is_null());
}

/// The provenance columns of migration 10, in table order.
/// The columns migrations 11 and 12 add (design 0008, 21.3 and 8.3), left out where a test
/// checks an older migration.
const V11_COLUMNS: &[(&str, &str)] = &[
    ("resources", "config_commit"),
    ("resources", "config_dirty"),
    ("resources", "config_tree"),
    ("resources", "config_worktree"),
    ("resources", "config_hash"),
    ("resources", "config_run_id"),
    ("runs", "config_commit"),
    ("runs", "config_dirty"),
    ("runs", "config_tree"),
    ("runs", "config_worktree"),
    ("runs", "config_hash"),
    ("runs", "allow_stale"),
    ("workspaces", "pin_commit"),
    ("workspaces", "pin_tree"),
    ("workspaces", "pin_advance"),
    ("resource_outputs", "output_type"),
];

/// Migration 13's columns (design 0008, 22.10): the login of each lock and history row and a
/// moved row's old address (NULL on SQLite; on PostgreSQL an existing lock's `db_role` is the
/// migrating login).
const V13_COLUMNS: &[(&str, &str)] = &[
    ("resource_history", "db_user"),
    ("resource_history", "moved_from"),
    ("resource_locks", "db_role"),
];

const PROVENANCE_COLUMNS: [&str; 18] = [
    "invocation_id",
    "initiator_kind",
    "actor",
    "actor_source",
    "os_user",
    "hostname",
    "agent",
    "agent_session",
    "ci_system",
    "ci_run_url",
    "vcs_commit",
    "reason",
    "plan_sha256",
    "trace_id",
    "oxid_version",
    "db_user",
    "provenance_json",
    "cloud_identities",
];

/// A provenance with every field set, its strings holding every character class the sanitizer
/// lets through (printable ASCII, quotes, backslashes, SQL and LIKE metacharacters, multibyte
/// and 4-byte UTF-8), and its JSON built from strings that held `\u0000` before sanitizing.
fn full_prov(holder: &str) -> RunProvenance {
    let ascii: String = (0x20u8..0x7f).map(char::from).collect();
    let text = |name: &str| Some(format!("{name} {ascii} é ü 日本 🦀 ' \" \\ %_ ;--"));
    RunProvenance {
        holder: holder.into(),
        agent_id: Some("agent-x".into()),
        invocation_id: Some("0123456789abcdef0123456789abcdef".into()),
        initiator_kind: Some("ci".into()),
        actor: text("actor"),
        actor_source: Some("env:GITHUB_TRIGGERING_ACTOR".into()),
        os_user: text("os_user"),
        hostname: text("hostname"),
        agent: Some("claude-code_2-1-296_agent".into()),
        agent_session: text("session"),
        ci_system: Some("github_actions".into()),
        ci_run_url: Some("https://github.com/o/r/actions/runs/100/attempts/1".into()),
        vcs_commit: Some("abc123def".into()),
        reason: text("reason"),
        plan_sha256: Some(
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        ),
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
        oxid_version: Some("0.9.0-rc.1".into()),
        details: Some(json!({
            "v": 1,
            "sources": {"actor": "env:OXID_ACTOR", "reason": "flag:--reason"},
            "uid": 501, "tty": false, "sudo_user": null,
            // "a\u0000b" sanitized, and the six characters of the escape as text.
            "run_context": {"a": "ab", "escape": "\\u0000", "k": text("ctx")},
            "ci": {"pr": "7", "run_id": "100"},
            "rejected": ["reason"],
        })),
        cloud_identities: Some(json!([{
            "provider": "registry.terraform.io/hashicorp/aws", "config": "aws.west",
            "region": "us-west-2", "account": "123456789012", "principal": null,
            "sources": {"region": "config", "account": "derived"},
        }])),
        ..Default::default()
    }
}

/// Every provenance column of run `id`, read back through `oxid query`.
async fn provenance_row(b: &dyn StateBackend, id: &str) -> serde_json::Value {
    let sql = format!(
        "SELECT status, operation, started_at, completed_at, resources_planned, error_code, error_message, \
         holder, agent_id, {} FROM runs WHERE id = '{id}'",
        PROVENANCE_COLUMNS.join(", ")
    );
    let mut rows = b.query_raw(&sql).await.unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.pop().unwrap()
}

/// `start_run`, `record_refused_run` and `record_plan_run` write every provenance column
/// (`db_user`, set by the server, is `session_user` on PostgreSQL and NULL on SQLite).
/// Completing a run and releasing its holder change none of them. A plan run is recorded
/// already completed, and, like a refused run, is not a run where oxid asks whether a
/// workspace has run.
async fn check_run_provenance(b: &dyn StateBackend, ws_name: &str, db_user: Option<&str>) {
    let ws = b.create_workspace(ws_name).await.unwrap();
    b.lock_all(&ws).await;
    let p = full_prov("prov-holder");
    let check = |row: &serde_json::Value| {
        let field = |c: &str| row[c].as_str().map(String::from);
        assert_eq!(field("holder").as_deref(), Some("prov-holder"));
        assert_eq!(field("agent_id"), p.agent_id);
        assert_eq!(field("invocation_id"), p.invocation_id);
        assert_eq!(field("initiator_kind"), p.initiator_kind);
        assert_eq!(field("actor"), p.actor);
        assert_eq!(field("actor_source"), p.actor_source);
        assert_eq!(field("os_user"), p.os_user);
        assert_eq!(field("hostname"), p.hostname);
        assert_eq!(field("agent"), p.agent);
        assert_eq!(field("agent_session"), p.agent_session);
        assert_eq!(field("ci_system"), p.ci_system);
        assert_eq!(field("ci_run_url"), p.ci_run_url);
        assert_eq!(field("vcs_commit"), p.vcs_commit);
        assert_eq!(field("reason"), p.reason);
        assert_eq!(field("plan_sha256"), p.plan_sha256);
        assert_eq!(field("trace_id"), p.trace_id);
        assert_eq!(field("oxid_version"), p.oxid_version);
        assert_eq!(field("db_user").as_deref(), db_user, "{row}");
        assert_eq!(Some(&row["provenance_json"]), p.details.as_ref());
        assert_eq!(Some(&row["cloud_identities"]), p.cloud_identities.as_ref());
    };

    let plan = b.record_plan_run(&ws, &p, 3).await.unwrap();
    assert!(b.list_runs(&ws, 1).await.unwrap().is_empty());
    assert!(b.get_latest_run(&ws).await.unwrap().is_none());
    let row = provenance_row(b, &plan).await;
    check(&row);
    assert_eq!(
        (&row["status"], &row["operation"], &row["resources_planned"]),
        (&json!("succeeded"), &json!("plan"), &json!(3))
    );
    assert!(!row["completed_at"].is_null());
    // At once (PostgreSQL stamps both with its clock, one call after the other).
    assert!(
        row["completed_at"].as_str() >= row["started_at"].as_str(),
        "{row}"
    );
    assert!(row["error_code"].is_null() && row["error_message"].is_null());

    let refused = b
        .record_refused_run(&ws, "state rm", &p, "lock_held", "held")
        .await
        .unwrap();
    let row = provenance_row(b, &refused).await;
    check(&row);
    assert_eq!(
        (&row["status"], &row["error_code"], &row["error_message"]),
        (&json!("refused"), &json!("lock_held"), &json!("held"))
    );
    assert!(!row["completed_at"].is_null());
    // At once (PostgreSQL stamps both with its clock, one call after the other).
    assert!(
        row["completed_at"].as_str() >= row["started_at"].as_str(),
        "{row}"
    );

    let run = b.start_run(&ws, "apply", 2, &p).await.unwrap();
    let row = provenance_row(b, &run).await;
    check(&row);
    assert_eq!(
        (&row["status"], &row["resources_planned"]),
        (&json!("running"), &json!(2))
    );
    assert!(row["completed_at"].is_null() && row["error_code"].is_null());
    assert_eq!(b.get_latest_run(&ws).await.unwrap().unwrap().id, run);
    // No UPDATE touches the provenance columns.
    b.release_holder(&ws, "prov-holder").await.unwrap();
    assert_eq!(provenance_row(b, &run).await["status"], "crashed");
    let finished = b
        .complete_run(&run, "failed", 1, 1, Some("apply_failed"), None)
        .await;
    let after = provenance_row(b, &run).await;
    check(&after);
    // Only a running run is finished: a crashed one stays crashed.
    assert!(finished.is_err() && after["status"] == "crashed", "{after}");
    let runs = b.list_runs(&ws, 50).await.unwrap();
    assert_eq!(
        runs.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        [run.as_str()]
    );

    // A run recorded with only `holder` (as every run before 0.9) reads NULL in the rest.
    let bare = b
        .start_run(&ws, "apply", 0, &prov("bare", None))
        .await
        .unwrap();
    let row = provenance_row(b, &bare).await;
    for c in PROVENANCE_COLUMNS {
        let expected = match (c, db_user) {
            ("db_user", Some(u)) => json!(u),
            _ => serde_json::Value::Null,
        };
        assert_eq!(row[c], expected, "{c}: {row}");
    }
}

/// `query_schema` lists every table `oxid query` can read with its columns, and a query naming
/// a column or table that does not exist is told the real ones.
async fn check_query_schema(b: &dyn StateBackend) {
    let schema = b.query_schema().await.unwrap();
    let columns = |t: &str| &schema.iter().find(|(n, _)| n == t).unwrap().1;
    // The same tables on SQLite and PostgreSQL.
    // Side tables (design 0010, 5.1) are there once a 0.11.4 writer made them.
    let tables: Vec<&str> = (schema.iter())
        .map(|(t, _)| t.as_str())
        .filter(|t| !oxid::state::side_tables::SIDE_TABLES.contains(t))
        .collect();
    assert_eq!(
        tables,
        [
            "pending_ops",
            "providers",
            "resource_dependencies",
            "resource_history",
            "resource_locks",
            "resource_outputs",
            "resources",
            "run_resources",
            "runs",
            "schema_migrations",
            "schema_version",
            "workspaces",
        ]
    );
    for table in [
        "workspaces",
        "resources",
        "resource_history",
        "runs",
        "run_resources",
        "pending_ops",
        "resource_outputs",
        "resource_locks",
        "schema_migrations",
    ] {
        assert!(
            schema.iter().any(|(t, _)| t == table),
            "{table}: {schema:?}"
        );
    }
    assert!(columns("runs").iter().any(|c| c == "agent_id"));
    assert!(columns("resource_history")
        .iter()
        .any(|c| c == "stored_masked"));
    let e = execute_query(b, "SELECT id, agent_name FROM runs", QueryFormat::Json)
        .await
        .unwrap_err();
    let text = format!("{e:#}");
    assert!(text.contains("runs: id, workspace_id"), "{text}");
    assert!(text.contains("agent_id"), "{text}");
    assert!(!text.contains("resource_history:"), "{text}");
    let e = execute_query(b, "SELECT * FROM locks", QueryFormat::Json)
        .await
        .unwrap_err();
    let text = format!("{e:#}");
    assert!(
        text.contains("Tables: ") && text.contains("resource_locks"),
        "{text}"
    );
    let json = oxid::state::query::format_schema(b, true).await.unwrap();
    let map: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(map["runs"][0], "id");
}

// ─── SQLite ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn sqlite_agent_and_refused_runs() {
    check_agent_and_refused_runs(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_run_provenance() {
    check_run_provenance(&sqlite().await, "ws", None).await;
}

/// A plan run is best effort: on a database another process is writing, it fails at once
/// instead of waiting, and later writes wait as before.
#[tokio::test]
async fn sqlite_plan_run_never_waits() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.create_workspace("ws").await.unwrap();
    b.lock_all(&ws).await;
    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let started = std::time::Instant::now();
    b.record_plan_run(&ws, &prov("me", None), 1)
        .await
        .unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    // Released within the restored busy timeout: the next write waits for it and succeeds.
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        other.execute_batch("COMMIT").unwrap();
    });
    b.start_run(&ws, "apply", 1, &prov("me", None))
        .await
        .unwrap();
    release.join().unwrap();
    b.record_plan_run(&ws, &prov("me", None), 1).await.unwrap();
}

/// The schema, and `sqlite_master` lists every table, also those the query does not name.
#[tokio::test]
async fn sqlite_query_schema() {
    let b = sqlite().await;
    check_query_schema(&b).await;
    let rows = b
        .query_raw("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .await
        .unwrap();
    let names: Vec<&str> = rows.iter().map(|r| r["name"].as_str().unwrap()).collect();
    for table in ["resources", "runs", "pending_ops", "resource_history"] {
        assert!(names.contains(&table), "{names:?}");
    }
}

#[tokio::test]
async fn sqlite_run_results() {
    check_run_results(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_commit_batch() {
    check_commit_batch(&sqlite().await, "ws").await;
}

/// Fencing: a run writes only while its lock on the address (or the workspace) is alive. `a`
/// and `b` are two connections to one database, as two processes have.
async fn check_commit_fence(a: &dyn StateBackend, b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::{BatchWrite, ChangeCommit, JournalClear, PendingOp, RowWrite};
    let ws = a.create_workspace(ws_name).await.unwrap();
    let ids = |locks: Vec<oxid::state::models::Lock>| -> Vec<String> {
        locks.into_iter().map(|l| l.lock_id).collect()
    };
    let row = |id: &str| {
        let mut r = ResourceState::new(&ws, "t", "x", "x");
        r.attributes_json = format!(r#"{{"id":"{id}"}}"#);
        r
    };
    let [r1, r2, r3, r4, r5] = ["1", "2", "3", "4", "5"].map(row);
    let change = |r, expected| ChangeCommit {
        workspace_id: &ws,
        address: "x",
        run_id: None,
        write: RowWrite::Upsert(r, expected),
        history_action: "update",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    };
    let op = PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: None,
        address: "x".into(),
        action: "create".into(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    let not_locked = |e: anyhow::Error| match state_err(&e) {
        StateError::NotLocked { address } => assert_eq!(address, "x"),
        other => panic!("expected NotLocked, got {other:?}"),
    };

    // Unlocked (or another holder's lock): refused, nothing written.
    not_locked(a.commit_change(&change(&r1, None), "A").await.unwrap_err());
    a.acquire_locks(&ws, &s(&["x"]), "A", 600).await.unwrap();
    let v = a
        .commit_change(&change(&r1, None), "A")
        .await
        .unwrap()
        .unwrap();

    // A's lock is unlocked and B takes it: A writes nothing more, rows nor journal.
    assert!(b.force_unlock("x", &ws).await.unwrap());
    let b_locks = ids(b.acquire_locks(&ws, &s(&["x"]), "B", 600).await.unwrap());
    not_locked(
        a.commit_change(&change(&r2, Some(v)), "A")
            .await
            .unwrap_err(),
    );
    not_locked(
        a.commit_batch(&[BatchWrite::Journal(&op)], "A")
            .await
            .unwrap_err(),
    );
    assert_eq!(b.get_resource(&ws, "x").await.unwrap().unwrap().version, v);
    assert!(b.list_pending_ops(&ws, "B").await.unwrap().is_empty());
    let v2 = b
        .commit_change(&change(&r3, Some(v)), "B")
        .await
        .unwrap()
        .unwrap();
    b.release_locks(&b_locks).await.unwrap();

    // An expired lock fences too, even before another run reclaims it, and cannot be renewed.
    let a_locks = ids(a.acquire_locks(&ws, &s(&["x"]), "A", 1).await.unwrap());
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    not_locked(
        a.commit_change(&change(&r4, Some(v2)), "A")
            .await
            .unwrap_err(),
    );
    let e = a.renew_locks(&a_locks, 600).await.unwrap_err();
    assert!(
        matches!(state_err(&e), StateError::LocksLost { lost: 1, held: 1 }),
        "{e:#}"
    );
    a.release_locks(&a_locks).await.unwrap();

    // Outputs belong to the workspace: any live lock of the holder there covers them.
    let out_lost = |e: anyhow::Error| match state_err(&e) {
        StateError::NotLocked { .. } => {}
        other => panic!("expected NotLocked, got {other:?}"),
    };
    out_lost(
        a.set_output(&ws, "", "o", "1", false, "A")
            .await
            .unwrap_err(),
    );
    out_lost(a.retain_outputs(&ws, "", &[], "A").await.unwrap_err());
    assert!(b.list_outputs(&ws, None).await.unwrap().is_empty());
    let z = ids(a.acquire_locks(&ws, &s(&["z"]), "A", 600).await.unwrap());
    a.set_output(&ws, "", "o", "1", false, "A").await.unwrap();
    a.retain_outputs(&ws, "", &s(&["o"]), "A").await.unwrap();
    assert_eq!(b.list_outputs(&ws, None).await.unwrap().len(), 1);
    a.release_locks(&z).await.unwrap();

    // A renewal with no expiry (TTL 0) is refused: it would make the lock permanent.
    let y = ids(a.acquire_locks(&ws, &s(&["y"]), "A", 600).await.unwrap());
    a.renew_locks(&y, 0).await.unwrap_err();
    let held = b.is_locked("y", &ws).await.unwrap().unwrap();
    assert!(held.expires_at.is_some());
    a.release_locks(&y).await.unwrap();

    // The workspace lock covers every address.
    a.acquire_locks(&ws, &s(&[WORKSPACE_LOCK_ADDRESS]), "A", 600)
        .await
        .unwrap();
    a.commit_batch(
        &[
            BatchWrite::Journal(&op),
            BatchWrite::Change(change(&r5, Some(v2))),
        ],
        "A",
    )
    .await
    .unwrap();
    assert_eq!(
        b.get_resource(&ws, "x")
            .await
            .unwrap()
            .unwrap()
            .attributes_json,
        r#"{"id":"5"}"#
    );
}

#[tokio::test]
async fn sqlite_commit_fence() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let a = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    a.initialize().await.unwrap();
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    check_commit_fence(&a, &b, "ws").await;
}

/// `replace_provider`: every stored form of the provider moves, aliases kept, a short row on a
/// new host written in the long form; other providers, a held lock and an expired one change
/// nothing.
async fn check_replace_provider(b: &dyn StateBackend, ws_name: &str) {
    use oxid::state::models::{action, operation, provider_instance};
    let ws = b.create_workspace(ws_name).await.unwrap();
    let stored = [
        ("a", "hashicorp/aws"),
        ("b", "hashicorp/aws.west"),
        ("c", r#"provider["registry.terraform.io/hashicorp/aws"]"#),
        (
            "d",
            r#"provider["registry.terraform.io/hashicorp/aws"].east"#,
        ),
        (
            "e",
            r#"module.m.provider["registry.terraform.io/hashicorp/aws"]"#,
        ),
        ("f", "hashicorp/random"),
        ("g", "registry.terraform.io/HashiCorp/aws"),
        ("h", "aws"),
        (
            "i",
            r#"module.m.provider["registry.terraform.io/hashicorp/aws"].west"#,
        ),
        // No stored provider: the engine takes it from the configuration, nothing to replace.
        ("j", ""),
    ];
    for (address, provider) in stored {
        let mut r = ResourceState::new(&ws, "t", address, address);
        r.provider_source = provider.into();
        b.upsert(&r).await.unwrap();
    }
    let rows = async || -> Vec<(String, String, i64)> {
        let mut rows: Vec<_> = b
            .list_resources(&ws, &Default::default())
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.address, r.provider_source, r.version))
            .collect();
        rows.sort();
        rows
    };
    let before = rows().await;
    let serial = b.get_workspace(ws_name).await.unwrap().unwrap().serial;
    let to = "registry.opentofu.org/hashicorp/aws";
    let not_locked = |e: anyhow::Error| {
        assert!(
            matches!(state_err(&e), StateError::NotLocked { .. }),
            "{e:#}"
        )
    };

    // Not a provider address: refused.
    for (from, to) in [
        ("", to),
        ("hashicorp/aws", "a/b/c/d"),
        ("hashicorp/aws.west", to),
        ("hashicorp/aws", "bad\nhost/a/b"),
        ("hashicorp/aws", "a/b]c"),
    ] {
        b.replace_provider(&ws, from, to, None, H)
            .await
            .unwrap_err();
    }
    // No match, or the same provider: nothing changes.
    let none = b
        .replace_provider(&ws, "hashicorp/google", to, None, H)
        .await
        .unwrap();
    assert!(none.is_empty());
    let same = b
        .replace_provider(
            &ws,
            "hashicorp/aws",
            "registry.terraform.io/hashicorp/aws",
            None,
            H,
        )
        .await
        .unwrap();
    assert!(same.is_empty());
    let all = s(&["a", "b", "c", "d", "e", "g", "h", "i"]);
    let ids = |locks: Vec<oxid::state::models::Lock>| -> Vec<String> {
        locks.into_iter().map(|l| l.lock_id).collect()
    };
    // Another holder's lock on one address, A's on the rest: refused, nothing written.
    let other = ids(b.acquire_locks(&ws, &all[..1], "B", 600).await.unwrap());
    let rest = ids(b.acquire_locks(&ws, &all[1..], "A", 600).await.unwrap());
    not_locked(
        b.replace_provider(&ws, "hashicorp/aws", to, None, "A")
            .await
            .unwrap_err(),
    );
    b.release_locks(&other).await.unwrap();
    b.release_locks(&rest).await.unwrap();
    // Locks on some of the addresses only: refused, none of them written.
    let some = ids(b.acquire_locks(&ws, &all[..7], "A", 600).await.unwrap());
    not_locked(
        b.replace_provider(&ws, "hashicorp/aws", to, None, "A")
            .await
            .unwrap_err(),
    );
    b.release_locks(&some).await.unwrap();
    // An expired lock fences too.
    let expired = ids(b.acquire_locks(&ws, &all, "A", 1).await.unwrap());
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    not_locked(
        b.replace_provider(&ws, "hashicorp/aws", to, None, "A")
            .await
            .unwrap_err(),
    );
    b.release_locks(&expired).await.unwrap();
    assert_eq!(rows().await, before);
    assert_eq!(
        b.get_workspace(ws_name).await.unwrap().unwrap().serial,
        serial
    );

    // Under its locks: every form of hashicorp/aws moves, in one write.
    let locks = ids(b.acquire_locks(&ws, &all, "A", 600).await.unwrap());
    let run = b
        .start_run(&ws, operation::STATE_REPLACE_PROVIDER, 7, &prov("A", None))
        .await
        .unwrap();
    let changed = b
        .replace_provider(
            &ws,
            "registry.terraform.io/hashicorp/aws",
            to,
            Some(&run),
            "A",
        )
        .await
        .unwrap();
    assert_eq!(changed, all);
    b.release_locks(&locks).await.unwrap();
    let after = rows().await;
    let want = [
        "registry.opentofu.org/hashicorp/aws",
        "registry.opentofu.org/hashicorp/aws.west",
        r#"provider["registry.opentofu.org/hashicorp/aws"]"#,
        r#"provider["registry.opentofu.org/hashicorp/aws"].east"#,
        r#"module.m.provider["registry.opentofu.org/hashicorp/aws"]"#,
        "hashicorp/random",
        "registry.opentofu.org/hashicorp/aws",
        "registry.opentofu.org/hashicorp/aws",
        r#"module.m.provider["registry.opentofu.org/hashicorp/aws"].west"#,
        "",
    ];
    assert_eq!(after.len(), want.len());
    for ((address, provider, version), (old, want)) in after.iter().zip(before.iter().zip(want)) {
        assert_eq!((address, provider.as_str()), (&old.0, want));
        let bumped = if address == "f" || address == "j" {
            old.2
        } else {
            old.2 + 1
        };
        assert_eq!(*version, bumped, "{address}");
    }
    assert!(b.get_workspace(ws_name).await.unwrap().unwrap().serial > serial);
    // A long-form row reads back as its provider instance, alias kept.
    assert_eq!(
        oxid::provider::manager::split_instance(&provider_instance(&after[1].1)),
        ("registry.opentofu.org/hashicorp/aws", Some("west"))
    );
    // One history row per resource, with the run and the old and new value.
    let history = b.get_resource_history(&ws, "b", 10).await.unwrap();
    assert_eq!(history.len(), 1, "{history:?}");
    assert_eq!(history[0].action, action::REPLACE_PROVIDER);
    assert_eq!(history[0].run_id.as_deref(), Some(run.as_str()));
    let attrs: serde_json::Value =
        serde_json::from_str(history[0].attributes_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        attrs,
        json!({"from": "hashicorp/aws.west", "to": "registry.opentofu.org/hashicorp/aws.west"})
    );
    assert!(b
        .get_resource_history(&ws, "f", 10)
        .await
        .unwrap()
        .is_empty());

    // Within the default host a short row stays short; the workspace lock covers every address.
    let whole = ids(b
        .acquire_locks(&ws, &s(&[WORKSPACE_LOCK_ADDRESS]), "A", 600)
        .await
        .unwrap());
    let moved = b
        .replace_provider(&ws, "hashicorp/random", "acme/random", None, "A")
        .await
        .unwrap();
    b.release_locks(&whole).await.unwrap();
    assert_eq!(moved, s(&["f"]));
    let f = b.get_resource(&ws, "f").await.unwrap().unwrap();
    assert_eq!(f.provider_source, "acme/random");
}

#[test]
fn provider_addresses_normalize() {
    use oxid::state::models::{provider_fqn, replaced_provider};
    assert_eq!(
        provider_fqn("aws").as_deref(),
        Some("registry.terraform.io/hashicorp/aws")
    );
    assert_eq!(
        provider_fqn("Acme/Thing").as_deref(),
        Some("registry.terraform.io/acme/thing")
    );
    assert_eq!(
        provider_fqn("example.com/acme/thing").as_deref(),
        Some("example.com/acme/thing")
    );
    assert_eq!(
        provider_fqn("Example.com:8443/acme/my_thing").as_deref(),
        Some("example.com:8443/acme/my_thing")
    );
    for bad in [
        "",
        "a/",
        "/a",
        "a/b.c",
        "h/a/b/c",
        r#"provider["a/b"]"#,
        r#"h"]x/a/b"#,
        "a/b\tc",
        "../a/b",
        ".h/a/b",
        "-x/aws",
        "a/_b",
        "a/thing\u{e9}",
    ] {
        assert_eq!(provider_fqn(bad), None, "{bad}");
    }
    let (from, to) = (
        "registry.terraform.io/hashicorp/aws",
        "example.com/acme/aws",
    );
    assert_eq!(replaced_provider("", from, to), None);
    assert_eq!(replaced_provider("hashicorp/awscc", from, to), None);
    assert_eq!(
        replaced_provider(" hashicorp/aws.x ", from, to).as_deref(),
        Some("example.com/acme/aws.x")
    );
}

#[tokio::test]
async fn sqlite_replace_provider() {
    let b = sqlite().await;
    check_replace_provider(&b, "ws").await;
    check_replace_provider_short_rows(&b).await;
}

/// A short row (`hashicorp/aws`, no host) is the provider on either default registry, so a
/// FROM on registry.terraform.io or registry.opentofu.org moves it; a row with a host moves
/// only with a FROM on that host.
async fn check_replace_provider_short_rows(b: &dyn StateBackend) {
    let stored = [
        ("s1", "hashicorp/aws"),
        ("s2", "HashiCorp/AWS.west"),
        ("tf", "registry.terraform.io/hashicorp/aws"),
        ("tofu", r#"provider["registry.opentofu.org/hashicorp/aws"]"#),
        ("other", "example.com/hashicorp/aws"),
    ];
    let to = "example.com/acme/aws";
    for (ws_name, from, moved) in [
        (
            "tofu-host",
            "Registry.OpenTofu.org/HashiCorp/AWS",
            ["s1", "s2", "tofu"],
        ),
        (
            "tf-host",
            "registry.terraform.io/hashicorp/aws",
            ["s1", "s2", "tf"],
        ),
        ("short", "hashicorp/aws", ["s1", "s2", "tf"]),
    ] {
        let ws = b.create_workspace(ws_name).await.unwrap();
        b.lock_all(&ws).await;
        for (address, provider) in stored {
            let mut r = ResourceState::new(&ws, "t", address, address);
            r.provider_source = provider.into();
            b.upsert(&r).await.unwrap();
        }
        let changed = b.replace_provider(&ws, from, to, None, H).await.unwrap();
        let mut want = s(&moved);
        want.sort();
        assert_eq!(changed, want, "{ws_name}");
        let s2 = b.get_resource(&ws, "s2").await.unwrap().unwrap();
        assert_eq!(s2.provider_source, "example.com/acme/aws.west", "{ws_name}");
        let other = b.get_resource(&ws, "other").await.unwrap().unwrap();
        assert_eq!(other.provider_source, "example.com/hashicorp/aws");
        // A short row already names both default hosts: moving it between them as a short row
        // changes nothing.
        let ws2 = b
            .create_workspace(&format!("{ws_name}-noop"))
            .await
            .unwrap();
        let mut r = ResourceState::new(&ws2, "t", "s", "s");
        r.provider_source = "hashicorp/aws".into();
        b.upsert(&r).await.unwrap();
        let none = b
            .replace_provider(
                &ws2,
                "registry.opentofu.org/hashicorp/aws",
                "hashicorp/aws",
                None,
                H,
            )
            .await
            .unwrap();
        assert!(none.is_empty(), "{ws_name}");
    }
}

/// `migrate(dry_run)` on a database at migration `from` (`create_v2_sqlite`'s rows) lists its
/// pending versions and changes nothing; then `migrate` applies them, and a command works on
/// the result.
async fn check_migrate(b: &dyn StateBackend, version: impl AsyncFn() -> i64, from: i64) {
    let pending: Vec<i64> = (oxid::state::migration::known_versions().into_iter())
        .filter(|v| *v > from)
        .collect();
    assert_eq!(b.migrate(true).await.unwrap(), pending);
    assert_eq!(b.migrate(true).await.unwrap(), pending);
    assert_eq!(version().await, from);
    assert_eq!(b.migrate(false).await.unwrap(), pending);
    assert_eq!(version().await, oxid::state::migration::LATEST_VERSION);
    assert!(b.migrate(true).await.unwrap().is_empty());
    assert!(b.migrate(false).await.unwrap().is_empty());
    let a = b.get_resource("w1", "random_pet.a").await.unwrap().unwrap();
    assert_eq!(a.version, 7);
    b.initialize().await.unwrap();
    // A write on the migrated schema.
    let mut next = a.clone();
    next.attributes_json = r#"{"id":"y"}"#.into();
    b.acquire_locks("w1", &s(&["random_pet.a"]), H, 60)
        .await
        .unwrap();
    assert_eq!(
        b.upsert_resource_checked(&next, Some(7), H).await.unwrap(),
        8
    );
}

#[tokio::test]
async fn sqlite_migrate() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    create_v2_sqlite(&path);
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    let version = async || -> i64 {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    check_migrate(&b, version, 2).await;

    // A new database: every version pending, and a dry run creates nothing.
    let path = dir.path().join("new.db");
    let fresh = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    let all: Vec<i64> = oxid::state::migration::known_versions();
    assert_eq!(fresh.migrate(true).await.unwrap(), all);
    let tables: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM sqlite_master", [], |r| r.get(0))
        .unwrap();
    assert_eq!(tables, 0);
    assert_eq!(fresh.migrate(false).await.unwrap(), all);
}

#[cfg(feature = "postgres")]
#[test]
fn pg_pool_max_values() {
    use oxid::state::postgres::pool_max;
    assert_eq!(pool_max(None).unwrap(), 10);
    assert_eq!(pool_max(Some("")).unwrap(), 10);
    assert_eq!(pool_max(Some(" 1 ")).unwrap(), 1);
    assert_eq!(pool_max(Some("100")).unwrap(), 100);
    for bad in ["0", "101", "-1", "ten", "2.5"] {
        let e = pool_max(Some(bad)).unwrap_err();
        assert!(format!("{e}").contains("OXID_PG_POOL_MAX"), "{e}");
    }
}

async fn sqlite() -> SqliteBackend {
    let b = SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    b
}

/// Revisions (design 0008, 21.3) round-trip through every row writer; moves keep or take one;
/// `deleted_by` finds deletes by runs with a commit only; the pin's compare and set; the runs'
/// columns.
async fn check_revisions(b: &dyn StateBackend) {
    use oxid::state::models::{ChangeCommit, JournalClear, Move, Pin, Revision, RowWrite};
    let ws = b.create_workspace("rev").await.unwrap();
    b.lock_all(&ws).await;
    let rev = |c: &str| Revision {
        commit: Some(c.repeat(40)),
        dirty: Some(false),
        tree: Some("f".repeat(40)),
        worktree: Some("w".into()),
        config_hash: Some("h".into()),
        run_id: Some(format!("run-{c}")),
    };
    let mut r = ResourceState::new(&ws, "terraform_data", "a", "terraform_data.a");
    r.revision = rev("a");
    b.upsert(&r).await.unwrap();
    let got = b
        .get_resource(&ws, "terraform_data.a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.revision, rev("a"));
    // A checked update takes the row's new revision; one that keeps the read row keeps it.
    let mut next = got.clone();
    next.revision = rev("b");
    let v = b
        .upsert_resource_checked(&next, Some(got.version), H)
        .await
        .unwrap();
    let listed = b.list_resources(&ws, &Default::default()).await.unwrap();
    assert_eq!(listed[0].revision, rev("b"));
    // A move without a revision keeps it; with one, takes it.
    let mv = |from: &str, to: &str, v: i64, revision| Move {
        from: from.into(),
        to: to.into(),
        expected_version: v,
        revision,
    };
    let v = b
        .move_resources(
            &ws,
            &[mv("terraform_data.a", "terraform_data.m", v, None)],
            H,
        )
        .await
        .unwrap()[0];
    let got = b
        .get_resource(&ws, "terraform_data.m")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.revision, rev("b"));
    let v = b
        .move_resources(
            &ws,
            &[mv(
                "terraform_data.m",
                "terraform_data.n",
                v,
                Some(rev("c")),
            )],
            H,
        )
        .await
        .unwrap()[0];
    let got = b
        .get_resource(&ws, "terraform_data.n")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.revision, rev("c"));

    // A delete by a run with a commit counts; by one without (a destroy, `state rm`), not.
    let mut p = prov("h", None);
    p.revision = rev("d");
    p.allow_stale = Some(true);
    let run = b.start_run(&ws, "apply", 1, &p).await.unwrap();
    let delete = |address, version, run_id| ChangeCommit {
        workspace_id: &ws,
        address,
        run_id,
        write: RowWrite::Delete(version),
        history_action: "delete",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    };
    b.commit_change(&delete("terraform_data.n", v, Some(&run)), H)
        .await
        .unwrap();
    let mut other = ResourceState::new(&ws, "terraform_data", "o", "terraform_data.o");
    other.revision = rev("a");
    b.upsert(&other).await.unwrap();
    let ov = b
        .get_resource(&ws, "terraform_data.o")
        .await
        .unwrap()
        .unwrap()
        .version;
    let rm = b
        .start_run(&ws, "state rm", 1, &prov("h", None))
        .await
        .unwrap();
    b.commit_change(&delete("terraform_data.o", ov, Some(&rm)), H)
        .await
        .unwrap();
    let found = b
        .deleted_by(
            &ws,
            &s(&["terraform_data.n", "terraform_data.o", "terraform_data.x"]),
        )
        .await
        .unwrap();
    assert_eq!(found.len(), 1, "{found:?}");
    let by = &found["terraform_data.n"];
    // The run's own columns, read back through the join (`allow_stale` is checked end to end).
    assert_eq!(
        (by.commit.clone(), by.run_id.clone()),
        (rev("d").commit, Some(run.clone()))
    );
    assert_eq!((by.tree.clone(), by.dirty), (rev("d").tree, Some(false)));

    // The pin: set, compare and set, cleared.
    let pin = |c: &str, advance| Pin {
        commit: c.repeat(40),
        tree: None,
        advance,
    };
    assert!(b
        .set_workspace_pin(&ws, Some(&pin("1", true)), None, H)
        .await
        .unwrap());
    let w = b.get_workspace("rev").await.unwrap().unwrap();
    assert_eq!(w.pin, Some(pin("1", true)));
    let stale = "9".repeat(40);
    assert!(!b
        .set_workspace_pin(&ws, Some(&pin("2", true)), Some(&stale), H)
        .await
        .unwrap());
    let one = "1".repeat(40);
    assert!(b
        .set_workspace_pin(&ws, Some(&pin("2", true)), Some(&one), H)
        .await
        .unwrap());
    assert_eq!(
        b.list_workspaces().await.unwrap()[0].pin,
        Some(pin("2", true))
    );
    assert!(b.set_workspace_pin(&ws, None, None, H).await.unwrap());
    assert_eq!(b.get_workspace("rev").await.unwrap().unwrap().pin, None);
}

#[tokio::test]
async fn sqlite_revisions() {
    check_revisions(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_locked_by_others() {
    check_locked_by_others(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_journal_and_holders() {
    check_journal_and_holders(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_versions() {
    check_versions(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_sync_prunes_outputs_and_deposed() {
    check_sync_prunes_outputs_and_deposed(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_reimport_output_sensitive() {
    check_reimport_output_sensitive(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_journal_keeps_objects() {
    check_journal_keeps_objects(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_one_lineage_one_workspace() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let a = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    a.initialize().await.unwrap();
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    check_one_lineage_one_workspace(&a, &b).await;
}

#[tokio::test]
async fn sqlite_failed_run_that_wrote_is_a_write() {
    check_failed_run_that_wrote_is_a_write(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_lost_lease_writes_nothing() {
    check_lost_lease_writes_nothing(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_reimport_moved() {
    check_reimport_moved(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_import_into_emptied_workspace() {
    check_import_into_emptied_workspace(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_move() {
    check_move(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_query_redaction_scales() {
    check_query_redaction_scales(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_query_redacts_secrets() {
    let bypasses = [
        "SELECT attributes_json FROM main.resources",
        "SELECT private FROM main.resources",
        "WITH resources AS (SELECT * FROM main.resources) SELECT attributes_json FROM resources",
        // The authorizer is never asked about a JOIN ... USING / NATURAL JOIN column.
        "WITH g(attributes_json) AS (VALUES (NULL)) \
         SELECT attributes_json FROM g FULL JOIN main.resources USING (attributes_json)",
        "WITH g(private) AS (VALUES (NULL)) SELECT * FROM g NATURAL FULL JOIN main.resources",
        "WITH g(output_value) AS (VALUES (NULL)) \
         SELECT output_value FROM g FULL JOIN main.resource_outputs USING (output_value)",
        "ATTACH DATABASE ':memory:' AS x",
        "SELECT attributes_json FROM main.resource_history",
        "SELECT planned_json FROM main.pending_ops",
        "SELECT output_value FROM main.resource_outputs",
    ];
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    check_query_redacts_secrets(&b, &s(&bypasses), async || {
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute("UPDATE resource_history SET stored_masked = NULL", [])
            .unwrap();
    })
    .await;
    // Unqualified table names resolve to oxid's own tables again afterwards.
    let ws = b.get_workspace("redact").await.unwrap().unwrap().id;
    let r = b
        .get_resource(&ws, "random_password.p")
        .await
        .unwrap()
        .unwrap();
    assert!(r.attributes_json.contains("hunter2-attr"));
    assert_eq!(r.private, b"hunter2-private");
}

#[tokio::test]
async fn sqlite_private_and_schema_version() {
    check_private_and_schema_version(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_locks() {
    check_locks(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_lock_renewal() {
    check_lock_renewal(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_query_decodes_every_column_type() {
    let b = sqlite().await;
    let rows = b
        .query_raw("SELECT 1.5 AS f, -2 AS i, x'00ff10' AS b, NULL AS n, 'txt' AS t")
        .await
        .unwrap();
    assert_eq!(
        rows[0],
        serde_json::json!({"f": 1.5, "i": -2, "b": "00ff10", "n": null, "t": "txt"})
    );
}

#[tokio::test]
async fn sqlite_query_read_only() {
    let b = sqlite().await;
    check_query_read_only(&b, "ws").await;
    // stmt_readonly() alone would let these through.
    let dir = TempDir::new().unwrap();
    let attach = format!(
        "ATTACH DATABASE '{}' AS x",
        dir.path().join("x.db").display()
    );
    for sql in [attach.as_str(), "BEGIN", "PRAGMA journal_mode=DELETE"] {
        assert!(b.query_raw(sql).await.is_err(), "should reject: {sql}");
    }
    assert!(!dir.path().join("x.db").exists());
    // The authorizer is removed afterwards: normal writes still work.
    let ws = b.get_workspace("ws").await.unwrap().unwrap();
    b.set_output(&ws.id, "", "o", "1", false, H).await.unwrap();
    b.clear_outputs(&ws.id, "", H).await.unwrap();
    let after = b.get_workspace("ws").await.unwrap().unwrap();
    assert_eq!(after.serial, ws.serial + 2);
}

#[tokio::test]
async fn sqlite_query_errors_are_returned() {
    let b = sqlite().await;
    // Fails while stepping rows, not while preparing.
    let e = b
        .query_raw("SELECT json_extract('not json', '$') AS v")
        .await
        .expect_err("a failing row must fail the query");
    assert!(format!("{e:#}").contains("JSON"), "{e:#}");
}

/// v0.4.4's `initialize()` ran exactly these statements (schema.rs is unchanged
/// since v0.4.4 and frozen as migration 1).
fn create_v044_sqlite(path: &std::path::Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(schema::CREATE_TABLES_SQL).unwrap();
    conn.execute_batch(schema::CREATE_INDEXES_SQL).unwrap();
    conn.execute(
        "INSERT OR IGNORE INTO schema_version (version, applied_at, description) VALUES (1, 'now', 'Initial schema')",
        [],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w1', 'default', 't', 't');
         INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
             attributes_json, created_at, updated_at)
         VALUES ('r1', 'w1', 'aws_vpc', 'main', 'aws_vpc.main', 'created', '{\"id\":\"vpc-1\"}', 't', 't');
         INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, lock_id, operation)
         VALUES ('aws_vpc.main', 'w1', 't', 'old', 'l1', 'apply');",
    )
    .unwrap();
}

#[tokio::test]
async fn sqlite_upgrades_v044_in_place() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    create_v044_sqlite(&path);

    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    b.initialize().await.unwrap(); // idempotent

    let ws = b.get_workspace("default").await.unwrap().unwrap();
    assert_eq!(ws.lineage.len(), 36);
    assert_eq!(ws.serial, 0);
    let r = b.get_resource("w1", "aws_vpc.main").await.unwrap().unwrap();
    assert_eq!(r.attributes_json, r#"{"id":"vpc-1"}"#);
    assert_eq!(r.version, 0);
    let held = b.is_locked("aws_vpc.main", "w1").await.unwrap().unwrap();
    // Pre-existing rows take part in optimistic concurrency from version 0 (written under the
    // lock the old database holds).
    let fence = held.locked_by.as_str();
    assert_eq!(
        b.upsert_resource_checked(&r, Some(0), fence).await.unwrap(),
        1
    );

    let rows = b
        .query_raw("SELECT MAX(version) AS v FROM schema_migrations")
        .await
        .unwrap();
    assert_eq!(rows[0]["v"], oxid::state::migration::LATEST_VERSION);
}

/// A database at migration 2 (v0.5 before provider private data).
fn create_v2_sqlite(path: &std::path::Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)",
    )
    .unwrap();
    for (version, stmts) in &oxid::state::migration::SQLITE_MIGRATIONS[..2] {
        for sql in *stmts {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 'now')",
            [version],
        )
        .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
             VALUES ('w1', 'default', 't', 't', 'l', 5);
         INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
             attributes_json, schema_version, created_at, updated_at, version)
         VALUES ('r1', 'w1', 'random_pet', 'a', 'random_pet.a', 'created', '{\"id\":\"x\"}', 0, 't', 't', 7),
                ('r2', 'w1', 'aws_vpc', 'b', 'aws_vpc.b', 'created', '{\"id\":\"vpc-1\"}', 1, 't', 't', 2);",
    )
    .unwrap();
}

#[tokio::test]
async fn sqlite_upgrades_v2_to_v3() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    create_v2_sqlite(&path);

    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    b.initialize().await.unwrap(); // idempotent

    let ws = b.get_workspace("default").await.unwrap().unwrap();
    assert_eq!((ws.lineage.as_str(), ws.serial), ("l", 5));
    let a = b.get_resource("w1", "random_pet.a").await.unwrap().unwrap();
    assert_eq!(a.attributes_json, r#"{"id":"x"}"#);
    assert_eq!(a.version, 7);
    // oxid wrote 0 whatever the provider's version was: unknown
    assert_eq!(a.schema_version, None);
    assert!(a.private.is_empty());
    // A real version (from imported Terraform state) is kept
    let v = b.get_resource("w1", "aws_vpc.b").await.unwrap().unwrap();
    assert_eq!((v.schema_version, v.version), (Some(1), 2));

    let mut next = a.clone();
    next.private = b"p".to_vec();
    next.schema_version = Some(0);
    b.acquire_locks("w1", &s(&["random_pet.a"]), H, 60)
        .await
        .unwrap();
    assert_eq!(
        b.upsert_resource_checked(&next, Some(7), H).await.unwrap(),
        8
    );
    let a = b.get_resource("w1", "random_pet.a").await.unwrap().unwrap();
    assert_eq!(
        (a.private.as_slice(), a.schema_version),
        (&b"p"[..], Some(0))
    );
}

#[tokio::test]
async fn sqlite_tfstate_addresses() {
    check_tfstate_addresses(&sqlite().await, "ws").await;
}

#[tokio::test]
async fn sqlite_tfstate_refusals() {
    check_tfstate_refusals(&sqlite().await, "ws").await;
}

/// Rows imported before migration 4, at the addresses those versions wrote.
const PRE_V4_ROWS: &str = "
INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
    VALUES ('w1', 'default', 't', 't', 'l', 5);
INSERT INTO resources (id, workspace_id, resource_type, resource_name, resource_mode, index_key,
    address, status, attributes_json, created_at, updated_at, version)
VALUES ('r1', 'w1', 'null_resource', 'x', 'managed', 'a', 'null_resource.x[a]', 'created', '{}', 't', 't', 3),
       ('r2', 'w1', 'null_resource', 'n', 'managed', '0', 'null_resource.n[0]', 'created', '{}', 't', 't', 3),
       ('r3', 'w1', 'null_data_source', 'd', 'data', NULL, 'null_data_source.d', 'created', '{}', 't', 't', 3),
       ('r4', 'w1', 'null_resource', 'y', 'managed', 'k', 'null_resource.y[\"k\"]', 'created', '{}', 't', 't', 3);
INSERT INTO resource_history (id, workspace_id, address, action, captured_at)
    VALUES ('h1', 'w1', 'null_resource.x[a]', 'import', 't');
INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, lock_id, operation)
    VALUES ('null_resource.x[a]', 'w1', 't', 'me', 'l1', 'apply');
INSERT INTO runs (id, workspace_id, started_at, status, operation)
    VALUES ('run1', 'w1', 't', 'succeeded', 'apply');
INSERT INTO run_resources (run_id, resource_address, action, status)
VALUES ('run1', 'a', '+', 'succeeded'), ('run1', 'b', '~', 'succeeded'),
       ('run1', 'c', '-', 'succeeded'), ('run1', 'd', '-/+', 'succeeded'),
       ('run1', 'e', '<=', 'succeeded'), ('run1', 'f', 'create', 'succeeded')
";

/// `run_resources.action` of `PRE_V4_ROWS` after migration 5 (symbols become words).
const V5_RUN_ACTIONS: &str = "create,update,delete,replace,read,create";

const V4_ADDRESSES: [&str; 4] = [
    "data.null_data_source.d",
    "null_resource.n[0]",
    "null_resource.x[\"a\"]",
    "null_resource.y[\"k\"]",
];

/// Migration 4 moves imported rows to the addresses the configuration uses, with their
/// history and locks.
#[tokio::test]
async fn sqlite_v4_rewrites_imported_addresses() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)",
    )
    .unwrap();
    for (version, stmts) in &oxid::state::migration::SQLITE_MIGRATIONS[..3] {
        for sql in *stmts {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 'now')",
            [version],
        )
        .unwrap();
    }
    conn.execute_batch(PRE_V4_ROWS).unwrap();
    drop(conn);

    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    assert_eq!(addresses(&b, "w1").await, V4_ADDRESSES);
    let row = |sql: &'static str| b.query_raw(sql);
    assert_eq!(
        row("SELECT address FROM resource_history").await.unwrap()[0]["address"],
        "null_resource.x[\"a\"]"
    );
    assert_eq!(
        row("SELECT resource_address AS a FROM resource_locks")
            .await
            .unwrap()[0]["a"],
        "null_resource.x[\"a\"]"
    );
    assert_eq!(
        row("SELECT group_concat(action) AS a FROM (SELECT action FROM run_resources ORDER BY resource_address)")
            .await
            .unwrap()[0]["a"],
        V5_RUN_ACTIONS
    );
    assert_eq!(
        row("SELECT MAX(version) AS v FROM schema_migrations")
            .await
            .unwrap()[0]["v"],
        oxid::state::migration::LATEST_VERSION
    );
}

/// Rows `import tfstate`, `init` and `sync` wrote before migration 6: Terraform's cty paths
/// as marks, and history unmasked.
const PRE_V6_ROWS: &str = r#"
INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
    VALUES ('w1', 'default', 't', 't', 'l', 5);
INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
    attributes_json, sensitive_attrs, created_at, updated_at, version)
VALUES ('r1', 'w1', 'random_password', 'p', 'random_password.p', 'created',
        '{"id":"none","result":"s3cr3t-pw","bcrypt_hash":"$2a$h4sh","length":16}',
        '[[{"type":"get_attr","value":"bcrypt_hash"}],[{"type":"get_attr","value":"result"}]]', 't', 't', 3),
       ('r2', 'w1', 'null_resource', 'n', 'null_resource.n', 'created',
        '{"id":"1","triggers":{"s":"s3cr3t-pw","t":"plain"}}',
        '[[{"type":"get_attr","value":"triggers"},{"type":"index","value":{"value":"s","type":"string"}}]]', 't', 't', 3),
       ('r3', 'w1', 'null_resource', 'u', 'null_resource.u', 'created',
        '{"id":"2","a":"s3cr3t-pw","b":"plain"}', '[{"unreadable":true}]', 't', 't', 3),
       ('r4', 'w1', 'null_resource', 'o', 'null_resource.o', 'created',
        '{"id":"3","triggers":{"s":"s3cr3t-pw"}}', '["triggers[\"s\"]"]', 't', 't', 3);
INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, captured_at)
VALUES ('h1', 'w1', 'random_password.p', 'import',
        '{"id":"none","result":"s3cr3t-pw","bcrypt_hash":"$2a$h4sh","length":16}', 't'),
       ('h2', 'w1', 'null_resource.n', 'import', '{"id":"1","triggers":{"s":"s3cr3t-pw","t":"plain"}}', 't'),
       ('h3', 'w1', 'null_resource.u', 'create', '{"id":"2","a":"s3cr3t-pw","b":"plain"}', 't')
"#;

/// After migration 6: the marks of `PRE_V6_ROWS` are oxid's (an unreadable one masks every
/// attribute but `id`) and their history is masked.
async fn check_v6_marks(b: &dyn StateBackend) {
    let marks = |address: &'static str| async move {
        b.get_resource("w1", address)
            .await
            .unwrap()
            .unwrap()
            .sensitive_attrs
    };
    assert_eq!(
        marks("random_password.p").await,
        s(&["bcrypt_hash", "result"])
    );
    assert_eq!(marks("null_resource.n").await, s(&["triggers[\"s\"]"]));
    assert_eq!(marks("null_resource.u").await, s(&["a", "b"]));
    assert_eq!(marks("null_resource.o").await, s(&["triggers[\"s\"]"]));
    let history = |address: &'static str| async move {
        let rows = b.get_resource_history("w1", address, 10).await.unwrap();
        let attrs = rows[0].attributes_json.as_deref().unwrap();
        serde_json::from_str::<serde_json::Value>(attrs).unwrap()
    };
    let masked = "(sensitive value)";
    assert_eq!(
        history("random_password.p").await,
        serde_json::json!({"id": "none", "result": masked, "bcrypt_hash": masked, "length": 16})
    );
    assert_eq!(
        history("null_resource.n").await,
        serde_json::json!({"id": "1", "triggers": {"s": masked, "t": "plain"}})
    );
    assert_eq!(
        history("null_resource.u").await,
        serde_json::json!({"id": "2", "a": masked, "b": masked})
    );
}

/// Migration 6 rewrites marks imported as cty paths, and masks their history.
#[tokio::test]
async fn sqlite_v6_rewrites_imported_marks() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)",
    )
    .unwrap();
    for (version, stmts) in &oxid::state::migration::SQLITE_MIGRATIONS[..5] {
        for sql in *stmts {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 'now')",
            [version],
        )
        .unwrap();
    }
    conn.execute_batch(PRE_V6_ROWS).unwrap();

    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    check_v6_marks(&b).await;
    let rows = b
        .query_raw("SELECT MAX(version) AS v FROM schema_migrations")
        .await
        .unwrap();
    assert_eq!(rows[0]["v"], oxid::state::migration::LATEST_VERSION);

    // A cty path left in a row (written by another tool) is still read as a mark.
    conn.execute(
        "UPDATE resources SET sensitive_attrs = '[[{\"type\":\"get_attr\",\"value\":\"result\"}]]'
         WHERE address = 'random_password.p'",
        [],
    )
    .unwrap();
    let r = b.get_resource("w1", "random_password.p").await.unwrap();
    assert_eq!(r.unwrap().sensitive_attrs, s(&["result"]));
}

/// Every row of every table (but `schema_migrations`), reading only `columns` of each where
/// given (the columns it had before a migration).
fn sqlite_rows(
    conn: &rusqlite::Connection,
    columns: &std::collections::BTreeMap<String, Vec<String>>,
) -> Vec<(String, Vec<rusqlite::types::Value>)> {
    let mut out = vec![];
    for (table, cols) in columns {
        let sql = format!("SELECT {} FROM {table} ORDER BY rowid", cols.join(", "));
        let mut stmt = conn.prepare(&sql).unwrap();
        let rows = stmt
            .query_map([], |r| {
                (0..cols.len())
                    .map(|i| r.get::<_, rusqlite::types::Value>(i))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        for row in rows {
            out.push((table.clone(), row.unwrap()));
        }
    }
    out
}

fn sqlite_columns(conn: &rusqlite::Connection) -> std::collections::BTreeMap<String, Vec<String>> {
    let tables: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' \
             AND name NOT LIKE 'sqlite_%' AND name <> 'schema_migrations'",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    tables
        .into_iter()
        // Side tables (design 0010, 5.1): every 0.11.4 writer's open makes them, no migration.
        .filter(|t: &String| !oxid::state::side_tables::SIDE_TABLES.contains(&t.as_str()))
        .map(|t| {
            let cols = conn
                .prepare(&format!("SELECT name FROM pragma_table_info('{t}')"))
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            (t, cols)
        })
        .collect()
}

/// Migration 10 upgrades a database written by 0.7/0.8 (schema 9) in place: no existing value
/// changes, old runs read NULL in the new columns, a second initialize is a no-op, and new runs
/// fill them.
#[tokio::test]
async fn sqlite_upgrades_v9_to_v10() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)",
    )
    .unwrap();
    let v9 = &oxid::state::migration::SQLITE_MIGRATIONS[..9];
    assert_eq!(v9.last().unwrap().0, 9);
    for (version, stmts) in v9 {
        for sql in *stmts {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, 'now')",
            [version],
        )
        .unwrap();
    }
    conn.execute_batch(
        "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
             VALUES ('w1', 'default', 't', 't', 'l', 5);
         INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
             attributes_json, created_at, updated_at, version, skip_destroy)
         VALUES ('r1', 'w1', 'aws_vpc', 'main', 'aws_vpc.main', 'created', '{\"id\":\"vpc-1\"}', 't', 't', 3, 1);
         INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation,
             resources_planned, resources_succeeded, resources_failed, holder, agent_id, error_code)
         VALUES ('run1', 'w1', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:01+00:00',
             'succeeded', 'apply', 1, 1, 0, 'alice@h pid=1 host=h id=x', 'agent-a', NULL),
                ('run2', 'w1', '2026-01-02T00:00:00+00:00', '2026-01-02T00:00:00+00:00',
             'refused', 'apply', 0, 0, 0, 'bob@h pid=2 host=h id=y', NULL, 'lock_held');
         INSERT INTO resource_history (id, workspace_id, address, action, attributes_json,
             run_id, captured_at, stored_masked)
         VALUES ('h1', 'w1', 'aws_vpc.main', 'create', '{\"id\":\"vpc-1\"}', 'run1', 't', 1);
         INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value,
             sensitive)
         VALUES ('o1', 'w1', '', 'vpc', '\"vpc-1\"', 0);
         INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, lock_id,
             operation)
         VALUES ('aws_vpc.main', 'w1', 't', 'alice@h pid=1 host=h id=x', 'l1', 'apply');",
    )
    .unwrap();
    let before_columns = sqlite_columns(&conn);
    let before = sqlite_rows(&conn, &before_columns);
    assert_eq!(before.len(), 7, "{before:?}");

    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    b.initialize().await.unwrap(); // idempotent
    assert_eq!(sqlite_rows(&conn, &before_columns), before, "data changed");
    let mut after_columns = sqlite_columns(&conn);
    for (table, column) in V11_COLUMNS.iter().chain(V13_COLUMNS) {
        after_columns
            .get_mut(*table)
            .unwrap()
            .retain(|c| c != column);
    }
    // Migration 12's table.
    assert!(after_columns.remove("encryption_keys").is_some());
    let runs = after_columns.remove("runs").unwrap();
    let old_runs = before_columns["runs"].clone();
    assert_eq!(
        runs[..old_runs.len()],
        old_runs[..],
        "columns only appended"
    );
    assert_eq!(runs[old_runs.len()..], PROVENANCE_COLUMNS);
    let mut before_rest = before_columns.clone();
    before_rest.remove("runs");
    assert_eq!(after_columns, before_rest, "only runs gains columns");

    let rows = b
        .query_raw(&format!(
            "SELECT {} FROM runs ORDER BY id",
            PROVENANCE_COLUMNS.join(", ")
        ))
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    for row in &rows {
        for c in PROVENANCE_COLUMNS {
            assert!(row[c].is_null(), "{c}: {row}");
        }
    }
    let v: i64 = conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, oxid::state::migration::LATEST_VERSION);
    // The old runs are still runs (and the refused one is still not).
    let listed = b.list_runs("w1", 10).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].agent_id.as_deref(), Some("agent-a"));
    let id = b
        .start_run("w1", "apply", 1, &full_prov("me"))
        .await
        .unwrap();
    assert_eq!(
        provenance_row(&b, &id).await["actor_source"],
        "env:GITHUB_TRIGGERING_ACTOR"
    );
    // A database holding a version this binary does not know is refused (as 0.10.0, which knows
    // 10, refuses 11), even below the highest it knows: versions are a set (design 0008, 22.11).
    let known = oxid::state::migration::known_versions();
    let latest = oxid::state::migration::LATEST_VERSION;
    let e = oxid::state::migration::ensure_known(&[latest + 1], &Default::default()).unwrap_err();
    assert!(
        matches!(state_err(&e), StateError::SchemaTooNew { found, supported } if *found == latest + 1 && *supported == latest),
        "{e:#}"
    );
    let gap = (1..latest).find(|v| !known.contains(v));
    if let Some(gap) = gap {
        let e = oxid::state::migration::ensure_known(&[1, gap], &Default::default()).unwrap_err();
        assert!(matches!(state_err(&e), StateError::SchemaTooNew { found, .. } if *found == gap));
    }
    oxid::state::migration::ensure_known(&known, &Default::default()).unwrap();
}

/// `workspace delete` takes the workspace's ended and `assessed` migration records with it, in
/// one transaction, and refuses while a later one is active (design 0010, 16.2).
#[tokio::test]
async fn sqlite_delete_workspace_with_migration_records() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.create_workspace("w").await.unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS migration_records (id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL
            REFERENCES workspaces(id) ON DELETE RESTRICT, state TEXT NOT NULL, active INTEGER NOT NULL,
            source_json TEXT NOT NULL, attestation_json TEXT, verify_json TEXT, last_event_run_id TEXT,
            last_event_at TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            state_changed_at TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 1);
         INSERT INTO migration_records VALUES ('m1', '{ws}', 'aborted', 0, '{{}}', NULL, NULL, NULL, 'x', 'x', 'x', 'x', 1);
         INSERT INTO migration_records VALUES ('m2', '{ws}', 'source_frozen', 1, '{{}}', NULL, NULL, NULL, 'x', 'x', 'x', 'x', 1)"
    ))
    .unwrap();
    let e = b.delete_workspace("w").await.unwrap_err();
    assert!(format!("{e:#}").contains("source_frozen"), "{e:#}");
    assert!(b.get_workspace("w").await.unwrap().is_some());
    conn.execute(
        "UPDATE migration_records SET state = 'assessed' WHERE id = 'm2'",
        [],
    )
    .unwrap();
    b.delete_workspace("w").await.unwrap();
    assert!(b.get_workspace("w").await.unwrap().is_none());
    let left: i64 = conn
        .query_row("SELECT count(*) FROM migration_records", [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn sqlite_refuses_newer_schema() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oxid.db");
    {
        let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
        b.initialize().await.unwrap();
    }
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (99, 'x')",
            [],
        )
        .unwrap();
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    let e = b.initialize().await.unwrap_err();
    assert!(matches!(
        state_err(&e),
        StateError::SchemaTooNew { found: 99, .. }
    ));
}

/// A remote PostgreSQL server gets verified TLS unless the URL chooses a mode; local servers
/// (loopback, unix sockets) keep sqlx's default; a chosen weaker mode is warned about while an
/// encryption key crosses the connection.
#[cfg(feature = "postgres")]
#[test]
fn postgres_tls_is_verified_by_default() {
    use oxid::state::postgres::connect_options;
    use sqlx::postgres::PgSslMode;
    if std::env::var_os("PGSSLMODE").is_some() {
        common::skip("PGSSLMODE is set, and changes the defaults this checks");
        return;
    }
    let mode = |url: &str, key: bool| {
        let (options, warning) = connect_options(url, key).unwrap();
        (format!("{:?}", options.get_ssl_mode()), warning.is_some())
    };
    for url in [
        "postgres://u:p@db.example.com/oxid",
        "postgres://u:p@10.0.0.5:5432/oxid?options=-c%20search_path%3Dx",
        "postgres://u:p@[2001:db8::1]/oxid",
    ] {
        assert_eq!(mode(url, true), ("VerifyFull".into(), false), "{url}");
    }
    for url in [
        "postgres://u:p@localhost/oxid",
        "postgres://u:p@127.0.0.1:5433/oxid",
        "postgres://u:p@[::1]/oxid",
        "postgres:///oxid?host=/var/run/postgresql",
    ] {
        assert_eq!(mode(url, true), ("Prefer".into(), false), "{url}");
    }
    let weak = "postgres://u:p@db.example.com/oxid?sslmode=require";
    // Warned about whether or not an encryption key is in use, naming where the mode came from.
    assert_eq!(mode(weak, true), ("Require".into(), true));
    assert_eq!(mode(weak, false), ("Require".into(), true));
    let warning = connect_options(weak, true).unwrap().1.unwrap();
    assert!(!warning.contains(":p@"), "password shown");
    assert!(warning.contains("set by the URL"), "{warning}");
    assert!(warning.contains("OXID_STATE_ENCRYPTION_KEY"), "{warning}");
    let warning = connect_options(weak, false).unwrap().1.unwrap();
    assert!(!warning.contains("OXID_STATE_ENCRYPTION_KEY"), "{warning}");
    let full = "postgres://u:p@db.example.com/oxid?sslmode=verify-full";
    assert_eq!(mode(full, true), ("VerifyFull".into(), false));
    let local_disable = "postgres://u:p@localhost/oxid?sslmode=disable";
    assert_eq!(mode(local_disable, true), ("Disable".into(), false));
    assert!(matches!(
        connect_options("postgres://u:p@db.example.com/oxid?sslmode=disable", false)
            .unwrap()
            .0
            .get_ssl_mode(),
        PgSslMode::Disable
    ));
}

#[test]
fn redacts_database_urls() {
    assert_eq!(
        redact_url("postgres://oxid:secret@db:5432/oxid?sslmode=require&password=x"),
        "postgres://oxid:***@db:5432/oxid"
    );
    assert_eq!(redact_url("postgres://db/oxid"), "postgres://db/oxid");
    // Without a user part the query and fragment are dropped too.
    assert_eq!(
        redact_url("postgres://127.0.0.1:5433/db?user=oxid&password=SECRETPW123"),
        "postgres://127.0.0.1:5433/db"
    );
    assert_eq!(redact_url("https://mirror/p#tok"), "https://mirror/p");
    // #114: the keyword form is not a URL; none of it is shown.
    for keywords in ["host=db password=s3cret", "host=db password='a ?b://c'"] {
        let shown = redact_url(keywords);
        assert!(
            !shown.contains("s3cret") && !shown.contains("?b"),
            "{shown}"
        );
    }
}

// ─── Postgres ───────────────────────────────────────────────────────────────

#[cfg(feature = "postgres")]
mod pg {
    use super::*;
    use oxid::state::postgres::PostgresBackend;
    use oxid::state::postgres_schema;
    use std::sync::Arc;

    struct TestSchema {
        url: String,
        name: String,
        /// Query roles made by `query_backend`, dropped with the schema.
        roles: std::sync::Mutex<Vec<String>>,
    }

    impl TestSchema {
        fn new() -> Option<Self> {
            let url = crate::common::pg_url()?;
            let name = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            Some(Self {
                url,
                name,
                roles: Default::default(),
            })
        }

        async fn backend(&self) -> PostgresBackend {
            let b = PostgresBackend::connect(&self.url, &self.name)
                .await
                .unwrap();
            b.initialize().await.unwrap();
            b
        }

        /// A backend whose `oxid query` runs as its own read-only role, as it must.
        async fn query_backend(&self) -> PostgresBackend {
            let role = format!("oxid_qr_{}", uuid::Uuid::new_v4().simple());
            let b = self.backend().await.with_query_role(&role).unwrap();
            b.setup_query_role(None).await.unwrap();
            self.roles.lock().unwrap().push(role);
            b
        }

        async fn raw(&self) -> sqlx::PgPool {
            let url = format!(
                "{}{}options=-c search_path%3D{}",
                self.url,
                if self.url.contains('?') { "&" } else { "?" },
                self.name
            );
            sqlx::PgPool::connect(&url).await.unwrap()
        }

        async fn drop(self) {
            let pool = sqlx::PgPool::connect(&self.url).await.unwrap();
            for schema in [format!("{}_redacted", self.name), self.name.clone()] {
                sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let roles = std::mem::take(&mut *self.roles.lock().unwrap());
            for role in roles {
                for sql in [format!("DROP OWNED BY {role}"), format!("DROP ROLE {role}")] {
                    sqlx::query(&sql).execute(&pool).await.unwrap();
                }
            }
        }
    }

    macro_rules! pg_or_skip {
        () => {
            match TestSchema::new() {
                Some(t) => t,
                None => return,
            }
        };
    }

    #[tokio::test]
    async fn pg_versions() {
        let t = pg_or_skip!();
        check_versions(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_sync_prunes_outputs_and_deposed() {
        let t = pg_or_skip!();
        check_sync_prunes_outputs_and_deposed(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_reimport_output_sensitive() {
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        set_key(Some("test-key-1"));
        check_reimport_output_sensitive(&t.backend().await, "ws").await;
        set_key(None);
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_journal_keeps_objects() {
        let t = pg_or_skip!();
        check_journal_keeps_objects(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_one_lineage_one_workspace() {
        let t = pg_or_skip!();
        check_one_lineage_one_workspace(&t.backend().await, &t.backend().await).await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_failed_run_that_wrote_is_a_write() {
        let t = pg_or_skip!();
        check_failed_run_that_wrote_is_a_write(&t.backend().await).await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_lost_lease_writes_nothing() {
        let t = pg_or_skip!();
        check_lost_lease_writes_nothing(&t.backend().await).await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_reimport_moved() {
        let t = pg_or_skip!();
        check_reimport_moved(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_import_into_emptied_workspace() {
        let t = pg_or_skip!();
        check_import_into_emptied_workspace(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_revisions() {
        let t = pg_or_skip!();
        check_revisions(&t.backend().await).await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_move() {
        let t = pg_or_skip!();
        check_move(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_query_redaction_scales() {
        let t = pg_or_skip!();
        check_query_redaction_scales(&t.query_backend().await).await;
    }

    #[tokio::test]
    async fn pg_query_redacts_secrets() {
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        set_key(Some("test-key-1"));
        let b = t.query_backend().await;
        let bypasses: Vec<String> = [
            "SELECT attributes_json FROM SCHEMA.resources",
            "SELECT private FROM SCHEMA.resources",
            "SELECT attributes_json FROM SCHEMA.resource_history",
            "SELECT planned_json FROM SCHEMA.pending_ops",
            "SELECT pgp_sym_decrypt(decode(output_value, 'base64'), 'test-key-1') FROM SCHEMA.resource_outputs",
        ]
        .iter()
        .map(|q| q.replace("SCHEMA", &t.name))
        .collect();
        let legacy = format!(
            "UPDATE {}.resource_history SET stored_masked = NULL",
            t.name
        );
        check_query_redacts_secrets(&b, &bypasses, async || {
            sqlx::query(&legacy).execute(&t.raw().await).await.unwrap();
        })
        .await;
        // Statistics on the tables are not readable either (no privilege on them): several
        // rows sharing a secret make it a most common value.
        let ws = b.get_workspace("redact").await.unwrap().unwrap().id;
        for i in 0..5 {
            let mut r = ResourceState::new(&ws, "random_password", "q", &format!("q.p{i}"));
            r.attributes_json = r#"{"result":"hunter2-common"}"#.into();
            r.sensitive_attrs = s(&["result"]);
            b.upsert(&r).await.unwrap();
        }
        let raw = t.raw().await;
        for table in ["resources", "resource_history"] {
            let analyze = format!("ANALYZE {}.{table}", t.name);
            sqlx::query(&analyze).execute(&raw).await.unwrap();
        }
        let sql = format!(
            "SELECT s::text AS v FROM pg_stats s WHERE schemaname = '{}'",
            t.name
        );
        let leaked: Vec<String> = sqlx::query_scalar(&sql).fetch_all(&raw).await.unwrap();
        assert!(
            leaked.concat().contains("hunter2-common"),
            "owner sees the stats"
        );
        let stats = b.query_raw(&sql).await.unwrap();
        assert!(!serde_json::to_string(&stats).unwrap().contains("hunter2"));
        // A role set up by an earlier version (SELECT on the tables, here on one column) is
        // refused until setup is re-run.
        let grant = format!(
            "GRANT SELECT (attributes_json) ON {}.resource_history TO {}",
            t.name,
            b.query_role()
        );
        sqlx::query(&grant).execute(&raw).await.unwrap();
        let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
        assert!(format!("{e:#}").contains("setup-query-role"), "{e:#}");
        b.setup_query_role(None).await.unwrap();
        assert_eq!(b.query_raw("SELECT 1 AS one").await.unwrap().len(), 1);
        // So are views redacting as an earlier version did (it missed copied secrets): set up
        // again, a role that logs in keeps its login. Views of a newer version need a newer oxid.
        let function = format!(
            "{}_redacted.oxid_redact(jsonb, jsonb, jsonb, jsonb)",
            t.name
        );
        let role = b.query_role().to_string();
        for (comment, says) in [
            ("oxid query redaction 1", "setup-query-role"),
            ("oxid query redaction 99", "upgrade oxid"),
        ] {
            let sql = format!("COMMENT ON FUNCTION {function} IS '{comment}'");
            sqlx::query(&sql).execute(&raw).await.unwrap();
            let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
            assert!(format!("{e:#}").contains(says), "{e:#}");
        }
        sqlx::query(&format!("DROP FUNCTION {function} CASCADE"))
            .execute(&raw)
            .await
            .unwrap();
        let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
        assert!(format!("{e:#}").contains("setup-query-role"), "{e:#}");
        sqlx::query(&format!("ALTER ROLE {role} LOGIN"))
            .execute(&raw)
            .await
            .unwrap();
        b.setup_query_role(None).await.unwrap();
        let login: bool = sqlx::query_scalar("SELECT rolcanlogin FROM pg_roles WHERE rolname = $1")
            .bind(&role)
            .fetch_one(&raw)
            .await
            .unwrap();
        assert!(login, "setup without a password keeps the role's login");
        sqlx::query(&format!("ALTER ROLE {role} NOLOGIN"))
            .execute(&raw)
            .await
            .unwrap();
        assert_eq!(b.query_raw("SELECT 1 AS one").await.unwrap().len(), 1);
        // So is a raw grant on another schema's oxid tables (another state in this database).
        let other = TestSchema::new().unwrap();
        other.backend().await;
        let grant = format!(
            "GRANT USAGE ON SCHEMA {o} TO {r}; GRANT SELECT ON {o}.resources TO {r}",
            o = other.name,
            r = b.query_role()
        );
        sqlx::raw_sql(&grant).execute(&raw).await.unwrap();
        let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
        assert!(format!("{e:#}").contains("setup-query-role"), "{e:#}");
        other.drop().await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_private_and_schema_version() {
        let t = pg_or_skip!();
        check_private_and_schema_version(&t.query_backend().await, "ws").await;
        t.drop().await;
    }

    /// Schema at migration 2, written the way v0.5 before migration 3 did.
    async fn create_v2_pg(t: &TestSchema) -> sqlx::PgPool {
        drop(PostgresBackend::connect(&t.url, &t.name).await.unwrap());
        let pool = t.raw().await;
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        for (version, stmts) in &postgres_schema::PG_MIGRATIONS[..2] {
            for sql in *stmts {
                for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                    sqlx::query(stmt).execute(&pool).await.unwrap();
                }
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, now())")
                .bind(version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
                 VALUES ('w1', 'default', now(), now(), 'l', 5);
             INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
                 attributes_json, schema_version, created_at, updated_at, version)
             VALUES ('r1', 'w1', 'random_pet', 'a', 'random_pet.a', 'created', '{\"id\":\"x\"}', 0, now(), now(), 7),
                    ('r2', 'w1', 'aws_vpc', 'b', 'aws_vpc.b', 'created', '{\"id\":\"vpc-1\"}', 1, now(), now(), 2)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    #[tokio::test]
    async fn pg_upgrades_v2_to_v3() {
        let t = pg_or_skip!();
        let pool = create_v2_pg(&t).await;
        let b = t.backend().await;
        t.backend().await; // second initialize is a no-op
        let ws = b.get_workspace("default").await.unwrap().unwrap();
        assert_eq!((ws.lineage.as_str(), ws.serial), ("l", 5));
        let a = b.get_resource("w1", "random_pet.a").await.unwrap().unwrap();
        assert_eq!(a.attributes_json, r#"{"id":"x"}"#);
        assert_eq!((a.schema_version, a.version), (None, 7));
        assert!(a.private.is_empty());
        let v = b.get_resource("w1", "aws_vpc.b").await.unwrap().unwrap();
        assert_eq!((v.schema_version, v.version), (Some(1), 2));

        let mut next = a.clone();
        next.private = b"p".to_vec();
        next.schema_version = Some(0);
        b.acquire_locks("w1", &s(&["random_pet.a"]), H, 60)
            .await
            .unwrap();
        assert_eq!(
            b.upsert_resource_checked(&next, Some(7), H).await.unwrap(),
            8
        );
        let a = b.get_resource("w1", "random_pet.a").await.unwrap().unwrap();
        assert_eq!(
            (a.private.as_slice(), a.schema_version),
            (&b"p"[..], Some(0))
        );
        let v: i64 = sqlx::query_scalar("SELECT MAX(version)::int8 FROM schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(v, oxid::state::migration::LATEST_VERSION);
        pool.close().await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_locked_by_others() {
        let t = pg_or_skip!();
        check_locked_by_others(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_journal_and_holders() {
        let t = pg_or_skip!();
        check_journal_and_holders(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_agent_and_refused_runs() {
        let t = pg_or_skip!();
        check_agent_and_refused_runs(&t.query_backend().await, "ws").await;
        t.drop().await;
    }

    async fn session_user(pool: &sqlx::PgPool) -> String {
        sqlx::query_scalar("SELECT session_user::text")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Provenance through the query views; `db_user` is the login that wrote the row.
    #[tokio::test]
    async fn pg_run_provenance() {
        let t = pg_or_skip!();
        let user = session_user(&t.raw().await).await;
        let b = t.query_backend().await;
        check_run_provenance(&b, "ws", Some(&user)).await;

        // A NUL the sanitizer missed does not fail the run: PostgreSQL TEXT and JSONB reject it,
        // so it is dropped.
        let ws = b.create_workspace("nul").await.unwrap();
        b.lock_all(&ws).await;
        let p = RunProvenance {
            holder: "h".into(),
            reason: Some("a\0b".into()),
            details: Some(json!({"k\0": "a\0b", "l": ["c\0"]})),
            cloud_identities: Some(json!([{"region": "\0eu"}])),
            ..Default::default()
        };
        let id = b.start_run(&ws, "apply", 0, &p).await.unwrap();
        let row = provenance_row(&b, &id).await;
        assert_eq!(row["reason"], "ab");
        assert_eq!(row["provenance_json"], json!({"k": "ab", "l": ["c"]}));
        assert_eq!(row["cloud_identities"], json!([{"region": "eu"}]));

        // `db_user` is the login, not a role it switched to.
        let role = format!("oxid_t_role_{}", uuid::Uuid::new_v4().simple());
        let raw = t.raw().await;
        let grants = format!(
            "CREATE ROLE {role} NOLOGIN; GRANT {role} TO CURRENT_USER; \
             GRANT USAGE ON SCHEMA {s} TO {role}; GRANT INSERT ON {s}.runs TO {role}",
            s = t.name
        );
        sqlx::raw_sql(&grants).execute(&raw).await.unwrap();
        t.roles.lock().unwrap().push(role.clone());
        let mut tx = raw.begin().await.unwrap();
        sqlx::raw_sql(&format!(
            "SET LOCAL ROLE {role}; INSERT INTO runs (id, workspace_id, started_at, status, \
             operation) VALUES ('as-role', '{ws}', now(), 'succeeded', 'apply')"
        ))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(provenance_row(&b, "as-role").await["db_user"], user);
        assert_ne!(user, role);
        t.drop().await;
    }

    /// Every row of every oxid table (but `schema_migrations`) as JSON, sorted per table.
    async fn pg_rows(pool: &sqlx::PgPool, schema: &str) -> Vec<(String, serde_json::Value)> {
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT table_name::text FROM information_schema.tables
             WHERE table_schema = $1 AND table_type = 'BASE TABLE'
               AND table_name <> 'schema_migrations' ORDER BY 1",
        )
        .bind(schema)
        .fetch_all(pool)
        .await
        .unwrap();
        let mut out = vec![];
        for table in tables {
            let sql =
                format!("SELECT to_jsonb(r) FROM {schema}.{table} r ORDER BY to_jsonb(r)::text");
            let rows: Vec<serde_json::Value> =
                sqlx::query_scalar(&sql).fetch_all(pool).await.unwrap();
            out.extend(rows.into_iter().map(|r| (table.clone(), r)));
        }
        out
    }

    /// Migration 10 upgrades a schema written by 0.7/0.8 (schema 9) in place: no existing value
    /// changes, old runs read NULL in the new columns (`db_user` too, not the migrating login),
    /// query views made by `setup-query-role` before the upgrade gain the columns and keep the
    /// role's grants, a second initialize is a no-op, and new runs get `db_user`.
    #[tokio::test]
    async fn pg_upgrades_v9_to_v10() {
        let t = pg_or_skip!();
        drop(PostgresBackend::connect(&t.url, &t.name).await.unwrap());
        let pool = t.raw().await;
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        // One transaction, as the runner's (migration 4's temporary table drops on commit).
        let mut tx = pool.begin().await.unwrap();
        let v9 = &postgres_schema::PG_MIGRATIONS[..9];
        assert_eq!(v9.last().unwrap().0, 9);
        for (version, stmts) in v9 {
            for sql in *stmts {
                for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                    sqlx::query(stmt).execute(&mut *tx).await.unwrap();
                }
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, now())")
                .bind(version)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
                 VALUES ('w1', 'default', now(), now(), 'l', 5);
             INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
                 attributes_json, created_at, updated_at, version, skip_destroy)
             VALUES ('r1', 'w1', 'aws_vpc', 'main', 'aws_vpc.main', 'created', '{\"id\":\"vpc-1\"}',
                 now(), now(), 3, true);
             INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation,
                 resources_planned, resources_succeeded, resources_failed, holder, agent_id, error_code)
             VALUES ('run1', 'w1', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z', 'succeeded',
                 'apply', 1, 1, 0, 'alice@h pid=1 host=h id=x', 'agent-a', NULL),
                    ('run2', 'w1', '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z', 'refused',
                 'apply', 0, 0, 0, 'bob@h pid=2 host=h id=y', NULL, 'lock_held');
             INSERT INTO resource_history (id, workspace_id, address, action, attributes_json,
                 run_id, captured_at, stored_masked)
             VALUES ('h1', 'w1', 'aws_vpc.main', 'create', '{\"id\":\"vpc-1\"}', 'run1', now(), 1);
             INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value,
                 sensitive)
             VALUES ('o1', 'w1', '', 'vpc', '\"vpc-1\"', false);
             INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by,
                 lock_id, operation)
             VALUES ('aws_vpc.main', 'w1', now(), 'alice@h pid=1 host=h id=x', 'l1', 'apply')",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        // The query role and its views, made at schema 9.
        let role = format!("oxid_qr_{}", uuid::Uuid::new_v4().simple());
        let b = PostgresBackend::connect(&t.url, &t.name)
            .await
            .unwrap()
            .with_query_role(&role)
            .unwrap();
        b.setup_query_role(None).await.unwrap();
        t.roles.lock().unwrap().push(role);
        assert!(b.query_raw("SELECT invocation_id FROM runs").await.is_err());
        let before = pg_rows(&pool, &t.name).await;
        assert_eq!(before.len(), 7, "{before:?}");

        b.initialize().await.unwrap();
        b.initialize().await.unwrap(); // idempotent
        t.backend().await; // and from a second connection
        let mut after = pg_rows(&pool, &t.name).await;
        for (table, row) in &mut after {
            let row = row.as_object_mut().unwrap();
            if table == "runs" {
                for c in PROVENANCE_COLUMNS {
                    assert!(row.remove(c).unwrap().is_null(), "{c}");
                }
            }
            for (_, c) in V11_COLUMNS.iter().filter(|(t, _)| t == table) {
                let v = row.remove(*c).unwrap();
                assert!(v.is_null() || v == json!(false), "{c}");
            }
            for (_, c) in V13_COLUMNS.iter().filter(|(t, _)| t == table) {
                let v = row.remove(*c).unwrap();
                assert!(v.is_null() || *c == "db_role", "{c}");
            }
        }
        assert_eq!(after, before, "data changed");
        let columns: Vec<(String, String)> = sqlx::query_as(
            "SELECT column_name::text, data_type::text FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = 'runs' ORDER BY ordinal_position",
        )
        .bind(&t.name)
        .fetch_all(&pool)
        .await
        .unwrap();
        let columns: Vec<(String, String)> = (columns.into_iter())
            .filter(|(n, _)| !V11_COLUMNS.contains(&("runs", n.as_str())))
            .collect();
        let new = &columns[columns.len() - PROVENANCE_COLUMNS.len()..];
        let names: Vec<&str> = new.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, PROVENANCE_COLUMNS, "columns only appended");
        for (name, ty) in new {
            let json = name == "provenance_json" || name == "cloud_identities";
            assert_eq!(ty, if json { "jsonb" } else { "text" }, "{name}");
        }
        let v: i64 = sqlx::query_scalar("SELECT MAX(version)::int8 FROM schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(v, oxid::state::migration::LATEST_VERSION);

        // Through the views made before the upgrade: old rows NULL, a new run's `db_user` is
        // the login that wrote it.
        let rows = b
            .query_raw(&format!(
                "SELECT id, {} FROM runs ORDER BY id",
                PROVENANCE_COLUMNS.join(", ")
            ))
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        for row in &rows {
            for c in PROVENANCE_COLUMNS {
                assert!(row[c].is_null(), "{c}: {row}");
            }
        }
        let listed = b.list_runs("w1", 10).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].agent_id.as_deref(), Some("agent-a"));
        let id = b
            .start_run("w1", "apply", 1, &prov("me", None))
            .await
            .unwrap();
        assert_eq!(
            provenance_row(&b, &id).await["db_user"],
            session_user(&pool).await
        );
        pool.close().await;
        t.drop().await;
    }

    /// The schema of the query views; before setup-query-role, a refusal naming it.
    #[tokio::test]
    async fn pg_query_schema() {
        let t = pg_or_skip!();
        let e = t.backend().await.query_schema().await.unwrap_err();
        assert!(format!("{e:#}").contains("setup-query-role"), "{e:#}");
        check_query_schema(&t.query_backend().await).await;
        t.drop().await;
    }

    /// Query views an earlier 0.11 made again (its `setup-query-role`: the same redaction
    /// version, an older body) are made again by the next writer that opens the state, and
    /// the query role keeps reading them.
    #[tokio::test]
    async fn pg_writer_remakes_query_views_an_earlier_oxid_made() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        let raw = t.raw().await;
        let views = format!("{}_redacted", t.name);
        let body = || {
            sqlx::query_scalar::<_, String>(
                "SELECT prosrc FROM pg_proc WHERE pronamespace = to_regnamespace($1)
                 AND proname = 'oxid_redact'",
            )
            .bind(&views)
            .fetch_one(&raw)
        };
        let now = body().await.unwrap();
        assert!(now.contains("oxid query redaction body 4"), "{now}");
        let old = now.replace("oxid query redaction body 4", "an earlier body");
        sqlx::raw_sql(&format!(
            "CREATE OR REPLACE FUNCTION {views}.oxid_redact(attrs jsonb, marks jsonb, \
             source jsonb, source_marks jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE \
             SET search_path = pg_catalog, pg_temp AS $f${old}$f$"
        ))
        .execute(&raw)
        .await
        .unwrap();
        b.initialize().await.unwrap();
        let again = body().await.unwrap();
        assert!(again.contains("oxid query redaction body 4"), "{again}");
        b.query_raw("SELECT attributes_json FROM resources")
            .await
            .unwrap();
        t.drop().await;
    }

    /// Migration 8 adds its columns to query views made before it, keeping the role's grants.
    #[tokio::test]
    async fn pg_v8_rebuilds_the_query_views() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        let raw = t.raw().await;
        // Back to migration 7, with views made from its columns.
        let undo = format!(
            "ALTER TABLE {s}.runs DROP COLUMN agent_id CASCADE, DROP COLUMN error_code CASCADE; \
             ALTER TABLE {s}.resource_history DROP COLUMN stored_masked CASCADE; \
             ALTER TABLE {s}.resources DROP COLUMN skip_destroy CASCADE; \
             DELETE FROM {s}.schema_migrations WHERE version >= 8",
            s = t.name
        );
        sqlx::raw_sql(&undo).execute(&raw).await.unwrap();
        b.setup_query_role(None).await.unwrap();
        assert!(b.query_raw("SELECT agent_id FROM runs").await.is_err());
        assert!(b
            .query_raw("SELECT skip_destroy FROM resources")
            .await
            .is_err());
        b.initialize().await.unwrap();
        // Migration 9 adds `skip_destroy` to the resources view.
        b.query_raw("SELECT skip_destroy FROM resources")
            .await
            .unwrap();
        let ws = b.get_workspace("default").await.unwrap();
        let ws = match ws {
            Some(w) => w.id,
            None => b.create_workspace("default").await.unwrap(),
        };
        // A run of this version: its history rows of a resource not in state show as stored.
        let run = RunProvenance {
            oxid_version: Some(env!("CARGO_PKG_VERSION").into()),
            ..prov("me", Some("agent-a"))
        };
        let run = b.start_run(&ws, "apply", 0, &run).await.unwrap();
        let rows = b.query_raw("SELECT agent_id FROM runs").await.unwrap();
        assert_eq!(rows[0]["agent_id"], "agent-a");
        b.acquire_locks(&ws, &s(&["a.b"]), H, 60).await.unwrap();
        b.record_resource_history(
            &ws,
            "a.b",
            "create",
            Some(r#"{"id":"x","t":"shown"}"#),
            Some(&run),
            H,
        )
        .await
        .unwrap();
        let rows = b
            .query_raw("SELECT attributes_json, stored_masked FROM resource_history")
            .await
            .unwrap();
        assert_eq!(rows[0]["attributes_json"]["t"], "shown");
        assert_eq!(rows[0]["stored_masked"], 1);
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_run_results() {
        let t = pg_or_skip!();
        check_run_results(&t.query_backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_commit_batch() {
        let t = pg_or_skip!();
        check_commit_batch(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_replace_provider() {
        let t = pg_or_skip!();
        let b = t.backend().await;
        check_replace_provider(&b, "ws").await;
        check_replace_provider_short_rows(&b).await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_migrate() {
        let t = pg_or_skip!();
        let pool = create_v2_pg(&t).await;
        let b = PostgresBackend::connect(&t.url, &t.name).await.unwrap();
        let version = async || -> i64 {
            sqlx::query_scalar("SELECT MAX(version)::int8 FROM schema_migrations")
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        check_migrate(&b, version, 2).await;
        pool.close().await;
        // A new schema: every version pending, and a dry run creates no table.
        let fresh = TestSchema::new().unwrap();
        let b = PostgresBackend::connect(&fresh.url, &fresh.name)
            .await
            .unwrap();
        let all: Vec<i64> = oxid::state::migration::known_versions();
        assert_eq!(b.migrate(true).await.unwrap(), all);
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::int8 FROM information_schema.tables WHERE table_schema = $1",
        )
        .bind(&fresh.name)
        .fetch_one(&fresh.raw().await)
        .await
        .unwrap();
        assert_eq!(tables, 0);
        assert_eq!(b.migrate(false).await.unwrap(), all);
        fresh.drop().await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_commit_fence() {
        let t = pg_or_skip!();
        check_commit_fence(&t.backend().await, &t.backend().await, "ws").await;
        t.drop().await;
    }

    /// A run's commit races an unlock-and-take-over of its lock: never may both the takeover
    /// and the commit succeed (the fence holds the lock row until its commit).
    #[tokio::test]
    async fn pg_commit_fence_race() {
        use oxid::state::models::{ChangeCommit, JournalClear, RowWrite};
        let t = pg_or_skip!();
        let (a, b) = (t.backend().await, t.backend().await);
        let ws = a.create_workspace("ws").await.unwrap();
        for round in 0..50 {
            let address = format!("x{round}");
            a.acquire_locks(&ws, std::slice::from_ref(&address), "A", 600)
                .await
                .unwrap();
            let r = ResourceState::new(&ws, "t", &address, &address);
            let change = ChangeCommit {
                workspace_id: &ws,
                address: &address,
                run_id: None,
                write: RowWrite::Upsert(&r, None),
                history_action: "create",
                history_attributes: None,
                clears: JournalClear::Nothing,
                journal: None,
            };
            let takeover = async {
                b.force_unlock(&address, &ws).await.unwrap();
                b.acquire_locks(&ws, std::slice::from_ref(&address), "B", 600)
                    .await
                    .unwrap();
                // What B sees once it holds the lock: A's row only if A committed first.
                b.get_resource(&ws, &address).await.unwrap().is_some()
            };
            let (committed, seen) = tokio::join!(a.commit_change(&change, "A"), takeover);
            // A's commit either landed before the takeover (B sees it) or was refused.
            assert_eq!(committed.is_ok(), seen, "round {round}: {committed:?}");
        }
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_tfstate_addresses() {
        let t = pg_or_skip!();
        check_tfstate_addresses(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_tfstate_refusals() {
        let t = pg_or_skip!();
        check_tfstate_refusals(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_v4_rewrites_imported_addresses() {
        let t = pg_or_skip!();
        drop(PostgresBackend::connect(&t.url, &t.name).await.unwrap());
        let pool = t.raw().await;
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        for (version, stmts) in &postgres_schema::PG_MIGRATIONS[..3] {
            for sql in *stmts {
                for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                    sqlx::query(stmt).execute(&pool).await.unwrap();
                }
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, now())")
                .bind(version)
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::raw_sql(&PRE_V4_ROWS.replace("'t'", "now()"))
            .execute(&pool)
            .await
            .unwrap();

        let b = t.backend().await;
        assert_eq!(addresses(&b, "w1").await, V4_ADDRESSES);
        let one = |sql: &'static str| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, String>(sql)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };
        assert_eq!(
            one("SELECT address FROM resource_history").await,
            "null_resource.x[\"a\"]"
        );
        assert_eq!(
            one("SELECT resource_address FROM resource_locks").await,
            "null_resource.x[\"a\"]"
        );
        assert_eq!(
            one("SELECT string_agg(action, ',' ORDER BY resource_address) FROM run_resources")
                .await,
            V5_RUN_ACTIONS
        );
        assert_eq!(
            one("SELECT MAX(version)::text FROM schema_migrations").await,
            oxid::state::migration::LATEST_VERSION.to_string()
        );
        pool.close().await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_v6_rewrites_imported_marks() {
        let t = pg_or_skip!();
        drop(PostgresBackend::connect(&t.url, &t.name).await.unwrap());
        let pool = t.raw().await;
        sqlx::query(
            "CREATE TABLE schema_migrations (version BIGINT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        // In one transaction, as oxid runs them (migration 4's temp table drops on commit).
        let mut tx = pool.begin().await.unwrap();
        for (version, stmts) in &postgres_schema::PG_MIGRATIONS[..5] {
            for sql in *stmts {
                for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                    sqlx::query(stmt).execute(&mut *tx).await.unwrap();
                }
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, now())")
                .bind(version)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
        sqlx::raw_sql(&PRE_V6_ROWS.replace("'t'", "now()"))
            .execute(&pool)
            .await
            .unwrap();

        let b = t.backend().await;
        check_v6_marks(&b).await;
        let v: String = sqlx::query_scalar("SELECT MAX(version)::text FROM schema_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(v, oxid::state::migration::LATEST_VERSION.to_string());

        // A cty path left in a row (written by another tool) is still read as a mark.
        sqlx::query(
            "UPDATE resources SET sensitive_attrs = '[[{\"type\":\"get_attr\",\"value\":\"result\"}]]'
             WHERE address = 'random_password.p'",
        )
        .execute(&pool)
        .await
        .unwrap();
        let r = b.get_resource("w1", "random_password.p").await.unwrap();
        assert_eq!(r.unwrap().sensitive_attrs, s(&["result"]));
        pool.close().await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_locks() {
        let t = pg_or_skip!();
        check_locks(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_lock_renewal() {
        let t = pg_or_skip!();
        check_lock_renewal(&t.backend().await, "ws").await;
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_query_decodes_every_column_type() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        let rows = b
            .query_raw(
                "SELECT 1.5::float8 AS f8, 2.25::float4 AS f4, 12345678.0125::numeric AS num,
                        -0.05::numeric AS neg, 1000000::numeric AS whole, 0::numeric AS zero,
                        'NaN'::numeric AS nan, '\\x00ff10'::bytea AS b, 7::int2 AS i2,
                        '2024-01-02 03:04:05'::timestamp AS ts, NULL::numeric AS n, 'x'::text AS t",
            )
            .await
            .unwrap();
        assert_eq!(
            rows[0],
            serde_json::json!({
                "f8": 1.5, "f4": 2.25, "num": 12345678.0125, "neg": -0.05, "whole": 1000000,
                "zero": 0, "nan": "NaN", "b": "00ff10", "i2": 7, "ts": "2024-01-02 03:04:05",
                "n": null, "t": "x"
            })
        );
        // A type oxid cannot show is an error naming the column, not a null.
        let e = b
            .query_raw("SELECT '1 day'::interval AS d")
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("column \"d\""), "{e:#}");
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_query_read_only() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        check_query_read_only(&b, "ws").await;
        // Data-modifying CTE is blocked by the read-only transaction.
        assert!(b
            .query_raw("WITH d AS (DELETE FROM resources RETURNING 1) SELECT * FROM d")
            .await
            .is_err());
        t.drop().await;
    }

    /// Sensitive-output tests set `OXID_STATE_ENCRYPTION_KEY` (process-wide) and may drop
    /// pgcrypto: one at a time.
    static SENSITIVE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn set_key(key: Option<&str>) {
        match key {
            Some(k) => std::env::set_var("OXID_STATE_ENCRYPTION_KEY", k),
            None => std::env::remove_var("OXID_STATE_ENCRYPTION_KEY"),
        }
    }

    /// pgcrypto must work whichever schema initialized first.
    #[tokio::test]
    async fn pg_sensitive_outputs_work_in_every_schema() {
        let a = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        set_key(Some("test-key-1"));
        let b = TestSchema::new().unwrap();
        for t in [&a, &b] {
            let be = t.backend().await;
            let ws = be.create_workspace("w").await.unwrap();
            be.lock_all(&ws).await;
            be.set_output(&ws, "", "pw", "\"hunter2\"", true, H)
                .await
                .unwrap();
            let got = be.get_output(&ws, "", "pw").await.unwrap().unwrap();
            assert_eq!(got.output_value, "\"hunter2\"");
            assert!(got.sensitive);
            assert_eq!(be.list_outputs(&ws, None).await.unwrap().len(), 1);
            // Stored encrypted, not in clear text.
            let raw: String =
                sqlx::query_scalar("SELECT output_value FROM resource_outputs LIMIT 1")
                    .fetch_one(&t.raw().await)
                    .await
                    .unwrap();
            assert!(!raw.contains("hunter2"));
        }
        a.drop().await;
        b.drop().await;
    }

    /// The key is `OXID_STATE_ENCRYPTION_KEY`, not derived from the database URL; values the
    /// URL-derived key encrypted still read and are re-encrypted (AES-256) when next written;
    /// without a key nothing sensitive is stored.
    #[tokio::test]
    async fn pg_sensitive_outputs_use_the_configured_key() {
        use sha2::Digest;
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        let raw = t.raw().await;
        let stored = || async {
            sqlx::query_scalar::<_, String>(
                "SELECT output_value FROM resource_outputs WHERE output_name = 'pw'",
            )
            .fetch_optional(&t.raw().await)
            .await
            .unwrap()
        };

        set_key(None);
        let be = t.backend().await;
        let ws = be.create_workspace("w").await.unwrap();
        be.lock_all(&ws).await;
        let e = be
            .set_output(&ws, "", "pw", "\"hunter2\"", true, H)
            .await
            .unwrap_err();
        assert!(
            format!("{e:#}").contains("OXID_STATE_ENCRYPTION_KEY"),
            "{e:#}"
        );
        assert_eq!(stored().await, None, "nothing stored without a key");
        be.set_output(&ws, "", "plain", "1", false, H)
            .await
            .unwrap();

        // Written by earlier versions: pgcrypto defaults, key = SHA-256 of OXID_DATABASE_URL.
        let legacy = hex::encode(sha2::Sha256::digest(
            std::env::var("OXID_DATABASE_URL").unwrap_or_default(),
        ));
        sqlx::query(
            "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive)
             VALUES ('o1', $1, '', 'pw', encode(public.pgp_sym_encrypt('\"old\"', $2), 'base64'), true)",
        )
        .bind(&ws)
        .bind(&legacy)
        .execute(&raw)
        .await
        .unwrap();

        set_key(Some("the-real-key"));
        let be = t.backend().await;
        assert_eq!(
            be.get_output(&ws, "", "pw")
                .await
                .unwrap()
                .unwrap()
                .output_value,
            "\"old\""
        );
        be.set_output(&ws, "", "pw", "\"new\"", true, H)
            .await
            .unwrap();
        let ciphertext = stored().await.unwrap();
        let with = |key: &str| {
            sqlx::query_scalar::<_, String>(
                "SELECT public.pgp_sym_decrypt(decode($1, 'base64'), $2)",
            )
            .bind(ciphertext.clone())
            .bind(key.to_string())
            .fetch_one(&raw)
        };
        assert_eq!(with("the-real-key").await.unwrap(), "\"new\"");
        assert!(
            with(&legacy).await.is_err(),
            "still readable with the URL key"
        );
        // OpenPGP symmetric-key session packet: [tag, length, version 4, cipher]; 9 = AES-256
        let bytes = sqlx::query_scalar::<_, Vec<u8>>("SELECT decode($1, 'base64')")
            .bind(&ciphertext)
            .fetch_one(&raw)
            .await
            .unwrap();
        assert_eq!((bytes[2], bytes[3]), (4, 9), "{bytes:?}");

        // A different key cannot read it.
        set_key(Some("another-key"));
        let be = t.backend().await;
        let e = be.get_output(&ws, "", "pw").await.unwrap_err();
        assert!(format!("{e:#}").contains("cannot decrypt"), "{e:#}");
        set_key(None);
        raw.close().await;
        t.drop().await;
    }

    /// Without pgcrypto a sensitive value is an error, never its ciphertext.
    #[tokio::test]
    #[ignore = "drops the database-wide pgcrypto extension: run only against a disposable database"]
    async fn pg_sensitive_outputs_without_pgcrypto_fail() {
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        set_key(Some("k"));
        let be = t.backend().await;
        let ws = be.create_workspace("w").await.unwrap();
        be.lock_all(&ws).await;
        be.set_output(&ws, "", "pw", "\"hunter2\"", true, H)
            .await
            .unwrap();
        let admin = sqlx::PgPool::connect(&t.url).await.unwrap();
        sqlx::query("DROP EXTENSION pgcrypto")
            .execute(&admin)
            .await
            .unwrap();
        let got = be.get_output(&ws, "", "pw").await;
        let listed = be.list_outputs(&ws, None).await;
        sqlx::query("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public")
            .execute(&admin)
            .await
            .unwrap();
        set_key(None);
        assert!(got.is_err(), "{got:?}");
        // Listed without its value; `oxid output` fails if it is asked for.
        let listed = listed.unwrap();
        assert!(listed[0].decrypt_error.is_some() && listed[0].output_value.is_empty());
        admin.close().await;
        t.drop().await;
    }

    /// initialize leaves pgcrypto where it is: it is shared by the whole database.
    // shortcut: only checks the schema it is in now; proving that one installed elsewhere is
    // not moved needs moving the database-wide extension, which these tests never do.
    #[tokio::test]
    async fn pg_pgcrypto_stays_where_it_is() {
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        let admin = sqlx::PgPool::connect(&t.url).await.unwrap();
        let schema = || {
            sqlx::query_scalar::<_, String>(
                "SELECT n.nspname::text FROM pg_extension e
                 JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'pgcrypto'",
            )
            .fetch_optional(&admin)
        };
        let before = schema().await.unwrap();
        t.backend().await;
        assert_eq!(schema().await.unwrap(), before.or(Some("public".into())));
        admin.close().await;
        t.drop().await;
    }

    /// A wrong key fails only the sensitive values it cannot decrypt: the other outputs
    /// still list.
    #[tokio::test]
    async fn pg_wrong_key_keeps_plain_outputs_readable() {
        let t = pg_or_skip!();
        let _one = SENSITIVE.lock().await;
        set_key(Some("right-key"));
        let be = t.backend().await;
        let ws = be.create_workspace("w").await.unwrap();
        be.lock_all(&ws).await;
        be.set_output(&ws, "", "pw", "\"hunter2\"", true, H)
            .await
            .unwrap();
        be.set_output(&ws, "", "plain", "1", false, H)
            .await
            .unwrap();
        set_key(Some("wrong-key"));
        let be = t.backend().await;
        let listed = be.list_outputs(&ws, None).await;
        let got = be.get_output(&ws, "", "pw").await;
        set_key(None);
        let listed = listed.unwrap();
        let value = |name: &str| {
            listed
                .iter()
                .find(|o| o.output_name == name)
                .map(|o| o.output_value.clone())
        };
        assert_eq!(value("plain").as_deref(), Some("1"));
        assert_ne!(value("pw").as_deref(), Some("\"hunter2\""));
        assert!(format!("{:#}", got.unwrap_err()).contains("cannot decrypt"));
        t.drop().await;
    }

    /// Server-side admin functions are refused by name, whatever the role may do.
    #[tokio::test]
    async fn pg_query_refuses_admin_functions() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        for sql in [
            "SELECT pg_reload_conf()",
            "SELECT pg_terminate_backend(0)",
            "SELECT pg_cancel_backend(0)",
            "SELECT pg_create_physical_replication_slot('oxid_test_slot')",
            "SELECT * FROM pg_create_logical_replication_slot('s', 'test_decoding')",
            "SELECT pg_drop_replication_slot('oxid_test_slot')",
            "SELECT pg_stat_reset()",
            "SELECT pg_stat_reset_shared('bgwriter')",
            "SELECT pg_signal_backend(0, 15)",
            "SELECT U&\"set\\0063onfig\"('role', 'x', true)",
            "SELECT pg_ls_dir('.')",
            "SELECT pg_read_file('postgresql.conf')",
            "SELECT \"set_config\"('role', 'x', true)",
            "SELECT PG_CATALOG.PG_SLEEP(0)",
            "SELECT lo_import('/etc/hosts')",
            "SELECT query_to_xml('select 1', true, false, '')",
        ] {
            let e = b.query_raw(sql).await.expect_err(sql);
            // Refused by name, before the server sees it.
            assert!(format!("{e:#}").contains("not allowed"), "{sql}: {e:#}");
        }
        assert_eq!(b.query_raw("SELECT 1 AS one").await.unwrap().len(), 1);
        t.drop().await;
    }

    /// Queries have a statement timeout: 30s, or `OXID_QUERY_TIMEOUT`.
    #[tokio::test]
    async fn pg_query_has_a_statement_timeout() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        let sql = "SELECT current_setting('statement_timeout') AS t";
        // Set per backend, not through the (process-wide) environment: other query tests run
        // in parallel.
        if std::env::var("OXID_QUERY_TIMEOUT").is_err() {
            assert_eq!(b.query_raw(sql).await.unwrap()[0]["t"], "30s");
        }
        let b = b.with_query_timeout("2min");
        assert_eq!(b.query_raw(sql).await.unwrap()[0]["t"], "2min");
        let b = b.with_query_timeout("soon");
        let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
        assert!(format!("{e:#}").contains("OXID_QUERY_TIMEOUT"), "{e:#}");
        t.drop().await;
    }

    /// With the reader role set up, queries run as it: oxid's tables only.
    #[tokio::test]
    async fn pg_query_runs_as_reader_role() {
        let t = pg_or_skip!();
        let role = format!("oxid_qr_{}", uuid::Uuid::new_v4().simple());
        let b = t.backend().await.with_query_role(&role).unwrap();
        let ws = b.create_workspace("w").await.unwrap();
        b.lock_all(&ws).await;
        b.upsert(&ResourceState::new(&ws, "t", "n", "t.n"))
            .await
            .unwrap();
        let who = |rows: Vec<serde_json::Value>| rows[0]["u"].as_str().unwrap().to_string();
        // Without the role, queries are refused: oxid's own user reads other schemas and
        // the server catalogs.
        let e = b.query_raw("SELECT current_user AS u").await.unwrap_err();
        assert!(format!("{e:#}").contains("setup-query-role"), "{e:#}");

        b.setup_query_role(None).await.unwrap();
        b.setup_query_role(None).await.unwrap(); // idempotent
        assert_eq!(
            who(b.query_raw("SELECT current_user AS u").await.unwrap()),
            role
        );
        assert_eq!(
            b.query_raw("SELECT address FROM resources")
                .await
                .unwrap()
                .len(),
            1
        );
        // Superuser-only catalogs and functions are out of reach.
        for sql in [
            "SELECT rolpassword FROM pg_authid",
            "SELECT pg_current_logfile()",
        ] {
            assert!(b.query_raw(sql).await.is_err(), "should reject: {sql}");
        }

        // The SQL-running functions used to switch back to oxid's user are refused.
        let escape = "SELECT count(*) AS u FROM ts_stat(concat('select to_tsvector(set', '_config(''role'', session_user, true))'))";
        assert!(b.query_raw(escape).await.is_err());

        let pool = t.raw().await;
        for sql in [format!("DROP OWNED BY {role}"), format!("DROP ROLE {role}")] {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
        t.drop().await;
    }

    /// `OXID_QUERY_DATABASE_URL` logging in as oxid's own user (the state owner) is refused:
    /// it would run queries with everything that user may do.
    #[tokio::test]
    async fn pg_query_url_must_not_be_the_state_owner() {
        let t = pg_or_skip!();
        let b = t.backend().await.with_query_url(&t.url);
        let e = b.query_raw("SELECT 1 AS one").await.unwrap_err();
        assert!(
            format!("{e:#}").contains("OXID_QUERY_DATABASE_URL"),
            "{e:#}"
        );
        t.drop().await;
    }

    /// With its own login the query role is the session user: there is no oxid user to
    /// switch back to.
    #[tokio::test]
    async fn pg_query_runs_under_its_own_login() {
        let t = pg_or_skip!();
        let b = t.backend().await;
        // Per database and schema, folded to lowercase as PostgreSQL folds unquoted names.
        assert_eq!(b.query_role(), format!("oxid_query_oxid_{}", t.name));
        assert_eq!(
            oxid::state::postgres::query_role_name("My-DB", "MySchema"),
            "oxid_query_my_db_myschema"
        );
        let role = format!("oxid_ql_{}", uuid::Uuid::new_v4().simple());
        let b = b.with_query_role(&role).unwrap();
        b.setup_query_role(Some("p'w")).await.unwrap();
        let (_, host) = t.url.split_once('@').unwrap();
        let b = b.with_query_url(&format!("postgres://{role}:p%27w@{host}"));
        let ws = b.create_workspace("w").await.unwrap();
        b.lock_all(&ws).await;
        b.upsert(&ResourceState::new(&ws, "t", "n", "t.n"))
            .await
            .unwrap();
        let rows = b
            .query_raw("SELECT current_user::text AS c, session_user::text AS s, count(*) AS n FROM resources")
            .await
            .unwrap();
        assert_eq!(rows[0]["c"], role.as_str());
        assert_eq!(rows[0]["s"], role.as_str());
        assert!(b
            .query_raw("SELECT rolpassword FROM pg_authid")
            .await
            .is_err());

        let pool = t.raw().await;
        for sql in [format!("DROP OWNED BY {role}"), format!("DROP ROLE {role}")] {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
        t.drop().await;
    }

    /// #103: the query role's own login is limited by role settings a plain SQL client gets
    /// too (statement and idle timeouts, read-only sessions, a connection limit), and
    /// `oxid query` runs with that login alone; oxid's own login is refused there.
    #[tokio::test]
    async fn pg_query_role_login_is_limited_and_used_alone() {
        use sqlx::Connection;
        let t = pg_or_skip!();
        let role = format!("oxid_ql_{}", uuid::Uuid::new_v4().simple());
        let b = t.backend().await.with_query_role(&role).unwrap();
        let ws = b.create_workspace("w").await.unwrap();
        b.upsert(&ResourceState::new(&ws, "t", "n", "t.n"))
            .await
            .unwrap();
        b.setup_query_role(Some("pw")).await.unwrap();
        let (_, host) = t.url.split_once('@').unwrap();
        let login = format!("postgres://{role}:pw@{host}");
        let mut c = sqlx::PgConnection::connect(&login).await.unwrap();
        for (name, want) in [
            ("statement_timeout", "30s"),
            ("idle_in_transaction_session_timeout", "30s"),
            ("default_transaction_read_only", "on"),
        ] {
            let got: String = sqlx::query_scalar(&format!("SHOW {name}"))
                .fetch_one(&mut c)
                .await
                .unwrap();
            assert_eq!(got, want, "{name}");
        }
        let limit: i32 = sqlx::query_scalar("SELECT rolconnlimit FROM pg_roles WHERE rolname = $1")
            .bind(&role)
            .fetch_one(&mut c)
            .await
            .unwrap();
        assert_eq!(limit, 10);
        let _ = c.close().await;
        let (_, rows) = oxid::state::postgres::query_alone(
            &login,
            &t.name,
            "SELECT count(*) AS n, current_user::text AS u FROM resources",
        )
        .await
        .unwrap();
        assert_eq!(rows[0]["n"], 1);
        assert_eq!(rows[0]["u"], role.as_str());
        let e = oxid::state::postgres::query_alone(&t.url, &t.name, "SELECT 1 AS one")
            .await
            .unwrap_err();
        assert!(format!("{e:#}").contains("owns oxid's tables"), "{e:#}");

        let pool = t.raw().await;
        for sql in [format!("DROP OWNED BY {role}"), format!("DROP ROLE {role}")] {
            sqlx::query(&sql).execute(&pool).await.unwrap();
        }
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_query_session_state_does_not_leak() {
        let t = pg_or_skip!();
        let b = t.query_backend().await;
        let ws = b.create_workspace("leak").await.unwrap();
        // Run on every pooled connection's worth of attempts.
        for _ in 0..12 {
            b.query_raw(&format!("SELECT pg_advisory_lock(hashtext('{ws}'))"))
                .await
                .unwrap();
        }
        let got = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            b.acquire_locks(&ws, &s(&["a"]), "h", 60),
        )
        .await
        .expect("acquire_locks blocked by a leaked advisory lock");
        got.unwrap();
        t.drop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pg_concurrent_lock_race() {
        let t = pg_or_skip!();
        let b = Arc::new(t.backend().await);
        let ws = b.create_workspace("race").await.unwrap();

        for round in 0..20 {
            // Overlapping sets: exactly one of the racers wins.
            let sets = [
                s(&["a", "b", "c"]),
                s(&["c", "d"]),
                s(&["e", "a"]),
                s(&[WORKSPACE_LOCK_ADDRESS]),
            ];
            let handles: Vec<_> = sets
                .into_iter()
                .enumerate()
                .map(|(i, set)| {
                    let (b, ws) = (b.clone(), ws.clone());
                    tokio::spawn(
                        async move { b.acquire_locks(&ws, &set, &format!("h{i}"), 60).await },
                    )
                })
                .collect();
            let mut winners = vec![];
            for h in handles {
                match h.await.unwrap() {
                    Ok(locks) => winners.push(locks),
                    Err(e) => assert!(matches!(state_err(&e), StateError::LockHeld { .. })),
                }
            }
            // a/b/c conflicts with c/d and e/a; the workspace lock conflicts with all.
            // c/d and e/a are disjoint, so 1 or 2 winners, never conflicting ones.
            assert!(!winners.is_empty(), "round {round}: nobody won");
            let held: Vec<&str> = winners
                .iter()
                .flatten()
                .map(|l| l.resource_address.as_str())
                .collect();
            let mut dedup = held.clone();
            dedup.sort();
            dedup.dedup();
            assert_eq!(
                dedup.len(),
                held.len(),
                "round {round}: double-held {held:?}"
            );
            if held.contains(&WORKSPACE_LOCK_ADDRESS) {
                assert_eq!(held.len(), 1);
            }
            let ids: Vec<String> = winners
                .iter()
                .flatten()
                .map(|l| l.lock_id.clone())
                .collect();
            b.release_locks(&ids).await.unwrap();
        }

        // Same set raced by many tasks: exactly one wins.
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let (b, ws) = (b.clone(), ws.clone());
                tokio::spawn(async move {
                    b.acquire_locks(&ws, &s(&["x", "y"]), &format!("h{i}"), 60)
                        .await
                })
            })
            .collect();
        let mut wins = 0;
        for h in handles {
            wins += h.await.unwrap().is_ok() as usize;
        }
        assert_eq!(wins, 1);

        // Disjoint sets both win.
        let (p, q) = (s(&["p"]), s(&["q"]));
        let (r1, r2) = tokio::join!(
            b.acquire_locks(&ws, &p, "h1", 60),
            b.acquire_locks(&ws, &q, "h2", 60)
        );
        assert!(r1.is_ok() && r2.is_ok());
        t.drop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pg_concurrent_checked_writes() {
        let t = pg_or_skip!();
        let b = Arc::new(t.backend().await);
        let ws = b.create_workspace("cw").await.unwrap();
        b.lock_all(&ws).await;
        let r = ResourceState::new(&ws, "t", "n", "t.n");
        b.upsert_resource_checked(&r, None, H).await.unwrap();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let (b, r) = (b.clone(), r.clone());
                tokio::spawn(async move { b.upsert_resource_checked(&r, Some(1), H).await })
            })
            .collect();
        let mut wins = 0;
        for h in handles {
            wins += h.await.unwrap().is_ok() as usize;
        }
        assert_eq!(wins, 1);
        t.drop().await;
    }

    #[tokio::test]
    async fn pg_upgrades_v044_in_place() {
        let t = pg_or_skip!();
        // Create the schema, then replay v0.4.4's initialize() verbatim.
        drop(PostgresBackend::connect(&t.url, &t.name).await.unwrap());
        let pool = t.raw().await;
        for sql in [
            postgres_schema::PG_CREATE_TABLES_SQL,
            postgres_schema::PG_CREATE_INDEXES_SQL,
        ] {
            for stmt in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                sqlx::query(stmt).execute(&pool).await.unwrap();
            }
        }
        sqlx::raw_sql(
            "INSERT INTO schema_version (version, applied_at, description) VALUES (2, now(), 'x');
             INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w1', 'default', now(), now());
             INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
                 attributes_json, created_at, updated_at)
             VALUES ('r1', 'w1', 'aws_vpc', 'main', 'aws_vpc.main', 'created', '{\"id\":\"vpc-1\"}', now(), now())",
        )
        .execute(&pool)
        .await
        .unwrap();

        let b = t.backend().await;
        t.backend().await; // second initialize is a no-op
        let ws = b.get_workspace("default").await.unwrap().unwrap();
        assert_eq!(ws.lineage.len(), 36);
        let r = b.get_resource("w1", "aws_vpc.main").await.unwrap().unwrap();
        assert_eq!(r.attributes_json, r#"{"id":"vpc-1"}"#);
        assert_eq!(r.version, 0);
        b.acquire_locks("w1", &s(&["aws_vpc.main"]), H, 60)
            .await
            .unwrap();
        assert_eq!(b.upsert_resource_checked(&r, Some(0), H).await.unwrap(), 1);

        // A newer schema is refused, not "repaired".
        sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES (99, now())")
            .execute(&pool)
            .await
            .unwrap();
        let e = b.initialize().await.unwrap_err();
        assert!(matches!(
            state_err(&e),
            StateError::SchemaTooNew { found: 99, .. }
        ));
        pool.close().await;
        t.drop().await;
    }
}

/// Apply saves the plan's upgraded prior state for unchanged resources, but never over a
/// newer write or a resource another run has locked.
#[tokio::test]
async fn upgraded_states_are_saved_only_when_safe() {
    use oxid::executor::engine::{
        save_upgraded_states, PlanSummary, PlannedChange, ResourceAction,
    };
    let b = sqlite().await;
    let ws = b.create_workspace("u").await.unwrap();
    for a in ["t.a", "t.b", "t.c"] {
        let mut r = ResourceState::new(&ws, "t", a, a);
        r.schema_version = Some(0);
        b.upsert(&r).await.unwrap();
    }
    let change = |address: &str| PlannedChange {
        address: address.into(),
        action: ResourceAction::NoOp,
        resource_type: "t".into(),
        provider_source: "p".into(),
        planned_state: None,
        prior_state: Some(serde_json::json!({"id": address, "new": true})),
        user_config: None,
        requires_replace: vec![],
        planned_private: vec![],
        prior_private: b"pp".to_vec(),
        deposed: None,
        upgraded_schema_version: Some(2),
        schema_version: None,
        index: None,
        sensitive_attrs: vec![],
        new_sensitive: vec![],
        schema_sensitive: vec![],
        blocks: Default::default(),
        write_only: vec![],
        missing_marks: vec![],
        resave_marks: vec![],
        prior_version: Some(1),
        prior_fingerprint: None,
        moved_from: None,
        moved_object: None,
        create_before_destroy: false,
        forget_prior: false,
        save_skip_destroy: None,
        save_provider: None,
        action_reason: None,
        importing: None,
        refreshed: false,
        refreshed_gone: false,
        gone: None,
        drifted: None,
        ephemeral_paths: Vec::new(),
    };
    let plan = PlanSummary {
        changes: vec![change("t.a"), change("t.b"), change("t.c")],
        outputs: vec![],
        creates: 0,
        updates: 0,
        deletes: 0,
        replaces: 0,
        no_ops: 3,
        forgets: 0,
        variables: Default::default(),
        configuration: serde_json::Value::Null,
        plan_timestamp: None,
        targeted: false,
        files_read: Default::default(),
        expansion_values: Vec::new(),
        imports: 0,
        check_reads: 0,
        refresh_only: false,
        checks: Vec::new(),
        deprecations: Vec::new(),
        deposed: Vec::new(),
        ephemerals: Vec::new(),
    };
    let planned: std::collections::HashMap<String, i64> = [("t.a", 1), ("t.b", 1), ("t.c", 1)]
        .map(|(a, v)| (a.to_string(), v))
        .into();
    // t.b written after the plan; t.c locked by another run
    let r = b.get_resource(&ws, "t.b").await.unwrap().unwrap();
    b.upsert(&r).await.unwrap();
    b.acquire_locks(&ws, &s(&["t.c"]), "other", 60)
        .await
        .unwrap();

    save_upgraded_states(&b, &ws, &plan, &planned, None)
        .await
        .unwrap();
    let a = b.get_resource(&ws, "t.a").await.unwrap().unwrap();
    assert_eq!(a.attributes_json, r#"{"id":"t.a","new":true}"#);
    // Locked only for the write
    assert!(b.is_locked("t.a", &ws).await.unwrap().is_none());
    assert_eq!(
        (a.schema_version, a.private.as_slice()),
        (Some(2), &b"pp"[..])
    );
    for addr in ["t.b", "t.c"] {
        let r = b.get_resource(&ws, addr).await.unwrap().unwrap();
        assert_eq!(r.schema_version, Some(0), "{addr} must be left alone");
    }
}

/// The lock holder these tests write as: every state write is fenced by its holder's locks.
#[allow(dead_code)]
const H: &str = "test-writer";

/// Writes that set a test up: each under a lock `H` takes on the address for it (none when it
/// cannot, e.g. `H` holds the workspace's), at the row's current version.
#[allow(dead_code)]
#[async_trait::async_trait]
trait TestWrites {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()>;
    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()>;
    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()>;
    /// `H` takes the workspace's lock, with no expiry.
    async fn lock_all(&self, ws: &str);
}

#[async_trait::async_trait]
impl<T: oxid::state::backend::StateBackend + ?Sized> TestWrites for T {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&r.address);
        let lock = self
            .acquire_locks(&r.workspace_id, address, H, 60)
            .await
            .ok();
        let version = self.get_resource_versions(&r.workspace_id, address).await?;
        let done = (self.upsert_resource_checked(r, version.get(&r.address).copied(), H)).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done.map(drop)
    }

    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()> {
        let addresses = [address.to_string()];
        let lock = self.acquire_locks(ws, &addresses, H, 60).await.ok();
        let version = self.get_resource_versions(ws, &addresses).await?;
        let done = match version.get(address) {
            Some(&v) => self.delete_resource_checked(ws, address, v, H).await,
            None => Ok(()),
        };
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&op.address);
        let lock = self
            .acquire_locks(&op.workspace_id, address, H, 60)
            .await
            .ok();
        let done = self.add_pending_op(op, H).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn lock_all(&self, ws: &str) {
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        self.acquire_locks(ws, &all, H, 0).await.unwrap();
    }
}
