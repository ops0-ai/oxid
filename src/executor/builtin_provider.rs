//! The built-in `terraform` provider, `terraform.io/builtin/terraform` (design 0002, 4.4): its
//! `terraform_data` resource and `terraform_remote_state` data source run in process, as
//! OpenTofu's (`internal/builtin/providers/tf`).

use std::sync::{Arc, OnceLock};

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

use crate::provider::protocol::{ApplyResult, ImportedResource, PlanResult, ProviderSchema};

use super::unknown::{is_unknown, unknown as unknown_json};

/// The provider's address, as OpenTofu writes it in state and plans.
pub const SOURCE: &str = "terraform.io/builtin/terraform";

const DATA: &str = "terraform_data";
const REMOTE_STATE: &str = "terraform_remote_state";

/// Whether the provider instance key `key` is the built-in provider's.
pub fn is_builtin(key: &str) -> bool {
    key.eq_ignore_ascii_case(SOURCE)
}

/// Its schema: `terraform_data` with `id` (computed), `input` and `triggers_replace` (optional,
/// any type) and `output` (computed, any type), version 0; `terraform_remote_state` with
/// `backend` (required), `config`, `defaults` (optional, any type), `workspace` (optional) and
/// `outputs` (computed, any type).
pub fn schema() -> Arc<ProviderSchema> {
    static SCHEMA: OnceLock<Arc<ProviderSchema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            use crate::provider::tfplugin5::{get_provider_schema::Response, schema, Schema};
            let attr = |name: &str, ty: &str, optional: bool, computed: bool| schema::Attribute {
                name: name.into(),
                r#type: format!("{ty:?}").into_bytes(),
                optional,
                computed,
                required: !optional && !computed,
                ..Default::default()
            };
            let block = schema::Block {
                attributes: vec![
                    attr("id", "string", false, true),
                    attr("input", "dynamic", true, false),
                    attr("output", "dynamic", false, true),
                    attr("triggers_replace", "dynamic", true, false),
                ],
                ..Default::default()
            };
            let response = Response {
                provider: Some(Schema {
                    version: 0,
                    block: Some(schema::Block::default()),
                }),
                resource_schemas: [(
                    DATA.to_string(),
                    Schema {
                        version: 0,
                        block: Some(block),
                    },
                )]
                .into(),
                data_source_schemas: [(
                    REMOTE_STATE.to_string(),
                    Schema {
                        version: 0,
                        block: Some(schema::Block {
                            attributes: vec![
                                attr("backend", "string", false, false),
                                attr("config", "dynamic", true, false),
                                attr("defaults", "dynamic", true, false),
                                attr("outputs", "dynamic", false, true),
                                attr("workspace", "string", true, false),
                            ],
                            ..Default::default()
                        }),
                    },
                )]
                .into(),
                ..Default::default()
            };
            // A literal schema: it always converts.
            Arc::new(ProviderSchema::from_v5(response).expect("the built-in schema"))
        })
        .clone()
}

fn check_type(type_name: &str) -> Result<()> {
    if type_name != DATA {
        bail!(
            "the built-in provider terraform.io/builtin/terraform has no resource type {type_name}"
        );
    }
    Ok(())
}

fn attr<'v>(v: Option<&'v Value>, name: &str) -> &'v Value {
    v.and_then(|v| v.get(name)).unwrap_or(&Value::Null)
}

/// A dynamic attribute's value (oxid's JSON, written with its type) as a typed value.
fn typed(v: &Value) -> Option<crate::cty::Value> {
    crate::cty::json::from_oxid_json(v, &crate::cty::Type::Dynamic).ok()
}

/// Whether two dynamic values are equal, type included (cty's `RawEquals`); one stored plain
/// by an earlier version (its type unknown) equals the same value with any type.
fn same(a: &Value, b: &Value) -> bool {
    a == b || crate::cty::json::same_json(a, b)
}

/// An unknown of `input`'s type (`cty.UnknownVal(input.Type())`).
fn unknown_of(input: &Value) -> Value {
    let ty = typed(input).map_or(crate::cty::Type::Dynamic, |v| v.ty());
    crate::cty::json::to_oxid_json(&crate::cty::Value::unknown(ty), &crate::cty::Type::Dynamic)
        .map_or_else(|_| unknown_json(), |(j, _)| j)
}

/// `output` of a new object: `input` itself when null ("Output type must always match the
/// input, even when it's null"), else [`unknown_of`] it.
fn new_output(input: &Value) -> Value {
    match input.is_null() || typed(input).is_some_and(|v| v.is_null()) {
        true => input.clone(),
        false => unknown_of(input),
    }
}

/// PlanResourceChange, as `planDataStoreResourceChange`: a create makes `id` unknown and
/// `output` an unknown of `input`'s type unless `input` is null; a change of `triggers_replace`
/// replaces it (the same); a change of `input` only makes `output` unknown.
pub fn plan(
    type_name: &str,
    prior: Option<&Value>,
    proposed: Option<&Value>,
) -> Result<PlanResult> {
    check_type(type_name)?;
    let Some(proposed) = proposed.filter(|p| !p.is_null()) else {
        return Ok(PlanResult {
            planned_state: None,
            requires_replace: vec![],
            planned_private: vec![],
        });
    };
    let mut planned = proposed.clone();
    let input = attr(Some(proposed), "input").clone();
    let mut requires_replace = vec![];
    match prior.filter(|p| !p.is_null()) {
        None => {
            planned["id"] = unknown_json();
            planned["output"] = new_output(&input);
        }
        Some(prior)
            if !same(
                attr(Some(prior), "triggers_replace"),
                attr(Some(proposed), "triggers_replace"),
            ) =>
        {
            requires_replace.push("triggers_replace".to_string());
            planned["id"] = unknown_json();
            planned["output"] = new_output(&input);
        }
        Some(prior) if !same(attr(Some(prior), "input"), &input) => {
            planned["output"] = unknown_of(&input);
        }
        Some(_) => {}
    }
    Ok(PlanResult {
        planned_state: Some(planned),
        requires_replace,
        planned_private: vec![],
    })
}

/// ApplyResourceChange, as `applyDataStoreResourceChange`: an unknown `output` takes `input`,
/// an unknown `id` a new UUID.
pub fn apply(type_name: &str, planned: Option<&Value>) -> Result<ApplyResult> {
    check_type(type_name)?;
    let Some(planned) = planned.filter(|p| !p.is_null()) else {
        return Ok(ApplyResult {
            new_state: None,
            private_data: vec![],
        });
    };
    let mut state = planned.clone();
    // Planned as an unknown of `input`'s type, written with that type.
    if typed(attr(Some(planned), "output")).is_some_and(|v| !v.is_known()) {
        state["output"] = attr(Some(planned), "input").clone();
    }
    if is_unknown(attr(Some(planned), "id")) {
        state["id"] = Value::String(uuid::Uuid::new_v4().to_string());
    }
    Ok(ApplyResult {
        new_state: Some(state),
        private_data: vec![],
    })
}

/// ImportResourceState: the object with that `id`, everything else null.
pub fn import(type_name: &str, id: &str) -> Result<Vec<ImportedResource>> {
    check_type(type_name)?;
    Ok(vec![ImportedResource {
        type_name: DATA.to_string(),
        state: json!({"id": id, "input": null, "output": null, "triggers_replace": null}),
        private_data: vec![],
    }])
}

/// UpgradeResourceState: version 0 is the only one; the stored JSON as it is.
pub fn upgrade(type_name: &str, version: i64, raw_json: &[u8]) -> Result<Value> {
    check_type(type_name)?;
    if version != 0 {
        bail!("{DATA}: unsupported schema version {version}");
    }
    Ok(serde_json::from_slice(raw_json)?)
}

/// MoveResourceState, as `moveDataStoreResourceState`: only from hashicorp/null's
/// `null_resource`, whose `triggers` become `triggers_replace` (OpenTofu 1.11.5: an object
/// of the same strings) and whose `id` is kept.
pub fn move_state(
    source_provider: &str,
    source_type: &str,
    source_state: &Value,
    target_type: &str,
) -> Result<Value> {
    check_type(target_type)?;
    let null = source_provider
        .rsplit_once('/')
        .is_some_and(|(ns, ty)| ty == "null" && ns.ends_with("hashicorp"));
    if source_type != "null_resource" || !null {
        bail!(
            "Unsupported source resource type: The source resource type {source_type} of \
             provider {source_provider} cannot be moved to {DATA}; only hashicorp/null's \
             null_resource can."
        );
    }
    Ok(json!({
        "id": attr(Some(source_state), "id"),
        "input": null,
        "output": null,
        "triggers_replace": attr(Some(source_state), "triggers"),
    }))
}

// ─── terraform_remote_state ─────────────────────────────────────────────────

/// ReadDataSource of `terraform_remote_state`, as OpenTofu's `dataSourceRemoteStateRead`: the
/// root outputs of the state the `local` or `s3` backend `config` holds for `workspace`, over
/// `defaults`, with their types. Also returns the mark paths of the sensitive outputs
/// (`outputs["x"]`), which OpenTofu leaves unmarked.
pub async fn read(type_name: &str, config: &Value) -> Result<(Value, Vec<String>)> {
    if type_name != REMOTE_STATE {
        bail!(
            "the built-in provider terraform.io/builtin/terraform has no data source {type_name}"
        );
    }
    use crate::cty::Value as Cty;
    let backend = match attr(Some(config), "backend").as_str() {
        Some("_local") => "local",
        Some(b) => b,
        None => bail!("backend: the argument is required"),
    };
    let workspace = attr(Some(config), "workspace")
        .as_str()
        .unwrap_or("default");
    let settings = object_entries(attr(Some(config), "config")).map_err(|_| {
        anyhow::anyhow!("Invalid backend configuration: The configuration must be an object value.")
    })?;
    let mut outputs = object_entries(attr(Some(config), "defaults")).map_err(|_| {
        anyhow::anyhow!("Invalid default values: Defaults must be given in an object value.")
    })?;
    let state = fetch_state(backend, &settings, workspace).await?;
    let Some(state) = state else {
        bail!(
            "Unable to find remote state: No stored state was found for the given workspace in the given backend."
        );
    };
    let state = crate::state::remote::prepare_tfstate(state, None)?;
    let state: Value =
        serde_json::from_str(&state).context("the remote state is not valid JSON")?;
    let mut marks = Vec::new();
    let stored = state.get("outputs").and_then(Value::as_object);
    for (name, output) in stored.into_iter().flatten() {
        let value = attr(Some(output), "value");
        let ty = match output.get("type") {
            Some(t) => crate::cty::Type::from_json(t),
            None => crate::cty::json::implied_type(&value.to_string()),
        }
        .with_context(|| format!("output \"{name}\" of the remote state"))?;
        let v = crate::cty::json::from_plain_json(value, &ty)
            .with_context(|| format!("output \"{name}\" of the remote state"))?;
        if output.get("sensitive").and_then(Value::as_bool) == Some(true) {
            marks.push(format!("outputs[{}]", Value::from(name.as_str())));
        }
        outputs.insert(name.clone(), v);
    }
    let (outputs, _) =
        crate::cty::json::to_oxid_json(&Cty::object(outputs), &crate::cty::Type::Dynamic)?;
    let mut out = config.clone();
    out["outputs"] = outputs;
    Ok((out, marks))
}

/// The attributes of an object or map written in a dynamic position (null: none).
fn object_entries(v: &Value) -> Result<std::collections::BTreeMap<String, crate::cty::Value>> {
    use crate::cty::Value as Cty;
    let Some(v) = typed(v) else {
        bail!("not a value");
    };
    match v.unmark_deep().0 {
        Cty::Null(_) => Ok(Default::default()),
        Cty::Object(m) | Cty::Map(_, m) => Ok((*m).clone()),
        _ => bail!("not an object"),
    }
}

/// The state JSON the backend holds for `workspace` (`None`: none stored), as OpenTofu's
/// `local` and `s3` backends name it.
async fn fetch_state(
    backend: &str,
    settings: &std::collections::BTreeMap<String, crate::cty::Value>,
    workspace: &str,
) -> Result<Option<String>> {
    let text = |name: &str| -> Result<Option<String>> {
        match settings.get(name).map(|v| v.unmarked().clone()) {
            None | Some(crate::cty::Value::Null(_)) => Ok(None),
            Some(crate::cty::Value::String(s)) => Ok(Some(s.to_string())),
            Some(_) => bail!(
                "Invalid backend configuration: The given configuration is not valid for backend \"{backend}\": attribute \"{name}\": string required."
            ),
        }
    };
    let default = workspace == "default";
    match backend {
        "local" => {
            if let Some(other) = settings
                .keys()
                .find(|k| !["path", "workspace_dir"].contains(&k.as_str()))
            {
                bail!(
                    "Invalid backend configuration: The given configuration is not valid for backend \"local\": unsupported attribute \"{other}\"."
                );
            }
            // Relative to the working directory, as OpenTofu's and `file()`'s.
            let path = match default {
                true => text("path")?.unwrap_or_else(|| "terraform.tfstate".into()),
                false => format!(
                    "{}/{workspace}/terraform.tfstate",
                    text("workspace_dir")?.unwrap_or_else(|| "terraform.tfstate.d".into())
                ),
            };
            match tokio::fs::read_to_string(&path).await {
                Ok(s) => Ok(Some(s)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e).with_context(|| format!("error loading the remote state {path}")),
            }
        }
        "s3" => {
            // Settings that do not change which object is read or how; any other (credentials,
            // `assume_role`, `use_path_style`, ...) is refused rather than ignored.
            const READ: &[&str] = &[
                "bucket",
                "key",
                "region",
                "profile",
                "endpoint",
                "endpoints",
                "workspace_key_prefix",
                "encrypt",
                "kms_key_id",
                "acl",
                "dynamodb_table",
                "use_lockfile",
                "max_retries",
                "skip_region_validation",
                "skip_credentials_validation",
                "skip_metadata_api_check",
                "skip_requesting_account_id",
            ];
            if let Some(other) = settings.keys().find(|k| !READ.contains(&k.as_str())) {
                bail!(
                    "terraform_remote_state: the s3 backend setting \"{other}\" is not supported yet"
                );
            }
            let required = |name: &str| -> Result<String> {
                text(name)?.with_context(|| {
                    format!("Invalid backend configuration: backend \"s3\": \"{name}\" is required.")
                })
            };
            let key = required("key")?;
            let key = match default {
                true => key,
                false => format!(
                    "{}/{workspace}/{key}",
                    text("workspace_key_prefix")?.unwrap_or_else(|| "env:".into())
                ),
            };
            // `endpoints = { s3 = ... }` (or the older `endpoint`).
            let endpoint = match settings.get("endpoints").map(|v| v.get_attr("s3")) {
                Some(Ok(v)) => match v.unmarked() {
                    crate::cty::Value::String(s) => Some(s.to_string()),
                    _ => None,
                },
                _ => text("endpoint")?,
            };
            let backend = crate::config::types::BackendConfig::S3 {
                bucket: required("bucket")?,
                key,
                region: text("region")?,
                dynamodb_table: None,
                role_arn: None,
                endpoint,
                profile: text("profile")?,
                non_literal: Vec::new(),
            };
            crate::state::remote::fetch_remote_state(&backend).await
        }
        other => bail!(
            "terraform_remote_state: the {other} backend is not supported yet (oxid reads local and s3)"
        ),
    }
}
