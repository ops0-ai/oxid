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
            // Debug builds: `plan-drift:<type>` answers every create plan after this
            // process's first with another `output`, as a provider whose plan changes between
            // calls (a time-based default).
            static CREATES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            if crate::executor::test_fault("plan-drift", type_name)
                && CREATES.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0
            {
                planned["output"] = Value::String("drift".into());
            }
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

/// The root module's directory, whose `encryption` block's `remote_state_data_sources`
/// decrypts the states `terraform_remote_state` reads (set by the engine as it plans and
/// applies a configuration).
static CONFIG_ROOT: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);

/// See [`CONFIG_ROOT`].
pub fn set_config_root(root: &std::path::Path) {
    *CONFIG_ROOT.lock().unwrap_or_else(|e| e.into_inner()) = Some(root.to_path_buf());
}

/// A workspace of oxid's state imported from Terraform state and written by oxid since (not a
/// `sync` mirror): the backend it was imported from no longer gets its changes.
#[derive(Debug, Clone)]
pub struct ManagedState {
    pub workspace: String,
    /// The backend settings' hash `init` recorded ([`crate::state::source::settings_hash`]).
    pub hash: Option<String>,
    /// The imported state's lineage (a local file, or standard input).
    pub lineage: Option<String>,
    /// oxid wrote the workspace since the import (its last write is not the import).
    pub written: bool,
}

/// The run's [`ManagedState`]s (set at plan start, as this provider has no state backend), and
/// the workspaces already warned about.
static MANAGED: std::sync::Mutex<(Vec<ManagedState>, Vec<String>)> =
    std::sync::Mutex::new((Vec::new(), Vec::new()));

/// See [`MANAGED`].
pub fn set_managed_states(managed: Vec<ManagedState>) {
    MANAGED.lock().unwrap_or_else(|e| e.into_inner()).0 = managed;
}

/// Reads the root outputs of the oxid workspace named, from this run's state database (design
/// 0009, section 7).
pub type OutputReader = std::sync::Arc<
    dyn Fn(
            String,
        ) -> futures::future::BoxFuture<
            'static,
            anyhow::Result<Vec<crate::state::models::OutputValue>>,
        > + Send
        + Sync,
>;

/// The run's [`OutputReader`] (set at plan start, as this provider has no state backend).
static OUTPUT_READER: std::sync::Mutex<Option<OutputReader>> = std::sync::Mutex::new(None);

/// See [`OUTPUT_READER`].
pub fn set_output_reader(reader: OutputReader) {
    *OUTPUT_READER.lock().unwrap_or_else(|e| e.into_inner()) = Some(reader);
}

/// Warns once per workspace when a read's state is one an oxid workspace was imported from: it
/// is frozen as of that import (design 0008 A14).
fn warn_if_frozen(
    backend: &str,
    settings: &std::collections::BTreeMap<String, crate::cty::Value>,
    workspace: &str,
    state: &str,
    address: Option<&str>,
) {
    let mut managed = MANAGED.lock().unwrap_or_else(|e| e.into_inner());
    if managed.0.is_empty() {
        return;
    }
    let hash = match backend {
        "local" => None,
        _ => {
            let mut json = crate::state::backends::Settings::new();
            for (k, v) in settings {
                if let Ok(v) = crate::executor::eval::to_json(v) {
                    json.insert(k.clone(), v);
                }
            }
            Some(crate::state::source::settings_hash(
                backend, &json, workspace,
            ))
        }
    };
    let lineage = crate::state::source::lineage_serial(state).0;
    let hit = (managed.0.iter()).find(|m| match &hash {
        Some(h) => m.hash.as_ref() == Some(h),
        None => lineage.is_some() && m.lineage == lineage,
    });
    let Some((name, written)) = hit.map(|m| (m.workspace.clone(), m.written)) else {
        return;
    };
    if managed.1.contains(&name) {
        return;
    }
    managed.1.push(name.clone());
    use colored::Colorize;
    let since = match written {
        true => {
            "oxid has written that workspace since, so this state is frozen as of the import \
                 (or the last `oxid state export` pushed to it): outputs changed since are not in \
                 it."
        }
        false => {
            "oxid applies to that workspace from now on, so this state stays as of the \
                  import (or the last `oxid state export` pushed to it): outputs oxid changes \
                  will not be in it."
        }
    };
    eprintln!(
        "{} {} reads the Terraform state that oxid workspace \"{name}\" was imported from. {since}",
        "warning:".yellow().bold(),
        address.unwrap_or("terraform_remote_state"),
    );
}

/// ReadDataSource of `terraform_remote_state`, as OpenTofu's `dataSourceRemoteStateRead`: the
/// root outputs of the state the backend `config` holds for `workspace` (or of the oxid
/// workspace that holds that state since its import), over
/// `defaults`, with their types. No mark paths: as OpenTofu, a sensitive output of the remote
/// state is read unmarked (a non-sensitive output may show it); its strings are run secrets,
/// so state encryption seals whatever stores them.
pub async fn read(
    type_name: &str,
    config: &Value,
    // The instance read (`data.terraform_remote_state.foo[4]`), for its
    // `remote_state_data_source` of the encryption block
    address: Option<&str>,
) -> Result<(Value, Vec<String>)> {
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
    // An oxid workspace written since its import holds this state's outputs (design 0009,
    // section 7): matched by the settings' hash before any read, or a local file's lineage.
    let reader = OUTPUT_READER
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let hash = (backend != "local").then(|| {
        let json: crate::state::backends::Settings = (settings.iter())
            .filter_map(|(k, v)| Some((k.clone(), crate::executor::eval::to_json(v).ok()?)))
            .collect();
        crate::state::source::settings_hash(backend, &json, workspace)
    });
    let owner = match (&reader, &hash) {
        (Some(_), Some(hash)) => written_owner(Some(hash), None)?,
        _ => None,
    };
    let stored = match (owner, &reader) {
        (Some(name), Some(reader)) => oxid_outputs(reader, &name, address).await?,
        _ => {
            let Some(state) = fetch_state(backend, &settings, workspace).await? else {
                bail!(
                    "Unable to find remote state: No stored state was found for the given workspace in the given backend."
                );
            };
            let owner = match (&reader, &hash) {
                (Some(_), None) => written_owner(
                    None,
                    crate::state::source::lineage_serial(&state).0.as_deref(),
                )?,
                _ => None,
            };
            match (owner, &reader) {
                (Some(name), Some(reader)) => oxid_outputs(reader, &name, address).await?,
                _ => tfstate_outputs(backend, &settings, workspace, state, address)?,
            }
        }
    };
    let sensitive = |o: &Value| o.get("sensitive").and_then(Value::as_bool) == Some(true);
    crate::executor::eval::note_remote_read(stored.values().any(sensitive));
    for (name, output) in &stored {
        let value = attr(Some(output), "value");
        let ty = match output.get("type") {
            Some(t) => crate::cty::Type::from_json(t),
            None => crate::cty::json::implied_type(&value.to_string()),
        }
        .with_context(|| format!("output \"{name}\" of the remote state"))?;
        let v = crate::cty::json::from_plain_json(value, &ty)
            .with_context(|| format!("output \"{name}\" of the remote state"))?;
        // Unmarked for display, but a secret of the run: what holds it is sealed at rest.
        if sensitive(output) {
            let mut leaves = Vec::new();
            crate::executor::eval::value_string_leaves(&v, &mut leaves);
            crate::executor::eval::note_run_secrets(&leaves);
        }
        outputs.insert(name.clone(), v);
    }
    let (outputs, _) =
        crate::cty::json::to_oxid_json(&Cty::object(outputs), &crate::cty::Type::Dynamic)?;
    let mut out = config.clone();
    out["outputs"] = outputs;
    Ok((out, Vec::new()))
}

/// The outputs (`name: {value, type, sensitive}`, as a state file holds them) of the state
/// `state` read from the backend.
fn tfstate_outputs(
    backend: &str,
    settings: &std::collections::BTreeMap<String, crate::cty::Value>,
    workspace: &str,
    state: String,
    address: Option<&str>,
) -> Result<serde_json::Map<String, Value>> {
    warn_if_frozen(backend, settings, workspace, &state, address);
    let root = CONFIG_ROOT
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let state = match (root, address) {
        (Some(root), Some(address)) => {
            crate::state::remote::prepare_remote_tfstate(state, &root, address)?
        }
        _ => crate::state::remote::prepare_tfstate(state, None)?,
    };
    let state: Value =
        serde_json::from_str(&state).context("the remote state is not valid JSON")?;
    Ok(match state.get("outputs") {
        Some(Value::Object(outputs)) => outputs.clone(),
        _ => Default::default(),
    })
}

/// The one workspace of [`MANAGED`] written since its import whose source has settings hash
/// `hash` or, without one, the lineage `lineage`; refused when several are (design 0009,
/// section 7).
fn written_owner(hash: Option<&str>, lineage: Option<&str>) -> Result<Option<String>> {
    let managed = MANAGED.lock().unwrap_or_else(|e| e.into_inner());
    let names: Vec<&str> = (managed.0.iter())
        .filter(|m| m.written)
        .filter(|m| match hash {
            Some(h) => m.hash.as_deref() == Some(h),
            None => lineage.is_some() && m.lineage.as_deref() == lineage,
        })
        .map(|m| m.workspace.as_str())
        .collect();
    match names[..] {
        [] => Ok(None),
        [one] => Ok(Some(one.to_string())),
        _ => bail!(
            "terraform_remote_state: oxid workspaces {} were each imported from this state and \
             written since, so which one holds its outputs is not known. Nothing was read.",
            names
                .iter()
                .map(|n| format!("\"{n}\""))
                .collect::<Vec<_>>()
                .join(" and ")
        ),
    }
}

/// The root outputs of oxid workspace `name`, as [`tfstate_outputs`] gives them, from this
/// run's state database. Notes once per workspace that they were read there.
async fn oxid_outputs(
    reader: &OutputReader,
    name: &str,
    address: Option<&str>,
) -> Result<serde_json::Map<String, Value>> {
    let rows = reader(name.to_string())
        .await
        .with_context(|| format!("terraform_remote_state reads oxid workspace \"{name}\""))?;
    let mut outputs = serde_json::Map::new();
    for o in rows {
        if let Some(e) = &o.decrypt_error {
            bail!(
                "terraform_remote_state reads oxid workspace \"{name}\", whose outputs need its \
                 key: {e}"
            );
        }
        let value = serde_json::from_str(&o.output_value)
            .unwrap_or_else(|_| Value::String(o.output_value.clone()));
        // As `oxid state export` writes them: a state file keeps no null output.
        if value.is_null() {
            continue;
        }
        let mut output = json!({ "value": value, "sensitive": o.sensitive });
        if let Some(ty) = (o.output_type.as_deref()).and_then(|t| serde_json::from_str(t).ok()) {
            output["type"] = ty;
        }
        outputs.insert(o.output_name, output);
    }
    let mut managed = MANAGED.lock().unwrap_or_else(|e| e.into_inner());
    if !managed.1.iter().any(|n| n == name) {
        managed.1.push(name.to_string());
        use colored::Colorize;
        eprintln!(
            "{} {}: outputs read from oxid workspace \"{name}\", which holds the state it names",
            "note:".bold(),
            address.unwrap_or(REMOTE_STATE),
        );
    }
    Ok(outputs)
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

/// Why `terraform_remote_state` refuses `settings` for `backend` before reading anything
/// (no I/O): a backend oxid does not read, or a setting its reader does not take. Shared by
/// the read and `oxid validate` (design 0009, section 8).
pub fn remote_state_refusal(
    backend: &str,
    settings: &crate::state::backends::Settings,
) -> Option<String> {
    use crate::state::backends as readers;
    let unknown = |known: &[&str]| {
        settings
            .keys()
            .find(|k| !known.contains(&k.as_str()))
            .cloned()
    };
    let checked = match backend {
        "local" => {
            return unknown(&["path", "workspace_dir"]).map(|other| {
                format!(
                    "Invalid backend configuration: The given configuration is not valid for backend \"local\": unsupported attribute \"{other}\"."
                )
            });
        }
        "s3" => {
            // Settings the s3 backend reader honours (roles included, as `init` reads), or that
            // do not change which object is read or how; any other (static credentials, ...)
            // is refused rather than ignored.
            const READ: &[&str] = &[
                "bucket",
                "key",
                "region",
                "profile",
                "endpoint",
                "endpoints",
                "sts_endpoint",
                "use_path_style",
                "force_path_style",
                "role_arn",
                "assume_role",
                "assume_role_with_web_identity",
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
            if let Some(other) = unknown(READ) {
                return Some(format!(
                    "terraform_remote_state: the s3 backend setting \"{other}\" is not supported yet"
                ));
            }
            readers::s3::check_settings(settings)
        }
        // OpenTofu's settings only; the reader refuses those it does not implement.
        "azurerm" => {
            if let Some(other) = unknown(readers::azurerm::SETTINGS) {
                return Some(format!(
                    "Invalid backend configuration: The given configuration is not valid for backend \"azurerm\": unsupported attribute \"{other}\"."
                ));
            }
            readers::azurerm::check_settings(settings)
        }
        "gcs" => readers::gcs::check_settings(settings),
        "http" => readers::http::check_settings(settings),
        "pg" => readers::pg::check_settings(settings),
        "remote" | "cloud" => readers::remote::check_settings(settings),
        other => return Some(unsupported_backend(other)),
    };
    checked.err().map(|e| format!("{e:#}"))
}

fn unsupported_backend(backend: &str) -> String {
    format!(
        "terraform_remote_state: the {backend} backend is not supported yet (oxid reads local, s3, azurerm, gcs, http, pg, remote and cloud)"
    )
}

/// The state JSON the backend holds for `workspace` (`None`: none stored), as OpenTofu's
/// `local` and `s3` backends name it.
async fn fetch_state(
    backend: &str,
    settings: &std::collections::BTreeMap<String, crate::cty::Value>,
    workspace: &str,
) -> Result<Option<String>> {
    // Only the keys are checked today, so a value JSON cannot hold is kept as null.
    let json: crate::state::backends::Settings = (settings.iter())
        .map(|(k, v)| {
            let v = crate::executor::eval::to_json(v).unwrap_or(Value::Null);
            (k.clone(), v)
        })
        .collect();
    if let Some(refusal) = remote_state_refusal(backend, &json) {
        bail!("{refusal}");
    }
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
            for name in ["bucket", "key"] {
                text(name)?.with_context(|| {
                    format!(
                        "Invalid backend configuration: backend \"s3\": \"{name}\" is required."
                    )
                })?;
            }
            let mut json = crate::state::backends::Settings::new();
            for (k, v) in settings {
                json.insert(k.clone(), crate::executor::eval::to_json(v)?);
            }
            Ok(crate::state::backends::read("s3", &json, workspace)
                .await?
                .state)
        }
        "azurerm" | "gcs" | "http" | "pg" | "remote" | "cloud" => {
            let mut json = crate::state::backends::Settings::new();
            for (k, v) in settings {
                json.insert(k.clone(), crate::executor::eval::to_json(v)?);
            }
            Ok(crate::state::backends::read(backend, &json, workspace)
                .await?
                .state)
        }
        other => bail!("{}", unsupported_backend(other)),
    }
}

// ─── Functions ──────────────────────────────────────────────────────────────

/// The signature of the provider's function `name` (`provider::terraform::<name>`), as
/// OpenTofu 1.11's provider declares it: one parameter, no flags.
pub(crate) fn function_spec(name: &str) -> Option<super::funcspec::Spec> {
    use crate::cty::Type;
    let (param, ty, ret) = match name {
        "encode_tfvars" => ("input", Type::Dynamic, Type::String),
        "decode_tfvars" => ("content", Type::String, Type::Dynamic),
        "encode_expr" => ("expr", Type::Dynamic, Type::String),
        _ => return None,
    };
    let param = super::funcspec::Param {
        name: param.into(),
        ty,
        flags: 0,
    };
    Some(super::funcspec::Spec {
        params: vec![param],
        var: None,
        ret,
    })
}

/// The provider's function `function` (see [`function_spec`]) on its converted, unmarked,
/// known argument: an argument holding an unknown gives an unknown result.
pub(crate) fn call_function(
    name: &str,
    function: &str,
    args: &[crate::cty::Value],
) -> Result<crate::cty::Value> {
    use crate::cty::{Type, Value as V};
    let failed = |why: String| anyhow::anyhow!("Call to function {name:?} failed: {why}.");
    let v = &args[0];
    if !v.is_wholly_known() {
        return Ok(V::unknown(
            function_spec(function).map_or(Type::Dynamic, |s| s.ret),
        ));
    }
    match function {
        "encode_expr" => Ok(V::string(format_hcl(value_tokens(v, Vec::new())).trim())),
        "encode_tfvars" => {
            let V::Object(attrs) = v else {
                return Err(failed("invalid input: must be an object".into()));
            };
            let mut toks = Vec::new();
            for (k, x) in attrs.iter() {
                if !is_identifier(k) {
                    return Err(failed(format!(
                        "invalid input: object key: {k} - must be a valid identifier"
                    )));
                }
                toks.extend([Tok::Word(k.clone()), Tok::Equal]);
                toks = value_tokens(x, toks);
                toks.push(Tok::Newline);
            }
            Ok(V::string(&format_hcl(toks)))
        }
        "decode_tfvars" => {
            let V::String(src) = v else {
                unreachable!("converted to a string")
            };
            decode_tfvars(src)
                .map_err(|e| failed(format!("failed to decode tfvars content: {e:#}")))
        }
        _ => unreachable!("a function of function_spec"),
    }
}

/// `src` read as a .tfvars file is (constant attributes only): an object of the values.
fn decode_tfvars(src: &str) -> Result<crate::cty::Value> {
    use crate::hcl::parser;
    let body = parser::parse_body(src)?;
    if let Some(b) = body.blocks().next() {
        bail!(
            "Unexpected {:?} block; Blocks are not allowed here.",
            b.identifier()
        );
    }
    let ctx = super::eval::EvalContext::plan_only(Default::default());
    let mut out = std::collections::BTreeMap::new();
    for attr in body.attributes() {
        let name = attr.key().to_string();
        let value = parser::hcl_expr_to_expression(attr.expr())
            .and_then(|e| parser::check_constant(&e).map(|_| e))
            .and_then(|e| super::eval::eval(&e, &ctx))
            .with_context(|| format!("invalid expression for variable {name:?}"))?;
        out.insert(name, value);
    }
    Ok(crate::cty::Value::object(out))
}

/// hclwrite's tokens, as far as values need them.
#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Open(char),
    Close(char),
    Comma,
    Equal,
    Newline,
    /// A number, `true`, `false`, `null` or an identifier.
    Word(String),
    /// A quoted string, escaped, quotes included.
    Quoted(String),
}

impl Tok {
    fn brackets(&self) -> i32 {
        match self {
            Tok::Open(_) => 1,
            Tok::Close(_) => -1,
            _ => 0,
        }
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        match self {
            Tok::Open(c) | Tok::Close(c) => c.to_string().into(),
            Tok::Comma => ",".into(),
            Tok::Equal => "=".into(),
            Tok::Newline => "\n".into(),
            Tok::Word(w) | Tok::Quoted(w) => w.as_str().into(),
        }
    }
}

/// hclwrite's `TokensForValue` (before formatting): `v`'s tokens after `toks`.
fn value_tokens(v: &crate::cty::Value, mut toks: Vec<Tok>) -> Vec<Tok> {
    use crate::cty::Value as V;
    match v.unmarked() {
        V::Null(_) => toks.push(Tok::Word("null".into())),
        V::Bool(b) => toks.push(Tok::Word(b.to_string())),
        V::Number(n) => toks.push(Tok::Word(n.text())),
        V::String(s) => toks.push(Tok::Quoted(quoted(s))),
        V::List(_, items) | V::Set(_, items) | V::Tuple(items) => {
            toks.push(Tok::Open('['));
            for (i, x) in items.iter().enumerate() {
                if i > 0 {
                    toks.push(Tok::Comma);
                }
                toks = value_tokens(x, toks);
            }
            toks.push(Tok::Close(']'));
        }
        V::Map(_, m) | V::Object(m) => {
            toks.push(Tok::Open('{'));
            if !m.is_empty() {
                toks.push(Tok::Newline);
            }
            for (k, x) in m.iter() {
                toks.push(match is_identifier(k) {
                    true => Tok::Word(k.clone()),
                    false => Tok::Quoted(quoted(k)),
                });
                toks.push(Tok::Equal);
                toks = value_tokens(x, toks);
                toks.push(Tok::Newline);
            }
            toks.push(Tok::Close('}'));
        }
        V::Unknown(..) | V::Marked(..) => unreachable!("known and unmarked"),
    }
    toks
}

/// hclsyntax's `ValidIdentifier`: a letter or `_`, then letters, digits, `_` and `-`.
// shortcut: Rust's alphabetic/alphanumeric stand in for Unicode ID_Start/ID_Continue; they
// differ only on rare code points (some marks and connector punctuation).
fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

/// hclwrite's quoted string literal: `\n`, `\r`, `\t`, `"` and `\` escaped, `${` and `%{`
/// doubled, what Go's `unicode.IsPrint` refuses as `\uXXXX` / `\UXXXXXXXX`.
fn quoted(s: &str) -> String {
    use crate::cty::unicode15::{contains, PRINTABLE};
    let mut out = String::from('"');
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '$' | '%' => {
                out.push(c);
                if chars.peek() == Some(&'{') {
                    out.push(c);
                }
            }
            c if !contains(PRINTABLE, c) && (c as u32) < 0x10000 => {
                out.push_str(&format!("\\u{:04x}", c as u32))
            }
            c if !contains(PRINTABLE, c) => out.push_str(&format!("\\U{:08x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// hclwrite's `format` of `toks`: one space between tokens but after an opening bracket,
/// before a closing one or a comma; lines indented two spaces per bracket a line opens; the
/// `=` of consecutive single-line attributes aligned.
fn format_hcl(toks: Vec<Tok>) -> String {
    // Lines: tokens up to and with a newline.
    let mut lines: Vec<Vec<Tok>> = vec![Vec::new()];
    for t in toks {
        let end = t == Tok::Newline;
        lines.last_mut().expect("a line").push(t);
        if end {
            lines.push(Vec::new());
        }
    }
    struct Line {
        indent: usize,
        /// The text before the `=` of an attribute whose value ends on the line, and from it.
        lead: String,
        assign: Option<String>,
        newline: bool,
    }
    let spaced = |toks: &[Tok]| {
        let mut s = String::new();
        for (i, t) in toks.iter().enumerate() {
            if i > 0 {
                let prev = &toks[i - 1];
                let space =
                    !matches!(t, Tok::Comma | Tok::Close(_)) && !matches!(prev, Tok::Open(_));
                if space {
                    s.push(' ');
                }
            }
            s.push_str(&t.text());
        }
        s
    };
    let mut out_lines = Vec::new();
    let mut indents: Vec<i32> = Vec::new();
    for line in &lines {
        let newline = line.last() == Some(&Tok::Newline);
        let toks = &line[..line.len() - newline as usize];
        let net: i32 = toks.iter().map(Tok::brackets).sum();
        let indent = match net {
            n if n > 0 => {
                let at = indents.len();
                indents.push(n);
                at
            }
            n if n < 0 => {
                let mut closed = -n;
                while closed > 0 {
                    let Some(top) = indents.last_mut() else {
                        break;
                    };
                    if closed >= *top {
                        closed -= *top;
                        indents.pop();
                    } else {
                        *top -= closed;
                        closed = 0;
                    }
                }
                indents.len()
            }
            _ => indents.len(),
        };
        let eq = toks
            .iter()
            .position(|t| *t == Tok::Equal)
            .filter(|&i| i > 0);
        let (lead, assign) = match eq {
            Some(i) if toks[i..].iter().map(Tok::brackets).sum::<i32>() == 0 => {
                (spaced(&toks[..i]), Some(spaced(&toks[i..])))
            }
            _ => (spaced(toks), None),
        };
        out_lines.push(Line {
            indent,
            lead,
            assign,
            newline,
        });
    }
    // Each run of lines with an aligned `=`: the widest lead plus one space.
    let width = |l: &Line| 2 * l.indent + l.lead.chars().count();
    let mut out = String::new();
    let mut i = 0;
    while i < out_lines.len() {
        let mut j = i;
        while j < out_lines.len() && out_lines[j].assign.is_some() {
            j += 1;
        }
        let run = &out_lines[i..j.max(i + 1)];
        let max = run.iter().map(width).max().unwrap_or(0);
        for l in run {
            if l.lead.is_empty() && l.assign.is_none() && !l.newline {
                continue;
            }
            out.push_str(&" ".repeat(2 * l.indent));
            out.push_str(&l.lead);
            if let Some(a) = &l.assign {
                out.push_str(&" ".repeat(max - width(l) + 1));
                out.push_str(a);
            }
            if l.newline {
                out.push('\n');
            }
        }
        i = j.max(i + 1);
    }
    out
}
