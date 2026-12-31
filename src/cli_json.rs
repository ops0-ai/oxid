//! The `--json` payloads of the commands that gain it in 0.10 (design 0007 section 5.12), as
//! typed structs in one place, and the error document they print on failure. A payload is
//! printed inside a [`Document`]; design 0004's envelope can later carry the same payload as
//! its `result`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use serde::Serialize;

use crate::agent::codes;
use crate::state::error::Refused;

/// The `format_version` of every document here except `show`'s, which is OpenTofu's.
pub const FORMAT_VERSION: &str = "1";

/// What a command of section 5.12 prints on stdout when it succeeds with `--json`:
/// `{"format_version": "1", ...the payload's fields}`.
#[derive(Debug, Serialize)]
pub struct Document<T: Serialize> {
    pub format_version: &'static str,
    #[serde(flatten)]
    pub payload: T,
}

impl<T: Serialize> Document<T> {
    pub fn new(payload: T) -> Self {
        Document {
            format_version: FORMAT_VERSION,
            payload,
        }
    }
}

static ENABLED: AtomicBool = AtomicBool::new(false);
static PAYLOAD: Mutex<Option<String>> = Mutex::new(None);

/// This run prints a [`Document`] (`main`, for a command given `--json`).
pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

/// Whether this run prints a [`Document`].
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// The command's result, kept for `main` to print once the command has ended (nothing unless
/// [`enable`]d): a later one replaces it.
pub fn emit<T: Serialize>(payload: T) {
    if ENABLED.load(Ordering::Relaxed) {
        let doc = serde_json::to_string(&Document::new(payload)).expect("payloads serialize");
        *PAYLOAD.lock().unwrap_or_else(|e| e.into_inner()) = Some(doc);
    }
}

/// The document [`emit`] kept, as JSON text.
pub fn take() -> Option<String> {
    PAYLOAD.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// What a command of section 5.12 prints on stdout when it fails with `--json`, alone.
#[derive(Debug, Serialize)]
pub struct ErrorDocument {
    /// `"1"`.
    pub format_version: &'static str,
    pub error: ErrorObject,
}

impl ErrorDocument {
    /// The document of `e`: its code resolved as [`codes::resolve`] does. Not for `main`'s
    /// `ExitStatus` (drift's exit 2), which is not a failure and has its payload printed.
    pub fn from_error(e: &anyhow::Error) -> Self {
        ErrorDocument {
            format_version: FORMAT_VERSION,
            error: ErrorObject::from_error(e),
        }
    }
}

/// The error: its stable code (`agent::codes`), the message, and what to do.
#[derive(Debug, Serialize)]
pub struct ErrorObject {
    pub code: &'static str,
    pub message: String,
    pub hint: &'static str,
    pub next: &'static str,
    pub details: Option<serde_json::Value>,
}

impl ErrorObject {
    /// `e` with its code, that code's hint and next step, and the `details` of the refusal
    /// that gave the code (none when the code came from elsewhere).
    pub fn from_error(e: &anyhow::Error) -> Self {
        let code = codes::resolve(e);
        // A code missing from the table takes `internal`'s advice; a test keeps every raised
        // code in the table.
        let entry = codes::lookup(code)
            .or_else(|| codes::lookup("internal"))
            .expect("`internal` is in the table");
        let details = e
            .chain()
            .filter_map(|c| c.downcast_ref::<Refused>())
            .filter(|r| r.code == code)
            .last()
            .and_then(|r| r.details.clone());
        // A classified provider failure (design 0010, 11, M6.3), under any code.
        let failure = crate::provider::failure::ProviderFailure::of(e);
        let details = match (details, failure.and_then(|f| serde_json::to_value(f).ok())) {
            (Some(serde_json::Value::Object(mut d)), Some(f)) => {
                d.insert("provider_failure".into(), f);
                Some(serde_json::Value::Object(d))
            }
            (None, Some(f)) => Some(serde_json::json!({ "provider_failure": f })),
            // Details that are not an object are kept beside it, never dropped.
            (Some(other), Some(f)) => {
                Some(serde_json::json!({ "value": other, "provider_failure": f }))
            }
            (details, None) => details,
        };
        ErrorObject {
            code,
            // Every secret the run noted masked, as oxid's payloads always are.
            message: crate::executor::eval::mask_run_secrets(&format!("{e:#}")),
            hint: entry.hint,
            next: entry.next,
            details,
        }
    }
}

/// `state list`: the rows listed, in the order printed (design 0004 section 3.5).
#[derive(Debug, Serialize)]
pub struct StateList {
    pub resources: Vec<StateListEntry>,
}

#[derive(Debug, Serialize)]
pub struct StateListEntry {
    pub address: String,
    pub resource_type: String,
    pub status: String,
    /// `""` for the root module.
    pub module_path: String,
}

/// `state show`: the instance as `show -json` writes one, its values masked as `state show`
/// masks them, and oxid's row status and times.
#[derive(Debug, Serialize)]
pub struct StateShow {
    pub resource: ResourceObject,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
}

/// A resource instance in OpenTofu's state JSON (`values.root_module.resources[]`), as plan
/// JSON's `planned_values` and `prior_state` write one too (`output::formatter::resource_object`
/// builds every one).
#[derive(Debug, Serialize)]
pub struct ResourceObject {
    pub address: String,
    pub mode: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<serde_json::Value>,
    pub provider_name: String,
    /// A row with none recorded (`state show`'s "unknown"): 0, as plan JSON writes it.
    pub schema_version: i64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub tainted: bool,
    /// None: none known (a planned object), or an empty object, as OpenTofu leaves it out.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<serde_json::Value>,
    pub sensitive_values: serde_json::Value,
    /// State JSON (`show -json`) only: what the object depends on, as state's `dependencies`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
}

/// `state rm`: the addresses removed from state.
#[derive(Debug, Serialize)]
pub struct StateRm {
    pub removed: Vec<String>,
}

/// `state mv`: each address moved.
#[derive(Debug, Serialize)]
pub struct StateMv {
    pub moved: Vec<Moved>,
}

#[derive(Debug, Serialize)]
pub struct Moved {
    pub from: String,
    pub to: String,
}

/// `state unlock ADDRESS` or `state unlock --run ID`: what was named and how many locks
/// were released (0: there was none).
#[derive(Debug, Serialize)]
pub struct StateUnlock {
    pub address: Option<String>,
    pub run: Option<String>,
    pub released: usize,
}

/// `state replace-provider FROM TO`: the addresses whose provider changed (none: nothing
/// used FROM).
#[derive(Debug, Serialize)]
pub struct StateReplaceProvider {
    pub from: String,
    pub to: String,
    pub replaced: Vec<String>,
}

/// `state migrate [--dry-run]`: the schema versions applied, or that would be.
#[derive(Debug, Serialize)]
pub struct StateMigrate {
    pub dry_run: bool,
    pub versions: Vec<i64>,
    /// PostgreSQL's write functions (re)installed, or that would be: `null` when up to date.
    pub functions: Option<FunctionsUpdate>,
}

/// The write functions' installed version and this oxid's.
#[derive(Debug, Serialize)]
pub struct FunctionsUpdate {
    pub from: i64,
    pub to: i64,
}

/// `taint` and `untaint`: the instance, whether it is tainted now (null: not in state, with
/// `-allow-missing`), and whether the command changed it (not when already tainted).
#[derive(Debug, Serialize)]
pub struct Taint {
    pub address: String,
    pub tainted: Option<bool>,
    pub changed: bool,
}

/// `workspace list`: every workspace by name, the selected one, and the environment variable
/// that overrides the selection, if one does.
#[derive(Debug, Serialize)]
pub struct WorkspaceList {
    pub workspaces: Vec<String>,
    pub selected: String,
    pub overridden_by: Option<String>,
}

/// `workspace show`, and `workspace pin` and `unpin`: the workspace and its revision pin
/// (`null`: not pinned).
#[derive(Debug, Serialize)]
pub struct WorkspaceShow {
    pub workspace: String,
    pub pin: Option<WorkspacePin>,
}

#[derive(Debug, Serialize)]
pub struct WorkspacePin {
    pub commit: String,
    pub advance: bool,
}

/// `workspace new`, `select` and `delete`: the workspace, and what the command did to it.
#[derive(Debug, Serialize)]
pub struct WorkspaceChange {
    pub workspace: String,
    pub created: bool,
    pub selected: bool,
    pub deleted: bool,
}

/// `providers`: each provider the configuration requires.
#[derive(Debug, Serialize)]
pub struct Providers {
    pub providers: Vec<ProviderEntry>,
}

#[derive(Debug, Serialize)]
pub struct ProviderEntry {
    /// The provider's address, as the lock file names it.
    pub address: String,
    /// None: any version.
    pub constraint: Option<String>,
    /// None: not installed (not in the lock file).
    pub locked_version: Option<String>,
}

/// `drift`: whether anything drifted, and each drifted instance as plan JSON's
/// `resource_drift` lists one. The exit code (2 on drift) is unchanged.
#[derive(Debug, Serialize)]
pub struct Drift {
    pub has_drift: bool,
    pub resource_drift: Vec<DriftEntry>,
    /// The instances whose refresh failed (warned on stderr), so not compared.
    pub refresh_failed: Vec<String>,
}

/// One entry of `resource_drift`, with oxid's `reason`.
#[derive(Debug, Serialize)]
pub struct DriftEntry {
    pub address: String,
    pub mode: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<serde_json::Value>,
    /// None for an instance that is only in the configuration.
    pub provider_name: Option<String>,
    pub change: DriftChange,
    /// `changed_outside` (`update`), `deleted_outside` (`delete`), `not_in_configuration`
    /// (`delete`) or `not_in_state` (`create`).
    pub reason: &'static str,
    /// For `changed_outside`, each attribute that differs; otherwise empty.
    pub attributes: Vec<DriftAttribute>,
}

/// `resource_drift`'s `change` without `before` and `after`: whole objects would carry values
/// the text output never shows; the masked attributes are in [`DriftEntry::attributes`].
#[derive(Debug, Serialize)]
pub struct DriftChange {
    pub actions: Vec<&'static str>,
}

/// One drifted attribute by its dotted path, with its values as the text output shows them
/// (masked by `masked_at`, never rebuilt from the raw diff).
#[derive(Debug, Serialize)]
pub struct DriftAttribute {
    pub path: String,
    pub before: String,
    pub after: String,
}

/// `import tfstate [PATH|-]`.
#[derive(Debug, Serialize)]
pub struct ImportTfstate {
    pub imported: usize,
    pub skipped: usize,
    pub warnings: Vec<String>,
    /// What the import kept of the state it read (design 0010, 7).
    pub fidelity: crate::migration::fidelity::FidelityReport,
}

/// `sync`: what the sync wrote into the workspace.
#[derive(Debug, Serialize)]
pub struct Sync {
    pub workspace: String,
    pub updated: usize,
    pub added: usize,
    pub removed: usize,
    /// What the sync kept of the state it read (design 0010, 7).
    pub fidelity: crate::migration::fidelity::FidelityReport,
}

/// `import resource ADDRESS ID`.
#[derive(Debug, Serialize)]
pub struct ImportResource {
    pub address: String,
    pub id: String,
}

/// `init`: each provider and how it was installed, and the Terraform state imported, if any.
/// Module installation and warnings (the lock file, the git-ignore hint) go to stderr, as all
/// of a `--json` command's text does. A provider that failed fails init, each error in the
/// error document's `details.failed`.
#[derive(Debug, Serialize)]
pub struct Init {
    pub providers: Vec<InitProvider>,
    pub imported_state: Option<InitImport>,
}

#[derive(Debug, Serialize)]
pub struct InitProvider {
    pub source: String,
    /// `installed` (downloaded), `local` (from a local directory), `cached` or
    /// `dev_override`.
    pub status: &'static str,
    pub path: String,
}

/// The Terraform state `init` found and imported into the new workspace.
#[derive(Debug, Serialize)]
pub struct InitImport {
    pub source: String,
    pub imported: usize,
    pub skipped: usize,
    /// What the import kept of the state it read (design 0010, 7).
    pub fidelity: crate::migration::fidelity::FidelityReport,
}

/// `refresh`: the instances the refresh read again and kept, and those the providers reported
/// gone (removed from state).
#[derive(Debug, Serialize)]
pub struct Refresh {
    pub refreshed: Vec<String>,
    pub removed: Vec<String>,
}

/// `show --json` with no plan file: the state in OpenTofu's `show -json` format, printed as it
/// is (not in a [`Document`]). An empty state is `{"format_version": "1.0"}`, as tofu prints.
/// An OpenTofu format, so like `tofu show -json` and plan JSON it holds sensitive values in
/// plain text, marked in `sensitive_values`; oxid's own payloads above always mask them.
#[derive(Debug, Serialize)]
pub struct ShowState {
    /// `"1.0"`.
    pub format_version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terraform_version: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<StateValues>,
}

impl ShowState {
    /// The document of a state: `terraform_version` only beside `values`, as tofu writes it.
    pub fn new(values: Option<StateValues>) -> Self {
        let empty = |v: &StateValues| {
            v.outputs.is_empty() && v.root_module.as_object().is_none_or(|m| m.is_empty())
        };
        let values = values.filter(|v| !empty(v));
        ShowState {
            format_version: "1.0",
            terraform_version: values
                .is_some()
                .then_some(crate::config::loader::OPENTOFU_LANGUAGE_VERSION),
            values,
        }
    }
}

/// `values`: the root outputs and the module tree, built by the code that writes plan
/// JSON's `prior_state`.
#[derive(Debug, Serialize)]
pub struct StateValues {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub outputs: BTreeMap<String, serde_json::Value>,
    pub root_module: serde_json::Value,
}
