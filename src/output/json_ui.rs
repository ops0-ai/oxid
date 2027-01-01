//! The machine-readable UI of `plan -json`, `apply -json` and `destroy -json`: OpenTofu's
//! JSON UI (version 1.2), one JSON object per line on stdout. While it is on, everything
//! else oxid prints to stdout is discarded; stderr is unchanged.

use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Result};
use serde::Serialize;
use serde_json::Value as Json;

use crate::executor::engine::{ApplySummary, PlanSummary, PlannedChange, ResourceAction};
use crate::output::formatter::read_in_plan;

/// The JSON UI version these messages follow (OpenTofu 1.11's).
const UI_VERSION: &str = "1.2";

struct Ui {
    out: Mutex<std::fs::File>,
    /// Per instance address: the action applying it, its prior object's id, and when its
    /// current step started.
    applying: Mutex<HashMap<String, Step>>,
    /// The action and prior id each address of the plan being applied has.
    planned: Mutex<HashMap<String, (&'static str, Option<ObjectId>)>>,
    /// Drift found by the refresh, reported with the plan (address, action).
    drift: Mutex<Vec<(String, &'static str)>>,
    /// Warnings reported at the end of the operation, as OpenTofu reports its diagnostics.
    warnings: Mutex<Vec<(String, String)>>,
    /// Errors of failed instances (address, error), reported with the warnings.
    errors: Mutex<Vec<(String, String)>>,
    /// The sensitive paths of each planned new object.
    masks: Mutex<HashMap<String, Vec<String>>>,
    /// Instances whose error was noted.
    reported: Mutex<std::collections::HashSet<String>>,
    /// Objects `import` blocks wrote to state during this apply.
    imported: std::sync::atomic::AtomicUsize,
    /// The warnings of the latest `check` results ([`check_results`]).
    checks: Mutex<Vec<(String, String)>>,
    /// Ephemeral instances opened so far, each planned as `open` ([`plan`]).
    opened: Mutex<std::collections::BTreeSet<String>>,
}

/// An object's id attribute and value (`("id", "i-123")`).
type ObjectId = (String, String);

#[derive(Clone)]
struct Step {
    action: &'static str,
    start: u64,
    /// Tells this step from a later one at the same address (a replacement's create).
    seq: u64,
}

static UI: OnceLock<Ui> = OnceLock::new();

/// Whether the JSON UI is on.
pub fn enabled() -> bool {
    UI.get().is_some()
}

/// Turn the JSON UI on: stdout carries its messages only, starting with the version message.
pub fn start() -> Result<()> {
    start_to(crate::os_process::redirect_stdout(true)?)
}

/// Turn the JSON UI on, writing its messages to `out` (stdout is left as it is): [`start`]
/// once stdout is set apart, and tests.
#[doc(hidden)]
pub fn start_to(out: std::fs::File) -> Result<()> {
    let ui = Ui {
        out: Mutex::new(out),
        applying: Default::default(),
        planned: Default::default(),
        drift: Default::default(),
        warnings: Default::default(),
        errors: Default::default(),
        masks: Default::default(),
        reported: Default::default(),
        imported: Default::default(),
        checks: Default::default(),
        opened: Default::default(),
    };
    if UI.set(ui).is_err() {
        bail!("the JSON UI is already on");
    }
    let version = env!("CARGO_PKG_VERSION");
    emit(
        "info",
        &format!("oxid {version}"),
        "version",
        &[("oxid", js(version)), ("ui", js(UI_VERSION))],
    );
    Ok(())
}

fn js<T: Serialize + ?Sized>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "null".into())
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Write one message: `@level`, `@message`, `@module`, `@timestamp`, `type` and `fields` (each
/// already JSON), keys sorted as OpenTofu's logger writes them.
fn emit(level: &str, message: &str, kind: &str, fields: &[(&str, String)]) {
    let Some(ui) = UI.get() else {
        return;
    };
    let mut all: Vec<(&str, String)> = vec![
        ("@level", js(level)),
        ("@message", js(message)),
        ("@module", js("oxid.ui")),
        ("@timestamp", js(&timestamp())),
        ("type", js(kind)),
    ];
    all.extend(fields.iter().cloned());
    all.sort_by(|a, b| a.0.cmp(b.0));
    let body: Vec<String> = all.iter().map(|(k, v)| format!("{}:{v}", js(k))).collect();
    let mut out = lock(&ui.out);
    let _ = writeln!(out, "{{{}}}", body.join(","));
    let _ = out.flush();
}

/// Local time with microseconds and the UTC offset (`Z` at UTC), as OpenTofu writes it.
fn timestamp() -> String {
    let now = chrono::Local::now();
    let t = now.format("%Y-%m-%dT%H:%M:%S%.6f").to_string();
    match now.offset().local_minus_utc() {
        0 => format!("{t}Z"),
        _ => format!("{t}{}", now.format("%:z")),
    }
}

// ─── Resource addresses ──────────────────────────────────────────────────────

/// OpenTofu's `ResourceAddr` of an instance address.
#[derive(Serialize)]
struct ResourceAddr {
    addr: String,
    module: String,
    resource: String,
    implied_provider: String,
    resource_type: String,
    resource_name: String,
    resource_key: Json,
}

fn resource_addr(address: &str) -> ResourceAddr {
    use crate::config::address::{ephemeral_as_data, Address, Key};
    let parsed = Address::parse(address).or_else(|e| {
        ephemeral_as_data(address)
            .ok_or(e)
            .and_then(|d| Address::parse(&d))
    });
    match parsed {
        Ok(a) => {
            let resource = match a.module.is_empty() {
                true => address.to_string(),
                false => address[a.module.len() + 1..].to_string(),
            };
            ResourceAddr {
                addr: address.to_string(),
                implied_provider: a.type_.split('_').next().unwrap_or_default().to_string(),
                resource_key: match &a.key {
                    Some(Key::Int(i)) => Json::from(*i),
                    Some(Key::Str(s)) => Json::from(s.as_str()),
                    None => Json::Null,
                },
                module: a.module,
                resource,
                resource_type: a.type_,
                resource_name: a.name,
            }
        }
        Err(_) => ResourceAddr {
            addr: address.to_string(),
            module: String::new(),
            resource: address.to_string(),
            implied_provider: String::new(),
            resource_type: String::new(),
            resource_name: String::new(),
            resource_key: Json::Null,
        },
    }
}

/// OpenTofu's `ObjectValueID`: `id` if the object has a known string `id`, else `name` if it
/// has no `id` at all. A sensitive value is never shown (`masked`: its marked paths).
fn object_id(state: Option<&Json>, masked: &[String]) -> Option<(String, String)> {
    let obj = state?.as_object()?;
    let pick = |k: &str| -> Option<(String, String)> {
        if masked.iter().any(|m| m == k) {
            return None;
        }
        obj.get(k)?.as_str().map(|v| (k.to_string(), v.to_string()))
    };
    match obj.contains_key("id") {
        true => pick("id"),
        false => pick("name"),
    }
}

/// OpenTofu's `ObjectValueIDOrName` (what `Destroying... [id=…]` shows).
fn object_id_or_name(state: Option<&Json>, masked: &[String]) -> Option<(String, String)> {
    object_id(state, masked).or_else(|| {
        let obj = state?.as_object()?;
        if obj.contains_key("name") || masked.iter().any(|m| m == "tags") {
            return None;
        }
        let tags = obj.get("tags")?.as_object()?;
        ["name", "Name"].into_iter().find_map(|k| {
            tags.get(k)?
                .as_str()
                .map(|v| (format!("tags.{k}"), v.to_string()))
        })
    })
}

fn id_suffix(id: &Option<(String, String)>) -> String {
    match id {
        Some((k, v)) if !v.is_empty() => format!(" [{k}={v}]"),
        _ => String::new(),
    }
}

// ─── Plan ────────────────────────────────────────────────────────────────────

/// The `change.action` of a planned change (OpenTofu's `ChangeAction`).
fn change_action(c: &PlannedChange) -> &'static str {
    match c.action {
        ResourceAction::Create => "create",
        ResourceAction::Update => "update",
        ResourceAction::Delete => "delete",
        ResourceAction::Replace => "replace",
        ResourceAction::Read => "read",
        ResourceAction::Forget => "remove",
        ResourceAction::NoOp if c.moved_from.is_some() => "move",
        ResourceAction::NoOp if c.importing.is_some() => "import",
        ResourceAction::NoOp => "noop",
    }
}

/// OpenTofu's `ChangeReason` for oxid's `action_reason` (plan JSON's).
fn change_reason(why: Option<&str>) -> Option<&'static str> {
    Some(match why? {
        "replace_because_tainted" => "tainted",
        "replace_by_request" => "requested",
        "replace_by_triggers" => "replace_triggered_by",
        "replace_because_cannot_update" => "cannot_update",
        "delete_because_no_resource_config" => "delete_because_no_resource_config",
        "delete_because_wrong_repetition" => "delete_because_wrong_repetition",
        "delete_because_count_index" => "delete_because_count_index",
        "delete_because_enabled_false" => "delete_because_enabled_false",
        "delete_because_each_key" => "delete_because_each_key",
        "delete_because_no_module" => "delete_because_no_module",
        "delete_because_no_move_target" => "delete_because_no_move_target",
        "read_because_config_unknown" => "read_because_config_unknown",
        "read_because_dependency_pending" => "read_because_dependency_pending",
        "read_because_check_nested" => "read_because_check_nested",
        _ => "unknown",
    })
}

#[derive(Serialize)]
struct Change {
    resource: ResourceAddr,
    #[serde(skip_serializing_if = "Option::is_none")]
    previous_resource: Option<ResourceAddr>,
    action: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    importing: Option<crate::executor::engine::Importing>,
}

/// Note drift the refresh found in `address` (`update`, or `delete`: gone), reported with the
/// plan.
pub fn record_drift(address: &str, action: &'static str) {
    if let Some(ui) = UI.get() {
        lock(&ui.drift).push((address.to_string(), action));
    }
}

/// The drift noted so far, in OpenTofu's order of instances.
fn drift(ui: &Ui) {
    let mut drift = std::mem::take(&mut *lock(&ui.drift));
    drift.sort_by_cached_key(|(a, _)| crate::output::formatter::tofu_order(a));
    for (address, action) in drift {
        let change = Change {
            resource: resource_addr(&address),
            previous_resource: None,
            action,
            reason: None,
            importing: None,
        };
        emit(
            "info",
            &format!("{address}: Drift detected ({action})"),
            "resource_drift",
            &[("change", js(&change))],
        );
    }
}

/// Note a warning, reported as a diagnostic when the operation ends ([`flush_warnings`]).
pub fn warn_later(summary: &str, detail: &str) {
    if let Some(ui) = UI.get() {
        lock(&ui.warnings).push((summary.to_string(), detail.to_string()));
    }
}

/// Report the diagnostics noted so far: warnings, then errors of failed instances.
pub fn flush_warnings() {
    let Some(ui) = UI.get() else {
        return;
    };
    let warnings = std::mem::take(&mut *lock(&ui.warnings));
    let checks = std::mem::take(&mut *lock(&ui.checks));
    for (summary, detail) in warnings.into_iter().chain(checks) {
        diagnostic("warning", &summary, &detail, None);
    }
    let errors = std::mem::take(&mut *lock(&ui.errors));
    // A failed instance of an apply or a destroy (`fail_later`): its run's code.
    for (address, error) in errors {
        let (summary, detail) = split_error(&error);
        coded_diagnostic(
            "error",
            &summary,
            &detail,
            Some(&address),
            Some("apply_failed"),
        );
    }
}

fn fail_later(address: &str, error: &str) {
    if let Some(ui) = UI.get() {
        let mut reported = lock(&ui.reported);
        if reported.insert(address.to_string()) {
            lock(&ui.errors).push((address.to_string(), error.to_string()));
        }
    }
}

/// Note each failed instance of an apply not reported yet (a failure found after its step
/// ended, such as a replacement's old object left behind), for [`flush_warnings`].
pub fn failures(results: &[crate::dag::walker::NodeResult]) {
    for r in results {
        if let crate::dag::walker::NodeStatus::Failed(e) = &r.status {
            fail_later(old_object(&r.address).0, e);
        }
    }
}

/// A diagnostic message (`severity`: `error` or `warning`).
pub fn diagnostic(severity: &str, summary: &str, detail: &str, address: Option<&str>) {
    coded_diagnostic(severity, summary, detail, address, None)
}

/// A diagnostic with oxid's stable error `code` (design 0007, 5.12) beside OpenTofu's keys.
fn coded_diagnostic(
    severity: &str,
    summary: &str,
    detail: &str,
    address: Option<&str>,
    code: Option<&str>,
) {
    coded_diagnostic_with(severity, summary, detail, address, code, None, None)
}

/// As [`coded_diagnostic`], with the error's next step and the refusal's `details` (team-trust
/// T1: an agent reads them where it already reads the error).
fn coded_diagnostic_with(
    severity: &str,
    summary: &str,
    detail: &str,
    address: Option<&str>,
    code: Option<&str>,
    next: Option<&str>,
    details: Option<&serde_json::Value>,
) {
    #[derive(Serialize)]
    struct Diagnostic<'a> {
        severity: &'a str,
        summary: &'a str,
        detail: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        address: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        details: Option<&'a serde_json::Value>,
    }
    let (level, word) = match severity {
        "warning" => ("warn", "Warning"),
        _ => ("error", "Error"),
    };
    emit(
        level,
        &format!("{word}: {summary}"),
        "diagnostic",
        &[(
            "diagnostic",
            js(&Diagnostic {
                severity,
                summary,
                detail,
                address,
                code,
                next,
                details,
            }),
        )],
    );
}

/// An error as a diagnostic (see [`split_error`]), with its code.
pub fn error(e: &anyhow::Error) {
    let text = crate::executor::eval::mask_run_secrets(&format!("{e:#}"));
    let (summary, detail) = split_error(&text);
    let error = crate::cli_json::ErrorObject::from_error(e);
    let details = error.details.as_ref();
    let next = Some(error.next);
    coded_diagnostic_with(
        "error",
        &summary,
        &detail,
        None,
        Some(error.code),
        next,
        details,
    );
}

/// A diagnostic's summary and detail from an error's text: a provider's own diagnostic
/// (`…Provider errors:\n<summary>: <detail>`) as the provider gave it, else the first line and
/// the rest.
pub fn split_error(text: &str) -> (String, String) {
    // `<address>: Resource postcondition failed: <message>`: OpenTofu's summary and detail.
    for kind in [
        "Resource precondition failed",
        "Resource postcondition failed",
    ] {
        if let Some((_, message)) = text.split_once(&format!(": {kind}: ")) {
            return (kind.to_string(), message.trim().to_string());
        }
    }
    if let Some((_, provider)) = text.split_once("Provider errors:\n") {
        let (first, more) = provider.split_once('\n').unwrap_or((provider, ""));
        let (summary, detail) = first.split_once(": ").unwrap_or((first, ""));
        let detail = [detail, more.trim()]
            .into_iter()
            .filter(|d| !d.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        return (summary.to_string(), detail);
    }
    match text.split_once('\n') {
        Some((s, d)) => (s.to_string(), d.trim().to_string()),
        None => (text.to_string(), String::new()),
    }
}

/// What OpenTofu reports of a plan: drift, each planned change, the change summary and the
/// root module's output changes.
/// `saved`: a saved plan being applied, of which only the changes are reported, as OpenTofu
/// reports it.
pub fn plan(plan: &PlanSummary, saved: bool) {
    let Some(ui) = UI.get() else {
        return;
    };
    drift(ui);
    // Each ephemeral instance the plan opened is planned as `open`, as OpenTofu 1.11.5 does.
    let opened: Vec<String> = lock(&ui.opened).iter().cloned().collect();
    let mut changes: Vec<(&str, Option<&PlannedChange>)> = (plan.changes.iter())
        .map(|c| (c.address.as_str(), Some(c)))
        .chain(opened.iter().map(|a| (a.as_str(), None)))
        .collect();
    changes.sort_by_cached_key(|(a, _)| crate::output::formatter::tofu_order(a));
    for (address, c) in changes {
        let Some(c) = c else {
            let change = Change {
                resource: resource_addr(address),
                previous_resource: None,
                action: "open",
                reason: None,
                importing: None,
            };
            let msg = format!("{address}: Plan to open");
            emit("info", &msg, "planned_change", &[("change", js(&change))]);
            continue;
        };
        let action = change_action(c);
        // Data sources read during the plan are not changes.
        // A saved plan's import that changes nothing is not reported, as OpenTofu applies it.
        if action == "noop" || (saved && action == "import") || read_in_plan(c) {
            continue;
        }
        let change = Change {
            resource: resource_addr(&c.address),
            previous_resource: c.moved_from.as_deref().map(resource_addr),
            action,
            reason: change_reason(c.action_reason.as_deref()),
            importing: c.importing.clone(),
        };
        emit(
            "info",
            &format!("{}: Plan to {action}", c.address),
            "planned_change",
            &[("change", js(&change))],
        );
    }
    if saved {
        return;
    }
    let forget_prior = plan.changes.iter().filter(|c| c.forget_prior).count();
    change_summary(
        "plan",
        plan.imports,
        plan.creates + plan.replaces,
        plan.updates,
        plan.deletes + plan.replaces - forget_prior,
        plan.forgets + forget_prior,
    );
    if !plan.outputs.is_empty() {
        #[derive(Serialize)]
        struct Output {
            sensitive: bool,
            action: &'static str,
        }
        let outputs: std::collections::BTreeMap<&str, Output> = (plan.outputs.iter())
            .map(|o| {
                let action = match o.action {
                    ResourceAction::Create => "create",
                    ResourceAction::Update => "update",
                    ResourceAction::Delete => "delete",
                    _ => "noop",
                };
                let output = Output {
                    sensitive: o.sensitive,
                    action,
                };
                (o.name.as_str(), output)
            })
            .collect();
        emit(
            "info",
            &format!("Outputs: {}", outputs.len()),
            "outputs",
            &[("outputs", js(&outputs))],
        );
    }
}

/// What OpenTofu reports of a destroy plan: `deletes` (address, prior object) planned to be
/// destroyed, `forgets` removed from state only, `outputs` (name, sensitive) removed. The
/// deletes are what the walk then applies.
pub fn destroy_plan(
    deletes: &[(String, Option<Json>)],
    forgets: &[String],
    outputs: &[(String, bool)],
) {
    let Some(ui) = UI.get() else {
        return;
    };
    drift(ui);
    let mut all: Vec<(&str, &'static str)> = (deletes.iter().map(|(a, _)| (a.as_str(), "delete")))
        .chain(forgets.iter().map(|a| (a.as_str(), "remove")))
        .collect();
    all.sort_by_cached_key(|(a, _)| crate::output::formatter::tofu_order(a));
    for (address, action) in all {
        let change = Change {
            resource: resource_addr(address),
            previous_resource: None,
            action,
            reason: None,
            importing: None,
        };
        emit(
            "info",
            &format!("{address}: Plan to {action}"),
            "planned_change",
            &[("change", js(&change))],
        );
    }
    change_summary("plan", 0, 0, 0, deletes.len(), forgets.len());
    if !outputs.is_empty() {
        #[derive(Serialize)]
        struct Output {
            sensitive: bool,
            action: &'static str,
        }
        let shown: std::collections::BTreeMap<&str, Output> = (outputs.iter())
            .map(|(n, sensitive)| {
                let o = Output {
                    sensitive: *sensitive,
                    action: "delete",
                };
                (n.as_str(), o)
            })
            .collect();
        emit(
            "info",
            &format!("Outputs: {}", shown.len()),
            "outputs",
            &[("outputs", js(&shown))],
        );
    }
    let mut planned = lock(&ui.planned);
    for (address, prior) in deletes {
        planned.insert(
            address.clone(),
            ("delete", object_id_or_name(prior.as_ref(), &[])),
        );
    }
}

fn change_summary(
    operation: &str,
    import: usize,
    add: usize,
    change: usize,
    remove: usize,
    forget: usize,
) {
    #[derive(Serialize)]
    struct Changes<'a> {
        add: usize,
        change: usize,
        import: usize,
        remove: usize,
        forget: usize,
        operation: &'a str,
    }
    let forgotten = |future: bool| match (forget, future) {
        (0, _) => ".".to_string(),
        (n, true) => format!(", {n} to forget."),
        (n, false) => format!(", {n} forgotten."),
    };
    // As OpenTofu: only when something is imported.
    let imports = |future: bool| match (import, future) {
        (0, _) => String::new(),
        (n, true) => format!("{n} to import, "),
        (n, false) => format!("{n} imported, "),
    };
    // An interrupt (Ctrl-C) or lost locks stopped the run, as `ApplySummary` says.
    let done = match crate::state::lock::stop_sent() {
        true => "interrupted.",
        false => "complete!",
    };
    let message = match operation {
        "plan" => format!(
            "Plan: {}{add} to add, {change} to change, {remove} to destroy{}",
            imports(true),
            forgotten(true)
        ),
        "destroy" => format!("Destroy {done} Resources: {remove} destroyed."),
        _ => format!(
            "Apply {done} Resources: {}{add} added, {change} changed, {remove} destroyed{}",
            imports(false),
            forgotten(false)
        ),
    };
    let changes = Changes {
        add,
        change,
        import,
        remove,
        forget,
        operation,
    };
    emit(
        "info",
        &message,
        "change_summary",
        &[("changes", js(&changes))],
    );
}

/// The summary of a destroy that had nothing to destroy.
pub fn destroy_nothing() {
    if enabled() {
        change_summary("destroy", 0, 0, 0, 0, 0);
    }
}

/// The summary of an apply or destroy (`None`: nothing changed), after its warnings.
pub fn apply_summary(summary: Option<&ApplySummary>) {
    if !enabled() {
        return;
    }
    flush_warnings();
    let imported = UI.get().map_or(0, |ui| ui.imported.load(Ordering::Relaxed));
    match summary {
        Some(s) => change_summary(
            if s.is_destroy { "destroy" } else { "apply" },
            imported,
            s.added,
            s.changed,
            s.destroyed,
            s.forgotten,
        ),
        None => change_summary("apply", imported, 0, 0, 0, 0),
    }
}

/// An error already reported as JSON messages (failed resources): the command fails with
/// no further diagnostic.
#[derive(Debug)]
pub struct Reported;

impl std::fmt::Display for Reported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("errors were reported above")
    }
}

impl std::error::Error for Reported {}

/// The root module's outputs after an apply: (name, sensitive, cty type, value).
pub fn outputs(values: &[(String, bool, Json, Json)]) {
    #[derive(Serialize)]
    struct Output<'a> {
        sensitive: bool,
        #[serde(rename = "type")]
        ty: &'a Json,
        #[serde(skip_serializing_if = "Option::is_none")]
        value: Option<&'a Json>,
    }
    let outputs: std::collections::BTreeMap<&str, Output> = (values.iter())
        .map(|(name, sensitive, ty, value)| {
            let output = Output {
                sensitive: *sensitive,
                ty,
                value: (!sensitive).then_some(value),
            };
            (name.as_str(), output)
        })
        .collect();
    emit(
        "info",
        &format!("Outputs: {}", outputs.len()),
        "outputs",
        &[("outputs", js(&outputs))],
    );
}

// ─── Hooks ───────────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct Hook<'a> {
    resource: ResourceAddr,
    #[serde(skip_serializing_if = "Option::is_none")]
    action: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id_key: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id_value: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    elapsed_seconds: Option<u64>,
}

fn hook(
    kind: &str,
    message: String,
    address: &str,
    action: Option<&str>,
    id: &Option<(String, String)>,
    elapsed: Option<u64>,
) {
    let id = id.as_ref().filter(|(_, v)| !v.is_empty());
    let h = Hook {
        resource: resource_addr(address),
        action,
        id_key: id.map(|(k, _)| k.as_str()),
        id_value: id.map(|(_, v)| v.as_str()),
        elapsed_seconds: elapsed,
    };
    emit("info", &message, kind, &[("hook", js(&h))]);
}

/// `refresh_start` for a managed resource refreshed from `prior`.
/// `masked`: its sensitive paths (an id among them is not shown, as in OpenTofu).
pub fn refresh_start(address: &str, prior: &Json, masked: &[String]) {
    if enabled() {
        let id = object_id(Some(prior), masked);
        let msg = format!("{address}: Refreshing state...{}", id_suffix(&id));
        hook("refresh_start", msg, address, None, &id, None);
    }
}

/// `refresh_complete`, with the refreshed object (`None`: gone).
pub fn refresh_complete(address: &str, refreshed: Option<&Json>, masked: &[String]) {
    if enabled() {
        let id = object_id(refreshed, masked);
        let msg = format!("{address}: Refresh complete{}", id_suffix(&id));
        hook("refresh_complete", msg, address, None, &id, None);
    }
}

/// An ephemeral resource instance's open, renew or close.
#[derive(Debug, Clone, Copy)]
pub enum EphemeralOp {
    Open,
    Renew,
    Close,
}

/// OpenTofu 1.11.5's `ephemeral_action_started` / `_complete` message (`Msg`, as it names it).
fn ephemeral_hook(kind: &str, address: &str, msg: &str) {
    #[derive(Serialize)]
    struct Ephemeral<'a> {
        resource: ResourceAddr,
        #[serde(rename = "Msg")]
        msg: &'a str,
    }
    let h = Ephemeral {
        resource: resource_addr(address),
        msg,
    };
    emit(
        "info",
        &format!("{address}: {msg}"),
        kind,
        &[("hook", js(&h))],
    );
}

/// `ephemeral_action_started`: `Opening...`, `Renewing...` or `Closing...`.
pub fn ephemeral_start(address: &str, op: EphemeralOp) {
    if !enabled() {
        return;
    }
    let msg = match op {
        EphemeralOp::Open => "Opening...",
        EphemeralOp::Renew => "Renewing...",
        EphemeralOp::Close => "Closing...",
    };
    ephemeral_hook("ephemeral_action_started", address, msg);
}

/// `ephemeral_action_complete` once the call succeeded. A failed one has no message of its own
/// (OpenTofu 1.11.5 has no errored type): its error is the diagnostic.
pub fn ephemeral_complete(address: &str, op: EphemeralOp) {
    let Some(ui) = UI.get() else {
        return;
    };
    let msg = match op {
        EphemeralOp::Open => {
            lock(&ui.opened).insert(address.to_string());
            "Open complete"
        }
        EphemeralOp::Renew => "Renew complete",
        EphemeralOp::Close => "Close complete",
    };
    ephemeral_hook("ephemeral_action_complete", address, msg);
}

// ─── Provisioners, imports, checks, refresh-only (design 0007; filled by track D) ─

/// A provisioner's hook message, as OpenTofu 1.11.5 writes it (`output`: a progress line's).
fn provision_hook(
    kind: &str,
    message: String,
    address: &str,
    provisioner: &str,
    line: Option<&str>,
) {
    #[derive(Serialize)]
    struct Provision<'a> {
        resource: ResourceAddr,
        provisioner: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        output: Option<&'a str>,
    }
    let h = Provision {
        resource: resource_addr(address),
        provisioner,
        output: line,
    };
    emit("info", &message, kind, &[("hook", js(&h))]);
}

/// `provision_start`: `provisioner` (`local-exec`) starts on `address`.
pub fn provision_start(address: &str, provisioner: &str) {
    if enabled() {
        let msg = format!("{address}: Provisioning with '{provisioner}'...");
        provision_hook("provision_start", msg, address, provisioner, None);
    }
}

/// `provision_progress`: the provisioner's output (already masked or suppressed), one message
/// per line that is not blank, without its trailing spaces, as OpenTofu splits it.
pub fn provision_progress(address: &str, provisioner: &str, output: &str) {
    if !enabled() {
        return;
    }
    for line in crate::output::formatter::output_lines(output) {
        let msg = format!("{address}: ({provisioner}): {line}");
        provision_hook("provision_progress", msg, address, provisioner, Some(line));
    }
}

/// `provision_complete`.
pub fn provision_complete(address: &str, provisioner: &str) {
    if enabled() {
        let msg = format!("{address}: ({provisioner}) Provisioning complete");
        provision_hook("provision_complete", msg, address, provisioner, None);
    }
}

/// `provision_errored` (also when `on_failure = continue` lets the apply go on).
pub fn provision_errored(address: &str, provisioner: &str) {
    if enabled() {
        let msg = format!("{address}: ({provisioner}) Provisioning errored");
        provision_hook("provision_errored", msg, address, provisioner, None);
    }
}

/// An `import` block's object is being written to state at apply (`id`: the provider's id).
/// OpenTofu 1.11.5's JSON UI reports nothing here: `apply -json` of an import-only plan has
/// only its summary.
pub fn import_start(address: &str, id: &str) {
    let _ = (address, id);
}

/// The imported object at `address` was saved: counted in the apply's summary (`N imported`).
pub fn import_complete(address: &str, id: &str) {
    let _ = (address, id);
    if let Some(ui) = UI.get() {
        ui.imported.fetch_add(1, Ordering::Relaxed);
    }
}

/// The `check` blocks' results, after the plan or the apply: OpenTofu's warnings, reported
/// with the other diagnostics ([`flush_warnings`]). Results given again replace those not
/// reported yet: an apply reports only the checks after it, as OpenTofu does, not the plan's.
// shortcut: no `range` or `snippet` (a `CheckResult` has no source location); add them once
// it carries the assertion's.
pub fn check_results(checks: &[crate::executor::engine::CheckResult]) {
    if let Some(ui) = UI.get() {
        *lock(&ui.checks) = crate::output::formatter::check_warnings(checks);
    }
}

/// A refresh-only plan's drift (its `refreshed` changes), reported with the drift the refresh
/// noted ([`plan`]), once each; nothing for any other plan.
pub fn refresh_only_drift(plan: &PlanSummary) {
    let Some(ui) = UI.get().filter(|_| plan.refresh_only) else {
        return;
    };
    let mut drift = lock(&ui.drift);
    for c in (plan.changes.iter()).filter(|c| crate::output::formatter::drifted(c)) {
        if !drift.iter().any(|(a, _)| *a == c.address) {
            let action = if c.refreshed_gone { "delete" } else { "update" };
            drift.push((c.address.clone(), action));
        }
    }
}

/// Seconds since the epoch, rounded as OpenTofu rounds hook times.
fn now_rounded() -> u64 {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    (d.as_millis() as u64 + 500) / 1000
}

/// Go's `time.Duration` text of whole seconds (`0s`, `1m5s`, `1h0m0s`).
fn go_duration(secs: u64) -> String {
    match (secs / 3600, secs / 60 % 60, secs % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m{s}s"),
        (h, m, s) => format!("{h}h{m}m{s}s"),
    }
}

fn start_verb(action: &str) -> &'static str {
    match action {
        "create" => "Creating",
        "update" => "Modifying",
        "delete" => "Destroying",
        "read" => "Refreshing",
        "replace" => "Replacing",
        "remove" => "Removing",
        _ => "Applying",
    }
}

fn noun(action: &str) -> &'static str {
    match action {
        "create" => "Creation",
        "update" => "Modifications",
        "delete" => "Destruction",
        "read" => "Refresh",
        "replace" => "Replacement",
        "remove" => "Removal",
        _ => "Apply",
    }
}

/// The plan being applied: each change's apply action and its prior object's id.
pub fn set_applying(plan: &PlanSummary) {
    let Some(ui) = UI.get() else {
        return;
    };
    // This apply's imports are counted from here.
    ui.imported.store(0, Ordering::Relaxed);
    let mut planned = lock(&ui.planned);
    for c in &plan.changes {
        let action = match &c.action {
            ResourceAction::Delete => "delete",
            ResourceAction::Create => "create",
            ResourceAction::Update => "update",
            // Read during the plan: not read again.
            _ if read_in_plan(c) => continue,
            ResourceAction::Read => "read",
            // As OpenTofu applies them: the old object destroyed first, unless it is created
            // first (create_before_destroy) or forgotten.
            ResourceAction::Replace if c.create_before_destroy || c.forget_prior => "create",
            ResourceAction::Replace => "delete",
            _ => continue,
        };
        let masked = &c.sensitive_attrs;
        let id = object_id_or_name(c.prior_state.as_ref(), masked);
        planned.insert(c.address.clone(), (action, id));
        lock(&ui.masks).insert(c.address.clone(), c.new_sensitive.clone());
    }
}

/// The instance a walk node acts on, and whether the node destroys a replacement's old object
/// (` (deposed object)`: a create_before_destroy's; ` (destroy)`: a delete-then-create's,
/// destroyed by a node of its own).
fn old_object(address: &str) -> (&str, bool) {
    match (address.strip_suffix(" (deposed object)")).or(address.strip_suffix(" (destroy)")) {
        Some(a) => (a, true),
        None => (address, false),
    }
}

/// `apply_start` for the instance at `address` (a walk node; see [`old_object`] for the
/// nodes that destroy a replacement's old object). `data`: a data source read at apply.
pub fn apply_start(address: &str, data: bool) {
    let Some(ui) = UI.get() else {
        return;
    };
    let (address, deposed) = old_object(address);
    let (action, id) = match lock(&ui.planned).get(address) {
        // Not a planned change (a data source read during the plan): not reported again.
        None => return,
        _ if data => ("read", None),
        Some((_, id)) if deposed => ("delete", id.clone()),
        Some((action, id)) => (*action, id.clone()),
    };
    begin(
        ui,
        address,
        action,
        if action == "create" { None } else { id },
    );
}

fn begin(ui: &Ui, address: &str, action: &'static str, id: Option<(String, String)>) {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let step = Step {
        action,
        start: now_rounded(),
        seq,
    };
    lock(&ui.applying).insert(address.to_string(), step);
    let msg = format!("{address}: {}...{}", start_verb(action), id_suffix(&id));
    hook("apply_start", msg, address, Some(action), &id, None);
    // `apply_progress` every 10 seconds while this step runs, as OpenTofu's per-resource timer.
    if let Ok(rt) = tokio::runtime::Handle::try_current() {
        let address = address.to_string();
        rt.spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                let Some(ui) = UI.get() else {
                    return;
                };
                let Some(step) = lock(&ui.applying).get(&address).cloned() else {
                    return;
                };
                if step.seq != seq {
                    return;
                }
                progress(&address, &step);
            }
        });
    }
}

fn progress(address: &str, step: &Step) {
    let elapsed = now_rounded().saturating_sub(step.start);
    let msg = format!(
        "{address}: Still {}... [{} elapsed]",
        start_verb(step.action).to_lowercase(),
        go_duration(elapsed)
    );
    hook(
        "apply_progress",
        msg,
        address,
        Some(step.action),
        &None,
        Some(elapsed),
    );
}

/// A data source read starts (during plan, or at apply).
pub fn read_start(address: &str) {
    if let Some(ui) = UI.get() {
        begin(ui, address, "read", None);
    }
}

/// The old object of a delete-then-create replacement is destroyed: its creation starts.
pub fn replace_destroyed(address: &str) {
    let Some(ui) = UI.get() else {
        return;
    };
    apply_done(address, Ok(None));
    begin(ui, address, "create", None);
}

/// `apply_complete` (with the new object, `None` once destroyed) or `apply_errored`.
pub fn apply_done(address: &str, result: Result<Option<&Json>, &str>) {
    let Some(ui) = UI.get() else {
        return;
    };
    // A delete-then-create's old object destroyed by its own node: the replacement creates.
    if address.ends_with(" (destroy)") && result.is_ok() {
        if let Some(p) = lock(&ui.planned).get_mut(old_object(address).0) {
            p.0 = "create";
        }
    }
    let address = old_object(address).0;
    let Some(step) = lock(&ui.applying).remove(address) else {
        return;
    };
    let elapsed = now_rounded().saturating_sub(step.start);
    let action = step.action;
    match result {
        Ok(state) => {
            let masked = lock(&ui.masks).get(address).cloned().unwrap_or_default();
            let id = match action {
                "delete" => None,
                _ => object_id(state, &masked),
            };
            let msg = format!(
                "{address}: {} complete after {}{}",
                noun(action),
                go_duration(elapsed),
                id_suffix(&id)
            );
            hook(
                "apply_complete",
                msg,
                address,
                Some(action),
                &id,
                Some(elapsed),
            );
        }
        Err(e) => {
            let msg = format!(
                "{address}: {} errored after {}",
                noun(action),
                go_duration(elapsed)
            );
            hook(
                "apply_errored",
                msg,
                address,
                Some(action),
                &None,
                Some(elapsed),
            );
            // Empty: the error is reported where the command fails. Reported with the other
            // diagnostics when the operation ends, as OpenTofu does.
            if !e.is_empty() {
                fail_later(address, e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resource_addr_matches_opentofu() {
        let a = resource_addr("module.m[\"k\"].data.aws_ami.x[2]");
        assert_eq!(a.module, "module.m[\"k\"]");
        assert_eq!(a.resource, "data.aws_ami.x[2]");
        assert_eq!(a.implied_provider, "aws");
        assert_eq!(a.resource_key, Json::from(2));
        assert_eq!(
            resource_addr("terraform_data.d").implied_provider,
            "terraform"
        );
        assert_eq!(
            resource_addr("null_resource.a[\"x\"]").resource_key,
            Json::from("x")
        );
    }

    #[test]
    fn test_go_duration_and_ids() {
        assert_eq!(go_duration(0), "0s");
        assert_eq!(go_duration(65), "1m5s");
        assert_eq!(go_duration(3600), "1h0m0s");
        let state = serde_json::json!({"id": "i-1", "name": "n"});
        assert_eq!(
            object_id(Some(&state), &[]),
            Some(("id".into(), "i-1".into()))
        );
        assert_eq!(
            object_id(Some(&serde_json::json!({"id": null, "name": "n"})), &[]),
            None
        );
        assert_eq!(
            object_id(Some(&serde_json::json!({"name": "n"})), &[]),
            Some(("name".into(), "n".into()))
        );
        assert_eq!(object_id(Some(&state), &["id".into()]), None);
    }
}
