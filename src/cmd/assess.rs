//! `oxid migration assess` (design 0010, 6): a versioned report of whether each workspace is
//! ready to move to oxid, from static checks and, with `-check-credentials`, one read-only call
//! per backend. It starts no provider, downloads nothing, reads no state body and writes no
//! backend; the only write is the `assessed` record of a workspace oxid already holds.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::Result;

use super::bundle;
use crate::config::types::{Expression, Value as Literal, WorkspaceConfig};
use crate::migration::report::{self, Finding, Status};
use crate::state::backend::StateBackend;
use crate::state::backends::{self, Probe, Settings};
use crate::state::models::MigrationRecordRow;
use crate::state::source::Source;
use crate::{Cli, Configured};

#[derive(clap::Args)]
pub struct AssessArgs {
    /// Assess this workspace (repeatable; default: the selected one)
    #[arg(long = "workspace", value_name = "NAME")]
    pub workspaces: Vec<String>,
    /// Assess every workspace the backend holds
    #[arg(long, conflicts_with = "workspaces")]
    pub all_workspaces: bool,
    /// Backend settings (a file or KEY=VALUE, repeatable), as `oxid init -backend-config`
    #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
    pub backend_config: Vec<String>,
    /// Also make one read-only metadata call per backend, and read HCP Terraform's
    /// dependencies (GET only)
    #[arg(long)]
    pub check_credentials: bool,
    /// Write a diagnostic bundle (report, versions, masked log) to this file
    #[arg(long, value_name = "FILE")]
    pub bundle: Option<std::path::PathBuf>,
    /// Print the report as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

/// A workspace to assess or verify: the oxid workspace, the Terraform workspace it reads, and
/// the configured source.
pub struct Resolved {
    pub workspace: String,
    pub terraform_workspace: String,
    pub source: Option<crate::state::source::Source>,
}

/// The workspaces `names` (none: the selected one) name, with `backend_config`. Opens oxid's
/// database only when it exists, and never creates one.
pub async fn resolve(
    cli: &Cli,
    names: &[String],
    backend_config: &[String],
) -> Result<Vec<Resolved>> {
    let db = open_existing(cli).await?;
    let configured = crate::configured_source(Path::new(&cli.config), backend_config)?;
    resolve_with(
        cli,
        names,
        backend_config,
        configured.as_ref(),
        db.as_deref(),
    )
    .await
}

/// oxid's database when there is one (a SQLite file that exists, or a PostgreSQL schema that
/// is initialized), opened to read.
async fn open_existing(cli: &Cli) -> Result<Option<Box<dyn StateBackend>>> {
    if crate::sqlite_database(&cli.working_dir).is_some_and(|p| !p.exists()) {
        return Ok(None);
    }
    let opened = async {
        let db = crate::open_backend_as(&cli.working_dir, false, true).await?;
        db.initialize_read().await?;
        anyhow::Ok(db)
    };
    match opened.await {
        Ok(db) => Ok(Some(db)),
        Err(e) if crate::refusal(&e).is_some_and(|r| r.code == "not_initialized") => Ok(None),
        Err(e) => Err(e),
    }
}

async fn resolve_with(
    cli: &Cli,
    names: &[String],
    backend_config: &[String],
    configured: Option<&Configured>,
    db: Option<&dyn StateBackend>,
) -> Result<Vec<Resolved>> {
    let names = match names {
        [] => vec![crate::selected_workspace_name(cli)?],
        names => names.to_vec(),
    };
    // TF_WORKSPACE names the Terraform workspace of one oxid workspace (as `init`, `sync` and
    // the source check read it), not of each of several.
    let one = names.len() == 1;
    let dir = crate::config_dir(Path::new(&cli.config));
    let mut out = Vec::new();
    for name in names {
        crate::check_workspace_name(&name)?;
        let ws = match db {
            Some(db) => db.get_workspace(&name).await?,
            None => None,
        };
        let stored = match (db, &ws) {
            (Some(db), Some(ws)) => crate::stored_source(db, ws).await?.1,
            _ => None,
        };
        let terraform_workspace = match &ws {
            Some(ws) if one => crate::guard_tf_workspace(ws, stored.as_ref()),
            None if one => crate::tf_workspace(&name),
            _ => (stored.and_then(|s| s.workspace)).unwrap_or_else(|| name.clone()),
        };
        let source = configured.map(|c| Source {
            label: label(c, &terraform_workspace, dir),
            hash: c.hash(&terraform_workspace),
            lineage: None,
            serial: None,
            workspace: Some(terraform_workspace.clone()),
            backend: matches!(c, Configured::Backend(..)),
            partial: !backend_config.is_empty(),
            config_hash: c.config_hash(&terraform_workspace),
        });
        out.push(Resolved {
            workspace: name,
            terraform_workspace,
            source,
        });
    }
    Ok(out)
}

/// Where a backend keeps `tf_ws`'s state, for people: no credential, no query.
fn label(c: &Configured, tf_ws: &str, dir: &Path) -> String {
    let (kind, s) = match c {
        Configured::Local(s) => {
            return dir
                .join(backends::local::state_path(s, tf_ws))
                .display()
                .to_string()
        }
        Configured::Backend(kind, s) => (kind.as_str(), s),
    };
    let get = |k: &str| s.get(k).and_then(|v| v.as_str()).unwrap_or_default();
    let named = |key: &str, prefix: &str| match tf_ws {
        "default" => key.to_string(),
        ws => format!("{prefix}/{ws}/{key}"),
    };
    match kind {
        "s3" => {
            let prefix = s
                .get("workspace_key_prefix")
                .and_then(|v| v.as_str())
                .unwrap_or("env:");
            format!("s3://{}/{}", get("bucket"), named(get("key"), prefix))
        }
        "gcs" => format!(
            "gs://{}/{}{tf_ws}.tfstate",
            get("bucket"),
            match get("prefix").trim_matches('/') {
                "" => String::new(),
                p => format!("{p}/"),
            }
        ),
        "azurerm" => {
            let key = match tf_ws {
                "default" => get("key").to_string(),
                ws => format!("{}env:{ws}", get("key")),
            };
            format!(
                "azurerm://{}/{}/{key}",
                get("storage_account_name"),
                get("container_name")
            )
        }
        "http" => crate::state::error::redact_url(get("address"))
            .split('?')
            .next()
            .unwrap_or_default()
            .to_string(),
        "remote" | "cloud" => {
            let ws = s.get("workspaces").cloned().unwrap_or_default();
            let name = match (ws["name"].as_str(), ws["prefix"].as_str()) {
                (Some(n), _) => n.to_string(),
                (None, Some(p)) => format!("{p}{tf_ws}"),
                _ => tf_ws.to_string(),
            };
            let host = match get("hostname") {
                "" => "app.terraform.io",
                h => h,
            };
            format!("{host}/{}/{name}", get("organization"))
        }
        other => format!("{other} backend"),
    }
}

pub async fn run(cli: &Cli, args: &AssessArgs) -> Result<()> {
    // Made first: a bundle file that exists fails before any check (exit 1, not after a report).
    let bundle = args
        .bundle
        .as_deref()
        .map(bundle::Bundle::create)
        .transpose()?;
    let config_path = Path::new(&cli.config);
    let dir = crate::config_dir(config_path);
    let db = open_existing(cli).await?;
    let db = db.as_deref();
    let dynamic = args.check_credentials;

    let mut backend_findings = Vec::new();
    let configured = match crate::configured_source(config_path, &args.backend_config) {
        Ok(c) => c,
        Err(e) => {
            backend_findings.push(Finding::new(
                "backend",
                Status::Blocked,
                "backend_config",
                format!("the backend block cannot be read: {e:#}"),
            ));
            None
        }
    };
    // A block that cannot be read is reported as such, never as the local backend.
    let unreadable = configured.is_none();
    let configured = configured.unwrap_or(Configured::Local(Settings::new()));
    backend_findings.extend(backend_settings(&configured));

    let names = match args.all_workspaces {
        false => args.workspaces.clone(),
        true => all_workspaces(&configured, dir, db, dynamic).await?,
    };
    // A name oxid cannot hold (a backend's listing may have one) is a finding, not a failure.
    let (names, odd): (Vec<String>, Vec<String>) =
        (names.into_iter()).partition(|n| crate::check_workspace_name(n).is_ok());
    let resolved = resolve_with(cli, &names, &args.backend_config, Some(&configured), db).await?;

    let config = Config::read(cli, dir);
    let mut workspaces = Vec::new();
    for r in resolved {
        let mut findings = config.findings.clone();
        findings.extend(backend_findings.iter().cloned());
        let (kind, settings) = match &configured {
            _ if unreadable => ("unknown", &Settings::new()),
            Configured::Local(s) => ("local", s),
            Configured::Backend(t, s) => (t.as_str(), s),
        };
        let credentials = match dynamic && backend_findings.is_empty() {
            true => Some(probe(kind, settings, &r.terraform_workspace, &mut findings).await),
            false => None,
        };
        let hcp = match kind {
            "remote" | "cloud" => {
                hcp(
                    kind,
                    settings,
                    &r.terraform_workspace,
                    dynamic,
                    &mut findings,
                )
                .await
            }
            _ => None,
        };
        let record = match db {
            Some(db) => record(db, &r.workspace, &mut findings).await?,
            None => None,
        };
        workspaces.push(
            report::Workspace {
                name: r.workspace,
                terraform_workspace: r.terraform_workspace,
                status: Status::Ready,
                findings,
                backend: report::Backend {
                    kind: kind.to_string(),
                    label: (r.source.filter(|_| !unreadable))
                        .map(|s| s.label)
                        .unwrap_or_default(),
                    partial: !args.backend_config.is_empty(),
                    credentials,
                },
                providers: config.providers.clone(),
                modules: config.modules.clone(),
                encryption: config.encryption.clone(),
                hcp,
                record,
            }
            .settle(),
        );
    }
    for name in odd {
        let message = "oxid cannot hold a workspace of this name (letters, digits and \
                       -_.~$&+:=@ only)";
        workspaces.push(
            report::Workspace {
                name: name.clone(),
                terraform_workspace: name,
                status: Status::Blocked,
                findings: vec![Finding::new(
                    "backend",
                    Status::Blocked,
                    "workspace_name",
                    message,
                )],
                backend: report::Backend {
                    kind: String::new(),
                    label: String::new(),
                    partial: !args.backend_config.is_empty(),
                    credentials: None,
                },
                providers: Vec::new(),
                modules: Vec::new(),
                encryption: config.encryption.clone(),
                hcp: None,
                record: None,
            }
            .settle(),
        );
    }
    let report = report::Report::new(cli.config.clone(), dynamic, workspaces);
    print!("{}", report.text());
    crate::cli_json::emit(&report);
    if let Some(bundle) = bundle {
        let (Configured::Backend(_, s) | Configured::Local(s)) = &configured;
        let mut secrets = Vec::new();
        credentials_in(s, &mut secrets);
        bundle.write(cli, &report, &secrets).await?;
    }
    match report.ready() {
        true => Ok(()),
        false => Err(crate::ExitStatus(2).into()),
    }
}

/// The string values of `settings` (nested blocks too) whose key names a credential, and the
/// user name, password and query of each URL-valued one (an http `address` can hold them).
fn credentials_in(settings: &Settings, out: &mut Vec<String>) {
    for (k, v) in settings {
        match v {
            serde_json::Value::String(s) if bundle::credential_name(k) => out.push(s.clone()),
            serde_json::Value::String(s) => {
                let Ok(url) = reqwest::Url::parse(s) else {
                    continue;
                };
                out.extend(
                    [url.username(), url.password().unwrap_or_default()].map(str::to_string),
                );
                if let Some(q) = url.query() {
                    out.push(q.to_string());
                    out.extend(url.query_pairs().map(|(_, v)| v.into_owned()));
                }
            }
            serde_json::Value::Object(o) => credentials_in(o, out),
            _ => {}
        }
    }
}

/// Every workspace to assess with `-all-workspaces`: `default`, `TF_WORKSPACE`, tofu's selected
/// one, those oxid holds, a local backend's state directories, and with `-check-credentials`
/// the backend's listing.
async fn all_workspaces(
    configured: &Configured,
    dir: &Path,
    db: Option<&dyn StateBackend>,
    dynamic: bool,
) -> Result<Vec<String>> {
    let mut names = BTreeSet::from([crate::DEFAULT_WORKSPACE.to_string()]);
    names.extend(crate::selected_tf_workspace(Path::new(dir)));
    if let Some(db) = db {
        names.extend(db.list_workspaces().await?.into_iter().map(|w| w.name));
    }
    match configured {
        Configured::Local(s) => names.extend(backends::local::workspaces(s, dir)),
        Configured::Backend(t, s) if dynamic => match backends::workspaces(t, s).await {
            Ok(listed) => names.extend(listed),
            Err(e) => eprintln!("warning: the {t} backend's workspaces could not be listed: {e:#}"),
        },
        Configured::Backend(..) => {}
    }
    Ok(names.into_iter().collect())
}

/// What oxid refuses of the backend block's settings, without any I/O.
fn backend_settings(configured: &Configured) -> Vec<Finding> {
    let Configured::Backend(kind, s) = configured else {
        return Vec::new();
    };
    use crate::state::backends as b;
    let checked = match kind.as_str() {
        "s3" => b::s3::check_settings(s),
        "gcs" => b::gcs::check_settings(s),
        "azurerm" => b::azurerm::check_settings(s),
        "http" => b::http::check_settings(s),
        "pg" => b::pg::check_settings(s),
        "remote" | "cloud" => b::remote::check_settings(s),
        other => {
            return vec![Finding::new(
                "backend",
                Status::Blocked,
                "backend_unsupported",
                format!(
                    "oxid does not read the {other} backend (it reads local, s3, gcs, azurerm, \
                     http, pg, remote and cloud)"
                ),
            )]
        }
    };
    match checked {
        Ok(()) => Vec::new(),
        Err(e) => vec![Finding::new(
            "backend",
            Status::Blocked,
            "backend_setting",
            format!("{e:#}"),
        )],
    }
}

/// `-check-credentials`: one metadata call (`backends::probe`).
async fn probe(
    kind: &str,
    settings: &Settings,
    tf_ws: &str,
    findings: &mut Vec<Finding>,
) -> &'static str {
    let found =
        |severity, code, message: String| Finding::new("credentials", severity, code, message);
    match backends::probe(kind, settings, tf_ws).await {
        Ok(Probe::Ready) => "ready",
        Ok(Probe::Denied(why)) => {
            findings.push(found(Status::Blocked, "credentials_denied", why));
            "denied"
        }
        Ok(Probe::Unchecked(why)) => {
            findings.push(found(Status::Degraded, "credentials_unchecked", why));
            "unchecked"
        }
        Err(e) => {
            findings.push(found(
                Status::Blocked,
                "credentials_unchecked",
                format!("{e:#}"),
            ));
            "unchecked"
        }
    }
}

/// HCP Terraform's dependencies (GET only, with `-check-credentials`): each one manual work.
async fn hcp(
    kind: &str,
    settings: &Settings,
    tf_ws: &str,
    dynamic: bool,
    findings: &mut Vec<Finding>,
) -> Option<report::Hcp> {
    let degraded = |code, message: String| Finding::new("hcp", Status::Degraded, code, message);
    if !dynamic {
        findings.push(degraded(
            "hcp_unchecked",
            "the HCP Terraform workspace's execution mode, variables, variable sets and run \
             triggers were not read (run with -check-credentials): oxid migrates none of them"
                .into(),
        ));
        return None;
    }
    let d = match backends::remote::dependencies(kind, settings, tf_ws).await {
        Ok(d) => d,
        Err(e) => {
            findings.push(degraded("hcp_unreadable", format!("{e:#}")));
            return None;
        }
    };
    let by_hand = "not migrated, move by hand";
    if let Some(mode) = d.execution_mode.as_deref().filter(|m| *m != "local") {
        findings.push(degraded(
            "hcp_execution_mode",
            format!("runs execute in HCP Terraform (execution mode {mode}): oxid runs where it is started; {by_hand}"),
        ));
    }
    if let Some(pool) = &d.agent_pool_id {
        findings.push(degraded(
            "hcp_agent_pool",
            format!("agent pool {pool}: {by_hand}"),
        ));
    }
    let list = |names: Vec<&str>| names.join(", ");
    if !d.variables.is_empty() {
        let names = d.variables.iter().map(|v| v.name.as_str()).collect();
        findings.push(degraded(
            "hcp_variables",
            format!(
                "{} workspace variable(s) ({}): {by_hand}",
                d.variables.len(),
                list(names)
            ),
        ));
    }
    if !d.variable_sets.is_empty() {
        let names = d.variable_sets.iter().map(String::as_str).collect();
        findings.push(degraded(
            "hcp_variable_sets",
            format!("variable set(s) {}: {by_hand}", list(names)),
        ));
    }
    if !d.run_triggers.is_empty() {
        let names = d.run_triggers.iter().map(String::as_str).collect();
        findings.push(degraded(
            "hcp_run_triggers",
            format!("runs triggered by workspace(s) {}: {by_hand}", list(names)),
        ));
    }
    Some(report::Hcp {
        organization: d.organization,
        workspace: d.workspace,
        execution_mode: d.execution_mode,
        agent_pool: d.agent_pool_id,
        variables: d.variables,
        variable_sets: d.variable_sets,
        run_triggers: d.run_triggers,
    })
}

/// The workspace's migration record when oxid holds it: the active one, else a new `assessed`
/// record and its event run (design 0010, 5.2 and 5.4), skipped with a warning when this
/// database may not be written.
async fn record(
    db: &dyn StateBackend,
    name: &str,
    findings: &mut Vec<Finding>,
) -> Result<Option<report::Record>> {
    let Some(ws) = db.get_workspace(name).await? else {
        return Ok(None);
    };
    let shown = |r: MigrationRecordRow| {
        Some(report::Record {
            id: r.id,
            state: r.state,
        })
    };
    if let Some(r) = db.migration_record(&ws.id).await?.filter(|r| r.active) {
        return Ok(shown(r));
    }
    let writable = db.schema_access() == crate::state::migration::SchemaAccess::ReadWrite;
    if !writable || !db.may_write() {
        eprintln!(
            "warning: workspace \"{name}\": the assessed migration record was not written (this \
             database may not be written by this oxid or login)"
        );
        return Ok(None);
    }
    let now = chrono::Utc::now().to_rfc3339();
    let run_id = uuid::Uuid::new_v4().to_string();
    let row = MigrationRecordRow {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.id.clone(),
        state: "assessed".into(),
        active: true,
        source_json: "{}".into(),
        attestation_json: None,
        verify_json: None,
        last_event_run_id: Some(run_id.clone()),
        last_event_at: now.clone(),
        created_at: now.clone(),
        updated_at: now.clone(),
        state_changed_at: now,
        version: 1,
    };
    match db.put_migration_record(&row, None).await {
        Ok(_) => {}
        // Another assess made it meanwhile: show that one.
        Err(e) if crate::refusal(&e).is_some_and(|r| r.code == "record_changed") => {
            return Ok(db.migration_record(&ws.id).await?.and_then(shown));
        }
        Err(e) => {
            findings.push(Finding::new(
                "state",
                Status::Degraded,
                "record_not_written",
                format!("the assessed migration record could not be written: {e:#}"),
            ));
            return Ok(None);
        }
    }
    // The record first, then its event run (a failure between is reported by `status`).
    let mut provenance = crate::run_provenance(None);
    if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
        d.insert(
            "migration_event".into(),
            serde_json::json!({ "id": row.id, "from": null, "to": "assessed" }),
        );
    }
    let event = async {
        db.start_run_with_id(&ws.id, &run_id, "plan", 0, &provenance)
            .await?;
        db.complete_run(&run_id, "succeeded", 0, 0, None, None)
            .await
    };
    if let Err(e) = event.await {
        eprintln!("warning: the assessed event run was not recorded: {e:#}");
    }
    Ok(shown(row))
}

/// What the configuration says, once for every workspace: preflight, providers, modules and
/// encryption.
struct Config {
    findings: Vec<Finding>,
    providers: Vec<report::Provider>,
    modules: Vec<report::Module>,
    encryption: report::Encryption,
}

impl Config {
    fn read(cli: &Cli, dir: &Path) -> Config {
        let config_path = Path::new(&cli.config);
        let mut findings = Vec::new();
        // The whole module tree, with `validate`'s checks; a tree with a module oxid has not
        // installed yet, the root alone.
        let (workspace, not_installed) = match crate::config::loader::load_workspace(config_path) {
            Ok(w) => {
                preflight(&w, &mut findings);
                (Some(w), None)
            }
            Err(e) => {
                let line = crate::config_error_line(&e);
                let not_installed = line.contains("oxid init").then_some(line.clone());
                if not_installed.is_none() {
                    findings.push(Finding::new(
                        "preflight",
                        Status::Blocked,
                        "config_error",
                        line,
                    ));
                }
                let hcl = crate::config::loader::detect_mode(config_path)
                    == crate::config::loader::ConfigMode::Hcl;
                let root = hcl.then(|| crate::hcl::parse_directory(config_path).ok());
                (root.flatten(), not_installed)
            }
        };
        let empty = WorkspaceConfig::default();
        let workspace = workspace.as_ref().unwrap_or(&empty);
        let providers = providers(cli, dir, workspace, &mut findings);
        let modules = modules(dir, workspace, &mut findings);
        // Installed by OpenTofu, not yet by oxid (or a module the root's calls do not show).
        if let Some(line) = not_installed.filter(|_| modules.iter().all(|m| m.installed)) {
            findings.push(Finding::new(
                "modules",
                Status::Degraded,
                "module_not_installed",
                line,
            ));
        }
        let encryption = encryption(workspace, &mut findings);
        Config {
            findings,
            providers,
            modules,
            encryption,
        }
    }
}

/// What `oxid validate` finds that plan or apply would refuse (`validate_config`'s checks, on
/// the tree already loaded): each one blocks.
fn preflight(w: &WorkspaceConfig, findings: &mut Vec<Finding>) {
    let blocked = |code, message: String| Finding::new("preflight", Status::Blocked, code, message);
    let checked = crate::executor::eval::check_workspace_static(w)
        .and_then(|_| crate::executor::engine::refuse_builtin_unsupported(w));
    if let Err(e) = checked {
        findings.push(blocked("config_error", crate::config_error_line(&e)));
    }
    for e in crate::dag::validation::validate_count_references(w) {
        let message = format!(
            "{} references {}.{}",
            e.source, e.ref_address, e.attr_accessed
        );
        findings.push(blocked("invalid_reference", message).at(e.source));
    }
    for r in crate::executor::preflight::lazy_refusals(w) {
        let message = format!("{} would refuse: {}", r.when, r.summary);
        findings.push(blocked("lazy_refusal", message).at(r.address));
    }
}

/// The providers the configuration requires, against `.terraform.lock.hcl`; and a mirror oxid
/// cannot install from.
fn providers(
    cli: &Cli,
    dir: &Path,
    workspace: &WorkspaceConfig,
    findings: &mut Vec<Finding>,
) -> Vec<report::Provider> {
    use crate::provider::lockfile::{LockFile, LOCK_FILE_NAME};
    use crate::state::models::{DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
    let found =
        |severity, code, message: String| Finding::new("providers", severity, code, message);
    let lock = match LockFile::load(&dir.join(LOCK_FILE_NAME)) {
        Ok(l) => l,
        Err(e) => {
            findings.push(found(Status::Blocked, "lock_invalid", format!("{e:#}")));
            LockFile::default()
        }
    };
    let (installation, problems) = crate::provider::install::Installation::load(&[]);
    for p in problems {
        findings.push(found(Status::Degraded, "cli_config", p));
    }
    for m in installation.methods() {
        if let crate::provider::install::Location::Unsupported(what) = m.location {
            findings.push(found(
                Status::Blocked,
                "mirror_unsupported",
                format!("the CLI configuration installs providers from {what}, which oxid does not read"),
            ));
        }
    }
    let pm = crate::provider_manager(&cli.working_dir);
    let mut out = Vec::new();
    for (source, constraint) in crate::configured_providers(workspace).into_values() {
        if source.starts_with("terraform.io/builtin/") {
            continue;
        }
        let address = match pm.instance_key(&source) {
            Ok(a) => a,
            Err(e) => {
                findings
                    .push(found(Status::Blocked, "provider_source", format!("{e:#}")).at(&source));
                continue;
            }
        };
        let twin = match address.split_once('/') {
            Some((DEFAULT_PROVIDER_HOST, rest)) => format!("{OPENTOFU_PROVIDER_HOST}/{rest}"),
            Some((OPENTOFU_PROVIDER_HOST, rest)) => format!("{DEFAULT_PROVIDER_HOST}/{rest}"),
            _ => address.clone(),
        };
        let locked = lock
            .providers
            .get(&address)
            .or_else(|| lock.providers.get(&twin));
        let (address, state) = match locked {
            None => {
                findings.push(
                    found(
                        Status::Degraded,
                        "lock_missing",
                        "not in .terraform.lock.hcl yet: `oxid init` selects and records a version"
                            .into(),
                    )
                    .at(&address),
                );
                (address, "missing")
            }
            Some(l) => {
                let at = match lock.providers.contains_key(&address) {
                    true => address,
                    false => twin,
                };
                let met = constraint.as_deref().is_none_or(|c| {
                    crate::provider::registry::select_version(
                        std::slice::from_ref(&l.version),
                        c,
                        None,
                    )
                    .is_ok()
                });
                if !met {
                    findings.push(
                        found(
                            Status::Blocked,
                            "lock_unmet",
                            format!(
                                "locked {} does not meet {}: `oxid init -upgrade` selects another",
                                l.version,
                                constraint.as_deref().unwrap_or_default()
                            ),
                        )
                        .at(&at),
                    );
                }
                (at, if met { "present" } else { "unmet" })
            }
        };
        let l = lock.providers.get(&address);
        let has = |prefix: &str| l.is_some_and(|l| l.hashes.iter().any(|h| h.starts_with(prefix)));
        out.push(report::Provider {
            source: address.clone(),
            constraint,
            locked: l.map(|l| l.version.clone()),
            lock: state,
            hashes: [("h1", "h1:"), ("zh", "zh:")]
                .into_iter()
                .filter(|(_, p)| has(p))
                .map(|(k, _)| k)
                .collect(),
        });
    }
    out
}

/// A record of `.terraform/modules/modules.json`, as OpenTofu writes it.
#[derive(serde::Deserialize)]
struct ManifestRecord {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Source", default)]
    source: String,
    #[serde(rename = "Version", default)]
    version: Option<String>,
    #[serde(rename = "Dir", default)]
    dir: String,
}

/// Each module call of the tree, installed when OpenTofu's manifest has it and its directory
/// exists (a local source always is).
fn modules(
    dir: &Path,
    workspace: &WorkspaceConfig,
    findings: &mut Vec<Finding>,
) -> Vec<report::Module> {
    #[derive(serde::Deserialize, Default)]
    struct Manifest {
        #[serde(rename = "Modules", default)]
        modules: Vec<ManifestRecord>,
    }
    let manifest: Manifest = std::fs::read(dir.join(".terraform/modules/modules.json"))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    let mut out = Vec::new();
    for (path, ws) in crate::executor::engine::config_tree(workspace) {
        let prefix = path
            .split('.')
            .filter(|p| *p != "module")
            .collect::<Vec<_>>()
            .join(".");
        for m in &ws.modules {
            let key = match prefix.as_str() {
                "" => m.name.clone(),
                p => format!("{p}.{}", m.name),
            };
            let local = m.source.starts_with("./") || m.source.starts_with("../");
            let record = manifest.modules.iter().find(|r| r.key == key);
            let installed = local || record.is_some_and(|r| dir.join(&r.dir).is_dir());
            if !installed {
                findings.push(
                    Finding::new(
                        "modules",
                        Status::Degraded,
                        "module_not_installed",
                        "not installed (`oxid init` installs it)",
                    )
                    .at(format!("module.{key}")),
                );
            }
            out.push(report::Module {
                key,
                source: record.map_or_else(|| m.source.clone(), |r| r.source.clone()),
                version: record
                    .and_then(|r| r.version.clone())
                    .or_else(|| m.version.clone()),
                installed,
            });
        }
    }
    out
}

/// The key providers oxid reads OpenTofu state with (`tofu_encryption`).
const KEY_PROVIDERS: &[&str] = &["pbkdf2", "aws_kms", "gcp_kms", "openbao", "external"];

/// OpenTofu state encryption, by name only: the `encryption` block merged with
/// `TF_ENCRYPTION`, as OpenTofu reads them. No key is read.
fn encryption(workspace: &WorkspaceConfig, findings: &mut Vec<Finding>) -> report::Encryption {
    use crate::state::tofu_encryption;
    let found =
        |severity, code, message: String| Finding::new("encryption", severity, code, message);
    let block = workspace
        .terraform_settings
        .as_ref()
        .and_then(|t| t.encryption.clone());
    let env = match tofu_encryption::from_env() {
        Ok(e) => e,
        Err(e) => {
            findings.push(found(
                Status::Blocked,
                "encryption_invalid",
                format!("{e:#}"),
            ));
            None
        }
    };
    if block.is_none() && env.is_some() {
        findings.push(found(
            Status::Degraded,
            "encryption_env_only",
            "TF_ENCRYPTION is set in this environment only: every runner of oxid needs it too"
                .into(),
        ));
    }
    let Some(cfg) = tofu_encryption::merge(block, env) else {
        return report::Encryption {
            configured: false,
            method: None,
            key_provider: None,
            enforced: false,
            supported: true,
        };
    };
    let state = cfg.state.as_ref();
    let method = state
        .and_then(|t| reference(t.method.as_ref(), "method"))
        .and_then(|(kind, name)| {
            cfg.methods
                .iter()
                .find(|m| m.kind == kind && m.name == name)
        });
    let key_provider = method
        .and_then(|m| reference(m.config.get("keys"), "key_provider"))
        .map(|(kind, _)| kind);
    let supported = method.is_none_or(|m| match m.kind.as_str() {
        "aes_gcm" => key_provider
            .as_deref()
            .is_some_and(|k| KEY_PROVIDERS.contains(&k)),
        "unencrypted" => true,
        _ => false,
    });
    if !supported {
        findings.push(found(
            Status::Blocked,
            "encryption_unsupported",
            format!(
                "state encryption method {} with key provider {}: oxid reads aes_gcm with {}",
                method.map_or("?", |m| m.kind.as_str()),
                key_provider.as_deref().unwrap_or("?"),
                KEY_PROVIDERS.join(", ")
            ),
        ));
    }
    report::Encryption {
        configured: true,
        method: method.map(|m| m.kind.clone()),
        key_provider,
        enforced: state.is_some_and(|t| t.enforced),
        supported,
    }
}

/// `ROOT.TYPE.NAME` (a reference, or a string in JSON) as (TYPE, NAME).
fn reference(expr: Option<&Expression>, root: &str) -> Option<(String, String)> {
    let parts: Vec<String> = match expr? {
        Expression::Reference(p) => p.clone(),
        Expression::Literal(Literal::String(s)) => s.split('.').map(str::to_string).collect(),
        _ => return None,
    };
    match parts.as_slice() {
        [r, kind, name] if r == root => Some((kind.clone(), name.clone())),
        _ => None,
    }
}
