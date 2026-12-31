//! `oxid migration verify` (design 0010, 8): the runner. Plans with the reference OpenTofu and
//! with oxid on a copy of the state in a temporary directory, never touching the source; the
//! comparison is the library's `migration::verify`.
//!
//! Neither engine reads or writes the source backend: the reference's backend is a local
//! override pointing at the state copy (`-lock=false`, plan only), and oxid's child has a SQLite
//! database of its own in the temporary directory. Both get [`crate::provenance::child_env`]'s
//! environment, without oxid's database URLs, and the reference none of oxid's own variables.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::migration::verify::diff::{self, Accepted};
use crate::migration::verify::normalize::{self, Profile};
use crate::migration::verify::reference::{self, Reference};
use crate::migration::verify::report::VerifyReport;
use crate::state::backend::StateBackend;
use crate::state::error::Refused;
use crate::state::models::Workspace;
use crate::Cli;

/// The reference binary and the accepted differences (verify, cutover, reconfirm).
#[derive(clap::Args, Clone, Default)]
pub struct ReferenceArgs {
    /// The OpenTofu binary to compare with (not in agent mode)
    #[arg(long, value_name = "PATH")]
    pub reference: Option<std::path::PathBuf>,
    /// The pinned OpenTofu release to download and compare with: 1.11.5 or 1.12.16
    #[arg(long, value_name = "VERSION")]
    pub reference_version: Option<String>,
    /// Accepted differences (a JSON list, kept in the repository). They accept differences at
    /// resource addresses only, not those of outputs, schema versions or `errored`
    #[arg(long, value_name = "FILE")]
    pub accepted: Option<std::path::PathBuf>,
}

#[derive(clap::Args)]
pub struct VerifyArgs {
    #[command(flatten)]
    pub reference: ReferenceArgs,
    /// Keep the temporary directory (it holds a copy of the state)
    #[arg(long)]
    pub keep: bool,
    /// Backend settings (a file or KEY=VALUE, repeatable), as `oxid init -backend-config`
    #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
    pub backend_config: Vec<String>,
    /// Print the report as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

/// How a verify runs, from the command line or a migration step.
#[derive(Clone, Default)]
pub struct VerifyOptions {
    pub reference: ReferenceArgs,
    pub keep: bool,
    pub backend_config: Vec<String>,
}

/// The state both engines plan from.
pub enum StateCopy {
    /// oxid's state of the workspace, exported.
    Export,
    /// The source's state (`reconfirm`).
    Source(String),
}

/// The variable naming the reference binary when `-reference` is not given.
const REFERENCE_ENV: &str = "OXID_REFERENCE_BIN";

/// The prefix of verify's temporary directories.
const TMP_PREFIX: &str = "oxid-verify-";

/// The most the copied configuration may hold.
const TREE_CAP: u64 = 200 * 1024 * 1024;

/// What the run noted for the report.
const CREDENTIALS_NOTE: &str = "verify ran provider reads and data sources with this \
                                environment's credentials: it needs read-only credentials and a \
                                trusted checkout";

pub async fn run(cli: &Cli, args: &VerifyArgs) -> Result<()> {
    let options = VerifyOptions {
        reference: args.reference.clone(),
        keep: args.keep,
        backend_config: args.backend_config.clone(),
    };
    let name = crate::selected_workspace_name(cli)?;
    let backend = crate::open_backend_as(&cli.working_dir, false, true).await?;
    backend.initialize_read().await?;
    let Some(ws) = backend.get_workspace(&name).await? else {
        bail!(
            "Workspace \"{name}\" is not in oxid: verify compares a workspace oxid holds. Run \
             `oxid init` (it imports the configuration's state) or `oxid sync` first."
        );
    };
    drop(backend);
    let report = verify(cli, &options, &ws, StateCopy::Export).await?;
    print!("{}", report.text());
    crate::cli_json::emit(&report);
    match report.exit_code() {
        0 => Ok(()),
        code => Err(crate::ExitStatus(code).into()),
    }
}

/// Verify `ws` from `state`.
pub async fn verify(
    cli: &Cli,
    options: &VerifyOptions,
    ws: &Workspace,
    state: StateCopy,
) -> Result<VerifyReport> {
    let agent = crate::agent::mode::agent_mode();
    if options.keep {
        crate::agent::mode::refuse_in_agent_mode(
            "`oxid migration verify -keep` (the kept directory holds a copy of the state with its \
             secrets)",
        )?;
    }
    let root = Path::new(&cli.config);
    if !root.is_dir() {
        bail!(
            "verify plans a configuration directory, and {} is not one: pass -c with the root \
             module's directory",
            root.display()
        );
    }
    let accepted = read_accepted(options.reference.accepted.as_deref())?;
    let resolved =
        super::assess::resolve(cli, std::slice::from_ref(&ws.name), &options.backend_config)
            .await?
            .pop()
            .context("no workspace resolved")?;
    let tf_ws = resolved.terraform_workspace;
    let (bin, reference) = reference_binary(cli, &options.reference, agent).await?;

    let started_at = chrono::Utc::now().to_rfc3339();
    sweep_stale(&std::env::temp_dir());
    let tmp = TempDir::create(&std::env::temp_dir())?;
    let mut interrupts = crate::state::lock::Interrupts::new()?;
    let work = run_in(
        cli, ws, state, &tf_ws, &bin, &reference, &accepted, &tmp, agent,
    );
    let result = tokio::select! {
        r = work => r,
        _ = interrupts.next() => Err(anyhow::anyhow!(
            "verify was interrupted; its temporary directory was removed"
        )),
    };
    // On an error the temporary directory goes with `tmp` (-keep keeps it on success only).
    let mut report = result?;
    report.started_at = started_at;
    report.finished_at = chrono::Utc::now().to_rfc3339();
    if options.keep {
        let kept = tmp.keep();
        report.notes.push(format!(
            "kept {} (it holds a copy of the state: remove it when done)",
            kept.display()
        ));
    }
    Ok(report)
}

/// The temporary directory's subdirectories.
struct Layout {
    tree: PathBuf,
    root: PathBuf,
    state: PathBuf,
    oxid: PathBuf,
    out: PathBuf,
    logs: PathBuf,
}

// One call site; a struct of these nine would only be unpacked again.
#[allow(clippy::too_many_arguments)]
async fn run_in(
    cli: &Cli,
    ws: &Workspace,
    state: StateCopy,
    tf_ws: &str,
    bin: &Path,
    reference: &Reference,
    accepted: &[Accepted],
    tmp: &TempDir,
    agent: bool,
) -> Result<VerifyReport> {
    let mut notes = vec![CREDENTIALS_NOTE.to_string()];
    let base = tmp.path();
    let source_root = std::fs::canonicalize(&cli.config)
        .with_context(|| format!("Failed to read {}", cli.config))?;
    let dirs = module_dirs(&source_root);
    let ancestor = common_ancestor(&dirs);
    let layout = Layout {
        tree: base.join("tree"),
        root: base
            .join("tree")
            .join(source_root.strip_prefix(&ancestor).unwrap_or(Path::new(""))),
        state: base.join("state"),
        oxid: base.join("oxid"),
        out: base.join("out"),
        logs: base.join("logs"),
    };
    for d in [
        &layout.tree,
        &layout.state,
        &layout.oxid,
        &layout.out,
        &layout.logs,
    ] {
        crate::private_fs::create_dir(d)?;
    }

    // The configuration: the root and each local module directory, at their relative places.
    let mut copied = 0u64;
    for dir in &dirs {
        if dir != &source_root && dirs.iter().any(|d| d != dir && dir.starts_with(d)) {
            continue;
        }
        let into = layout
            .tree
            .join(dir.strip_prefix(&ancestor).unwrap_or(Path::new("")));
        copy_tree(dir, dir, &into, &mut copied, &mut notes)?;
    }
    notes.extend(remote_state_notes(&source_root, &dirs));
    let installed = source_root.join(".terraform/modules");
    let manifest = installed.join("modules.json").is_file();
    if installed.is_dir() {
        let into = layout.root.join(".terraform/modules");
        copy_tree(&installed, &installed, &into, &mut copied, &mut notes)?;
    }
    let state_dir = match tf_ws {
        "default" => layout.state.clone(),
        name => layout.state.join("terraform.tfstate.d").join(name),
    };
    crate::private_fs::create_dir(&state_dir)?;
    std::fs::write(layout.root.join(OVERRIDE_FILE), override_tf(&layout.state))?;
    // A user override sorting after ours, or a `cloud` block, would make the reference read
    // the real backend: refused before `init` runs.
    let ours = layout.state.join("terraform.tfstate");
    refuse_other_backend(&layout.root, &ours)?;

    // The state copy.
    let plain = match state {
        StateCopy::Export => {
            let backend = crate::open_backend_read(&cli.working_dir).await?;
            backend.initialize_read().await?;
            let json = crate::export_tfstate(cli, &*backend, ws).await?;
            String::from_utf8(json).context("export is not UTF-8")?
        }
        StateCopy::Source(json) => json,
    };
    let (lineage, serial) = crate::state::source::lineage_serial(&plain);
    let sealed = crate::state::tofu_encryption::encrypt_for_config(&plain, &source_root)
        .context("Encrypting the state copy as the configuration's `encryption` block says")?;
    let copy = state_dir.join("terraform.tfstate");
    write_private(&copy, sealed.as_deref().unwrap_or(&plain).as_bytes())?;

    // oxid's database: the copy imported in-process (agent mode refuses `import tfstate`).
    import_copy(cli, &layout.oxid, tf_ws, &plain).await?;
    drop(plain);

    let cache = plugin_cache(cli);
    crate::private_fs::create_dir(&cache)?;
    let ref_env = reference_env(tf_ws, &cache);
    let oxid_env = oxid_env(tf_ws, &cache);
    let ref_log = layout.logs.join("ref.log");
    let oxid_log = layout.logs.join("oxid.log");

    eprintln!(
        "  → Planning workspace \"{}\" with OpenTofu {} and oxid on a copy of its state",
        ws.name, reference.version
    );
    let mut init: Vec<OsString> = ["init", "-input=false", "-lock=false", "-no-color"]
        .map(OsString::from)
        .to_vec();
    if manifest {
        init.push("-get=false".into());
    }
    step(bin, &init, &layout.root, &ref_env, &ref_log, None, "init").await?;
    refuse_initialized_backend(&layout.root, &ours)?;
    let schemas = layout.out.join("schemas.json");
    let schema_args = ["providers", "schema", "-json"].map(OsString::from);
    step(
        bin,
        &schema_args,
        &layout.root,
        &ref_env,
        &ref_log,
        Some(&schemas),
        "providers schema",
    )
    .await?;
    let sets = normalize::set_paths(&read_json(&schemas)?);
    let profile = Profile::parse(&reference.profile).context("no normalizer profile")?;
    let vars = var_args(cli)?;

    let plans = Plans {
        cli,
        bin,
        layout: &layout,
        ref_env: &ref_env,
        oxid_env: &oxid_env,
        ref_log: &ref_log,
        oxid_log: &oxid_log,
        vars: &vars,
    };
    let (o1, r1) = plans.both(1).await?;
    let (o1, r1) = (
        normalize::normalize(&o1, profile, &sets),
        normalize::normalize(&r1, profile, &sets),
    );
    let mut comparison = diff::compare(&o1, &r1);
    let mut secrets: BTreeSet<String> = (o1.sensitive_values.iter())
        .chain(&r1.sensitive_values)
        .cloned()
        .collect();
    let mut recorded = (o1.recorded.clone(), r1.recorded.clone());
    if diff::has_refreshed_difference(&comparison) {
        // ADR 0003.5: a difference in a refreshed value is rerun once.
        notes.push("a difference in a refreshed value: both plans were made again".into());
        let (o2, r2) = plans.both(2).await?;
        let (o2, r2) = (
            normalize::normalize(&o2, profile, &sets),
            normalize::normalize(&r2, profile, &sets),
        );
        comparison = diff::compare(&o2, &r2);
        diff::settle_refreshed(&mut comparison, &r1, &r2);
        secrets.extend(
            o2.sensitive_values
                .iter()
                .chain(&r2.sensitive_values)
                .cloned(),
        );
        recorded = (o2.recorded.clone(), r2.recorded.clone());
    }
    secrets.extend(crate::executor::eval::run_secrets());
    let (used, stale) = diff::apply_accepted(&mut comparison, accepted, &reference.version);

    if agent {
        // Agent mode refuses `state export` as "state with its secrets": the copy, oxid's
        // database and the plans (they hold state and sensitive values) go first.
        notes.push(remove_state_copies(&layout));
    }
    let mut report = VerifyReport::new(comparison, used, stale, &secrets);
    report.workspace = ws.name.clone();
    report.serial = serial.map_or(ws.serial, |s| s as i64);
    report.lineage = lineage.unwrap_or_else(|| ws.lineage.clone());
    report.refresh = true;
    report.reference = Some(reference.clone());
    report.oxid_version = env!("CARGO_PKG_VERSION").to_string();
    report.recorded = diff::Sides {
        oxid: recorded.0,
        reference: recorded.1,
    };
    report.notes.extend(notes);
    let text = serde_json::to_vec_pretty(&report)?;
    write_private(&layout.out.join("report.json"), &text)?;
    Ok(report)
}

/// Remove the state copy, oxid's database, the plans and the providers' schemas; the note says
/// what could not be removed (the directory itself goes at the end).
fn remove_state_copies(layout: &Layout) -> String {
    let mut failed = Vec::new();
    for d in [&layout.state, &layout.oxid] {
        if let Err(e) = std::fs::remove_dir_all(d) {
            failed.push(format!("{} ({e})", d.display()));
        }
    }
    for e in std::fs::read_dir(&layout.out)
        .into_iter()
        .flatten()
        .flatten()
    {
        if e.file_name() != "report.json" {
            if let Err(err) = std::fs::remove_file(e.path()) {
                failed.push(format!("{} ({err})", e.path().display()));
            }
        }
    }
    match failed.is_empty() {
        true => "agent mode: the state copy, oxid's copy and the plans were removed before the \
                 report was written"
            .into(),
        false => format!(
            "agent mode: these could not be removed before the report was written (the \
             directory is removed at the end): {}",
            failed.join(", ")
        ),
    }
}

/// The two plans of one round: oxid's and the reference's `show -json` documents.
struct Plans<'a> {
    cli: &'a Cli,
    bin: &'a Path,
    layout: &'a Layout,
    ref_env: &'a Env,
    oxid_env: &'a Env,
    ref_log: &'a Path,
    oxid_log: &'a Path,
    vars: &'a [OsString],
}

impl Plans<'_> {
    async fn both(&self, round: u32) -> Result<(Value, Value)> {
        let suffix = if round == 1 {
            String::new()
        } else {
            round.to_string()
        };
        let out = &self.layout.out;
        let (ref_plan, ref_json) = (
            out.join(format!("ref{suffix}.tfplan")),
            out.join(format!("ref{suffix}.json")),
        );
        let (oxid_plan, oxid_json) = (
            out.join(format!("oxid{suffix}.plan")),
            out.join(format!("oxid{suffix}.json")),
        );
        let root = &self.layout.root;
        let mut plan: Vec<OsString> = [
            "plan",
            "-input=false",
            "-lock=false",
            "-refresh=true",
            "-no-color",
        ]
        .map(OsString::from)
        .to_vec();
        plan.push(flag("-out=", &ref_plan));
        plan.extend(self.vars.iter().cloned());
        step(
            self.bin,
            &plan,
            root,
            self.ref_env,
            self.ref_log,
            None,
            "plan",
        )
        .await?;
        let show = vec![
            "show".into(),
            "-json".into(),
            ref_plan.clone().into_os_string(),
        ];
        step(
            self.bin,
            &show,
            root,
            self.ref_env,
            self.ref_log,
            Some(&ref_json),
            "show",
        )
        .await?;

        let exe = std::env::current_exe().context("Failed to find this oxid binary")?;
        // `-c .` from the root, as a person runs it: `path.module` is then "." in both engines.
        let mut global: Vec<OsString> = vec!["-c".into(), ".".into()];
        global.push("-w".into());
        global.push(self.layout.oxid.clone().into_os_string());
        global.extend(self.vars.iter().cloned());
        if self.cli.verbose {
            global.push("-v".into());
        }
        let mut plan = global.clone();
        plan.extend(["plan".into(), "-input=false".into(), "-out".into()]);
        plan.push(oxid_plan.clone().into_os_string());
        step(
            &exe,
            &plan,
            root,
            self.oxid_env,
            self.oxid_log,
            None,
            "oxid plan",
        )
        .await?;
        let mut show = global;
        show.extend(["show".into(), "--json".into()]);
        show.push(oxid_plan.into_os_string());
        step(
            &exe,
            &show,
            root,
            self.oxid_env,
            self.oxid_log,
            Some(&oxid_json),
            "oxid show",
        )
        .await?;
        Ok((read_json(&oxid_json)?, read_json(&ref_json)?))
    }
}

fn flag(name: &str, path: &Path) -> OsString {
    let mut s = OsString::from(name);
    s.push(path.as_os_str());
    s
}

/// This run's `-var` and `-var-file` (absolute), for both engines.
fn var_args(cli: &Cli) -> Result<Vec<OsString>> {
    let mut out: Vec<OsString> = cli.var.iter().map(|v| format!("-var={v}").into()).collect();
    for f in &cli.var_file {
        let abs = std::path::absolute(f).with_context(|| format!("{}", f.display()))?;
        out.push(flag("-var-file=", &abs));
    }
    Ok(out)
}

fn read_json(path: &Path) -> Result<Value> {
    let bytes =
        std::fs::read(path).with_context(|| format!("Failed to read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("{} is not JSON", path.display()))
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut f = crate::private_fs::create_new(path)
        .with_context(|| format!("Failed to create {}", path.display()))?;
    f.write_all(bytes)
        .and_then(|()| f.sync_all())
        .with_context(|| format!("Failed to write {}", path.display()))
}

/// verify's override file: named to sort after any user override file (OpenTofu merges them
/// in lexical order, the last one winning).
const OVERRIDE_FILE: &str = "zzzz_oxid_verify_override.tf";

/// The names a user file may not take in the copy: ours, and the forms that would shadow it.
const OVERRIDE_NAMES: [&str; 4] = [
    "zzzz_oxid_verify_override.tf",
    "zzzz_oxid_verify_override.tofu",
    "zzzz_oxid_verify_override.tf.json",
    "zzzz_oxid_verify_override.tofu.json",
];

fn other_backend(what: String) -> anyhow::Error {
    anyhow::anyhow!(
        "verify refuses to run the reference: {what}, so OpenTofu would use the real backend, \
         not verify's copy of the state. Remove the backend or cloud block from the override \
         file (verify replaces the backend itself). Nothing was run."
    )
}

/// The copied root, override files merged, names the local backend on `ours` and no `cloud`.
fn refuse_other_backend(root: &Path, ours: &Path) -> Result<()> {
    let parsed = crate::hcl::parse_directory(root)
        .context("verify reads the copied configuration's backend before running OpenTofu")?;
    let settings = parsed.terraform_settings;
    if settings.as_ref().is_some_and(|t| t.cloud.is_some()) {
        return Err(other_backend(
            "the configuration has a `cloud` block".into(),
        ));
    }
    match crate::configured_source(root, &[])? {
        Some(crate::Configured::Local(s))
            if s.get("path").and_then(|v| v.as_str()) == Some(&*ours.to_string_lossy()) =>
        {
            Ok(())
        }
        Some(crate::Configured::Backend(kind, _)) => Err(other_backend(format!(
            "an override file sorting after {OVERRIDE_FILE} sets the backend to \"{kind}\""
        ))),
        _ => Err(other_backend(format!(
            "an override file sorting after {OVERRIDE_FILE} changes the local backend's path"
        ))),
    }
}

/// After `init`: OpenTofu recorded the local backend on `ours` (`.terraform/terraform.tfstate`).
fn refuse_initialized_backend(root: &Path, ours: &Path) -> Result<()> {
    let recorded = read_json(&root.join(".terraform/terraform.tfstate"))?;
    let kind = recorded.pointer("/backend/type").and_then(Value::as_str);
    let path = recorded
        .pointer("/backend/config/path")
        .and_then(Value::as_str);
    match (kind, path) {
        (Some("local"), Some(p)) if p == ours.to_string_lossy() => Ok(()),
        _ => Err(other_backend(format!(
            "OpenTofu initialized the backend {} instead of verify's",
            kind.unwrap_or("(none)")
        ))),
    }
}

/// The backend override: the local backend on the state copy, for both engines.
fn override_tf(state: &Path) -> String {
    let hcl = |p: PathBuf| {
        p.display()
            .to_string()
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
    };
    format!(
        "terraform {{\n  backend \"local\" {{\n    path          = \"{}\"\n    workspace_dir = \
         \"{}\"\n  }}\n}}\n",
        hcl(state.join("terraform.tfstate")),
        hcl(state.join("terraform.tfstate.d"))
    )
}

/// Import `plain` into a new SQLite database in `dir`, as workspace `name`, in an `import`
/// run (as `oxid import tfstate` records it).
async fn import_copy(cli: &Cli, dir: &Path, name: &str, plain: &str) -> Result<()> {
    let db = dir.join("oxid.db");
    let backend = crate::state::sqlite::SqliteBackend::open(&db.to_string_lossy())?;
    backend.initialize().await?;
    let id = backend.create_workspace(name).await?;
    let import = async {
        let holder = crate::state::lock::process_holder();
        let r = backend.import_tfstate(&id, plain, None, holder).await?;
        crate::record_import(&backend, &id, r.imported, None).await
    };
    crate::with_workspace_lock(cli, &backend, &id, import)
        .await
        .context("Importing the state copy into verify's database")
}

// ─── reference binary ───────────────────────────────────────────────────────

/// Refused unless a reference is named (`-reference PATH`, `OXID_REFERENCE_BIN`, or
/// `-reference-version`): `cutover` and `reconfirm` check it before they write anything.
pub(crate) fn require_reference(args: &ReferenceArgs) -> Result<()> {
    let named = args.reference.is_some()
        || std::env::var_os(REFERENCE_ENV).is_some_and(|v| !v.is_empty())
        || args.reference_version.is_some();
    match named {
        true => Ok(()),
        false => Err(refused(format!(
            "name the reference: -reference-version {} (downloaded and checked), or \
             -reference PATH / {REFERENCE_ENV} (an OpenTofu 1.11 or 1.12 binary)",
            reference::PINNED_VERSIONS.join(" or ")
        ))),
    }
}

/// The reference binary and what it is: `-reference PATH`, else `OXID_REFERENCE_BIN`, else the
/// pinned `-reference-version` download. In agent mode only the download.
async fn reference_binary(
    cli: &Cli,
    args: &ReferenceArgs,
    agent: bool,
) -> Result<(PathBuf, Reference)> {
    let named = match &args.reference {
        Some(p) => Some((p.clone(), "-reference")),
        None => std::env::var_os(REFERENCE_ENV)
            .filter(|v| !v.is_empty())
            .map(|v| (PathBuf::from(v), REFERENCE_ENV)),
    };
    if let (true, Some((_, by))) = (agent, &named) {
        return Err(refused(format!(
            "{by} is refused in agent mode: a binary an agent chose would read the state copy. \
             Use the pinned download, -reference-version {}",
            reference::PINNED_VERSIONS.join(" or ")
        )));
    }
    let (bin, unpacked_sha) = match named {
        Some((p, _)) => (p, None),
        None => {
            let Some(version) = &args.reference_version else {
                return Err(refused(format!(
                    "name the reference: -reference-version {} (downloaded and checked), or \
                     -reference PATH / {REFERENCE_ENV} (an OpenTofu 1.11 or 1.12 binary)",
                    reference::PINNED_VERSIONS.join(" or ")
                )));
            };
            let (bin, sha) = download(cli, version).await?;
            (bin, Some(sha))
        }
    };
    // Absolute: each step runs in the copied tree. A bare name is looked up on PATH.
    let bin = match bin.components().count() == 1 && !bin.exists() {
        true => std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|d| d.join(&bin))
            .find(|p| p.is_file())
            .unwrap_or(bin),
        false => bin,
    };
    let bin = std::path::absolute(&bin)?;
    let out = tokio::process::Command::new(&bin)
        .arg("version")
        .env_clear()
        .env("CHECKPOINT_DISABLE", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .await
        .map_err(|e| refused(format!("cannot run the reference {}: {e}", bin.display())))?;
    let text = String::from_utf8_lossy(&out.stdout);
    let (version, profile) = reference::parse_version_text(&text).map_err(refused)?;
    if let Some(want) = &args.reference_version {
        if want != &version {
            return Err(refused(format!(
                "-reference-version {want} was asked for, and the reference is OpenTofu {version}"
            )));
        }
    }
    let sha256 = match unpacked_sha {
        Some(sha) => sha,
        None => sha256_file(&bin)?,
    };
    Ok((
        bin,
        Reference {
            engine: "opentofu".into(),
            version,
            profile,
            sha256,
        },
    ))
}

fn refused(message: impl Into<String>) -> anyhow::Error {
    Refused::error("verify_reference", message.into())
}

fn sha256_file(path: &Path) -> Result<String> {
    use sha2::Digest;
    let bytes =
        std::fs::read(path).with_context(|| format!("Failed to read {}", path.display()))?;
    Ok(hex::encode(sha2::Sha256::digest(&bytes)))
}

/// The pinned release `version`, downloaded once into `<-w>/reference/<version>/` and checked
/// against its pin before it is unpacked; unpacked again from the checked archive every run.
async fn download(cli: &Cli, version: &str) -> Result<(PathBuf, String)> {
    use sha2::Digest;
    use std::io::Read as _;
    if !reference::PINNED_VERSIONS.contains(&version) {
        return Err(refused(format!(
            "OpenTofu {version} is not pinned: -reference-version takes {}",
            reference::PINNED_VERSIONS.join(" or ")
        )));
    }
    let target = reference::target();
    let Some(pin) = reference::pin(version, &target) else {
        return Err(refused(format!(
            "there is no pinned OpenTofu {version} download for {target}: pass -reference PATH"
        )));
    };
    let dir = Path::new(&cli.working_dir).join("reference").join(version);
    crate::private_fs::create_dir(&dir)?;
    let archive = dir.join(format!("tofu_{version}_{target}.zip"));
    let checked = |b: &[u8]| hex::encode(sha2::Sha256::digest(b)) == pin;
    let bytes = match std::fs::read(&archive) {
        Ok(b) if checked(&b) => b,
        _ => {
            let url = reference::archive_url(version, &target);
            eprintln!("  → Downloading OpenTofu {version} ({url})");
            let b = fetch(&url).await?;
            if !checked(&b) {
                return Err(refused(format!(
                    "the download of OpenTofu {version} ({url}) does not match its pinned \
                     SHA-256 {pin}: nothing was unpacked"
                )));
            }
            let _ = std::fs::remove_file(&archive);
            write_private(&archive, &b)?;
            b
        }
    };
    let exe = if cfg!(windows) { "tofu.exe" } else { "tofu" };
    let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).context("OpenTofu archive")?;
    let mut entry = zip
        .by_name(exe)
        .with_context(|| format!("the OpenTofu archive has no {exe}"))?;
    let mut unpacked = Vec::new();
    std::io::Read::read_to_end(&mut (&mut entry).take(DOWNLOAD_CAP), &mut unpacked)
        .context("Failed to unpack OpenTofu")?;
    let sha256 = hex::encode(sha2::Sha256::digest(&unpacked));
    let bin = dir.join(exe);
    let _ = std::fs::remove_file(&bin);
    write_private(&bin, &unpacked)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok((bin, sha256))
}

/// The most a reference download, or its unpacked binary, may be.
const DOWNLOAD_CAP: u64 = 150 * 1024 * 1024;

/// `url`'s body, over https only (redirects too), with connect and overall deadlines and
/// [`DOWNLOAD_CAP`].
async fn fetch(url: &str) -> Result<Vec<u8>> {
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::custom(|a| {
            if a.previous().len() >= 10 {
                a.error("too many redirects")
            } else if a.url().scheme() != "https" {
                a.error("redirect to a URL that is not https")
            } else {
                a.follow()
            }
        }))
        .connect_timeout(std::time::Duration::from_secs(30))
        .read_timeout(std::time::Duration::from_secs(60))
        .timeout(std::time::Duration::from_secs(600))
        .build()
        .context("creating the HTTP client")?;
    let mut resp = (http.get(url).send().await)
        .and_then(|r| r.error_for_status())
        .with_context(|| format!("Failed to download {url}"))?;
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.context("Failed to download OpenTofu")? {
        body.extend_from_slice(&chunk);
        if body.len() as u64 > DOWNLOAD_CAP {
            bail!(
                "the download of {url} is over {} MiB",
                DOWNLOAD_CAP / 1024 / 1024
            );
        }
    }
    Ok(body)
}

// ─── environment ────────────────────────────────────────────────────────────

type Env = BTreeMap<OsString, OsString>;

/// This process's environment as [`crate::provenance::child_env`] gives it to a provider,
/// without what neither engine may read: the CLI argument and data-dir overrides, the state
/// overrides, trace logging (it would write state and secrets to the log) and oxid's database
/// URLs; with `TF_WORKSPACE` naming `tf_ws`, one plugin cache and no checkpoint calls.
fn base_env(tf_ws: &str, cache: &Path) -> Env {
    let mut env: Env = std::env::vars_os().collect();
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    for k in remove {
        env.remove(&OsString::from(k));
    }
    env.retain(|k, _| {
        let k = k.to_string_lossy().to_ascii_uppercase();
        !(k.starts_with("TF_CLI_ARGS")
            || k.starts_with("TF_STATE")
            || k.starts_with("TF_LOG")
            || k == "TF_DATA_DIR"
            || k == "TF_REATTACH_PROVIDERS"
            || k == "RUST_LOG"
            || k == "TF_WORKSPACE"
            || k == "OXID_WORKSPACE"
            || k.starts_with("OXID_DATABASE")
            || k == "OXID_QUERY_DATABASE_URL"
            || (k.contains("PASSWORD") && k.starts_with("OXID_")))
    });
    env.extend(set.into_iter().map(|(k, v)| (k.into(), v.into())));
    if tf_ws != "default" {
        env.insert("TF_WORKSPACE".into(), tf_ws.into());
    }
    env.insert("CHECKPOINT_DISABLE".into(), "1".into());
    env.insert("TF_IN_AUTOMATION".into(), "1".into());
    env.insert("TF_PLUGIN_CACHE_DIR".into(), cache.into());
    env
}

/// What the state copy's encryption needs (`TF_ENCRYPTION` and the key variables the
/// `encryption` block reads), from this process's environment.
fn encryption_env() -> Env {
    let mut names = crate::state::keys::key_variable_envs();
    names.push("TF_ENCRYPTION".into());
    (names.into_iter())
        .filter_map(|k| std::env::var_os(&k).map(|v| (OsString::from(k), v)))
        .collect()
}

/// The reference's environment: none of oxid's variables.
fn reference_env(tf_ws: &str, cache: &Path) -> Env {
    let mut env = base_env(tf_ws, cache);
    env.retain(|k, _| {
        !k.to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("OXID_")
    });
    env.extend(encryption_env());
    env
}

/// oxid's child: the key this process imported the copy with (`OXID_STATE_*`, which
/// `child_env` strips), since the temporary database is sealed with it; not the old keys of a
/// rotation (`OXID_STATE_OLD_*`), which the copy was not sealed with. Never a database URL.
fn oxid_env(tf_ws: &str, cache: &Path) -> Env {
    let mut env = base_env(tf_ws, cache);
    for (k, v) in std::env::vars_os() {
        let name = k.to_string_lossy().to_ascii_uppercase();
        if name.starts_with("OXID_STATE_") && !name.starts_with("OXID_STATE_OLD_") {
            env.insert(k, v);
        }
    }
    env.extend(encryption_env());
    // Not in agent mode: its `show -json` would refuse a plan with sensitive values, and only
    // verify reads it (the report redacts them; in agent mode the plans are removed before the
    // report is written). Verify itself was checked in agent mode before it got here.
    env.remove(&OsString::from("OXID_AGENT_ID"));
    env.insert("OXID_AGENT_DETECT".into(), "0".into());
    env
}

/// The plugin cache both engines share: `TF_PLUGIN_CACHE_DIR` or the CLI configuration's
/// `plugin_cache_dir`, else `<-w>/reference/plugin-cache`.
fn plugin_cache(cli: &Cli) -> PathBuf {
    let (installation, _) = crate::provider::install::Installation::load(&[]);
    installation.plugin_cache_dir.unwrap_or_else(|| {
        let dir = Path::new(&cli.working_dir).join("reference/plugin-cache");
        std::path::absolute(&dir).unwrap_or(dir)
    })
}

/// Run one step of an engine in `dir`, its output appended to `log` (stdout to `stdout` when
/// given); a failure names the step and shows the log's end.
async fn step(
    bin: &Path,
    args: &[OsString],
    dir: &Path,
    env: &Env,
    log: &Path,
    stdout: Option<&Path>,
    what: &str,
) -> Result<()> {
    let log_file = crate::private_fs::open_append(log)?;
    let out: std::process::Stdio = match stdout {
        Some(p) => crate::private_fs::create_new(p)?.into(),
        None => log_file.try_clone()?.into(),
    };
    let mut cmd = tokio::process::Command::new(bin);
    cmd.args(args)
        .current_dir(dir)
        .env_clear()
        .envs(env)
        .stdin(std::process::Stdio::null())
        .stdout(out)
        .stderr(log_file)
        .kill_on_drop(true);
    // Its own process group, killed whole when the step is dropped (Ctrl-C, an error): the
    // providers the engine started go with it.
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("Failed to run {}", bin.display()))?;
    let _group = Group(child.id());
    let status = child.wait().await?;
    if status.success() {
        return Ok(());
    }
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let tail: Vec<&str> = text.lines().rev().take(20).collect();
    let tail: Vec<&str> = tail.into_iter().rev().collect();
    let shown = crate::executor::eval::mask_run_secrets(&tail.join("\n"));
    bail!(
        "verify's `{what}` failed ({status}); the end of its log:\n{shown}\nThe source state was \
         not touched."
    )
}

/// A child's process group, killed when dropped (a no-op once the group is gone).
struct Group(Option<u32>);

impl Drop for Group {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.0.and_then(|p| i32::try_from(p).ok()) {
            // SAFETY: kill has no memory preconditions; a negative pid names the group.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
}

// ─── configuration tree ─────────────────────────────────────────────────────

/// Notes on the `terraform_remote_state` data sources of `dirs` (design 0010, 8.1): one that
/// may read this workspace's own source (both engines then read it), and one whose backend's
/// credentials verify does not pass on (it fails in both engines).
fn remote_state_notes(root: &Path, dirs: &[PathBuf]) -> Vec<String> {
    use crate::config::types::{Expression, Value as Literal};
    let source = match crate::configured_source(root, &[]) {
        Ok(Some(crate::Configured::Backend(kind, _))) => kind,
        _ => "local".to_string(),
    };
    let mut out = Vec::new();
    for dir in dirs {
        let Ok(config) = crate::hcl::parse_directory(dir) else {
            continue;
        };
        let at = dir.strip_prefix(root).unwrap_or(dir).display().to_string();
        let at = match at.as_str() {
            "" => String::new(),
            d => format!(" (in {d})"),
        };
        for d in config
            .data_sources
            .iter()
            .filter(|d| d.resource_type == "terraform_remote_state")
        {
            let backend = match d.attributes.get("backend") {
                Some(Expression::Literal(Literal::String(b))) => b.clone(),
                _ => continue,
            };
            let name = format!("data.terraform_remote_state.{}{at}", d.name);
            if backend == source {
                out.push(format!(
                    "{name} reads a \"{backend}\" backend, as this workspace's source is: if it \
                     names this workspace's own state, both engines read the source (a read only)"
                ));
            }
            if ["pg", "http", "azurerm", "gcs"].contains(&backend.as_str()) {
                out.push(format!(
                    "{name} reads a \"{backend}\" backend: verify passes neither engine that \
                     backend's own credentials (PG_CONN_STR, TF_HTTP_USERNAME/PASSWORD, \
                     ARM_ACCESS_KEY, ARM_SAS_TOKEN, GOOGLE_BACKEND_CREDENTIALS), so a read that \
                     needs them fails in both"
                ));
            }
        }
    }
    out
}

/// The root and every local module directory it calls, transitively (canonical).
fn module_dirs(root: &Path) -> Vec<PathBuf> {
    let mut out = vec![root.to_path_buf()];
    let mut i = 0;
    while i < out.len() {
        let dir = out[i].clone();
        i += 1;
        let Ok(config) = crate::hcl::parse_directory(&dir) else {
            continue;
        };
        for m in &config.modules {
            if !(m.source.starts_with("./") || m.source.starts_with("../")) {
                continue;
            }
            if let Ok(d) = std::fs::canonicalize(dir.join(&m.source)) {
                if d.is_dir() && !out.contains(&d) {
                    out.push(d);
                }
            }
        }
    }
    out
}

fn common_ancestor(dirs: &[PathBuf]) -> PathBuf {
    let mut it = dirs.iter();
    let mut acc = it.next().cloned().unwrap_or_default();
    for d in it {
        while !d.starts_with(&acc) {
            if !acc.pop() {
                break;
            }
        }
    }
    acc
}

/// Copy `from` (inside `top`) to `into`, without `.terraform`, `.oxid`, `.git` and the root's own
/// local state (each engine gets the copy elsewhere). A symlink is copied as the file it names
/// only when that is inside `top`, else skipped with a note.
fn copy_tree(
    top: &Path,
    from: &Path,
    into: &Path,
    copied: &mut u64,
    notes: &mut Vec<String>,
) -> Result<()> {
    crate::private_fs::create_dir(into)?;
    let top_canon = std::fs::canonicalize(top)?;
    for e in
        std::fs::read_dir(from).with_context(|| format!("Failed to read {}", from.display()))?
    {
        let e = e?;
        let name = e.file_name();
        let n = name.to_string_lossy();
        // The root's own local state is not configuration (another `.tfstate`, which a
        // `terraform_remote_state` may read, is).
        let own_state = [
            "terraform.tfstate",
            "terraform.tfstate.backup",
            "terraform.tfstate.d",
            ".terraform.tfstate.lock.info",
        ];
        let skipped = [".terraform", ".oxid", ".git"].contains(&n.as_ref())
            || (from == top
                && (own_state.contains(&n.as_ref()) || OVERRIDE_NAMES.contains(&n.as_ref())));
        if skipped {
            continue;
        }
        let path = e.path();
        let meta = std::fs::symlink_metadata(&path)?;
        let (path, meta) = match meta.file_type().is_symlink() {
            false => (path, meta),
            true => match std::fs::canonicalize(&path) {
                // A file inside the directory only: a directory link could loop.
                Ok(t) if t.starts_with(&top_canon) && t.is_file() => {
                    let m = std::fs::metadata(&t)?;
                    (t, m)
                }
                _ => {
                    notes.push(format!(
                        "skipped the symlink {} (it names a directory, or something outside {})",
                        path.display(),
                        top.display()
                    ));
                    continue;
                }
            },
        };
        let dest = into.join(&name);
        if meta.is_dir() {
            copy_tree(top, &path, &dest, copied, notes)?;
        } else if meta.is_file() {
            *copied += meta.len();
            if *copied > TREE_CAP {
                bail!(
                    "the configuration to copy is over {} MiB: verify copies the root and local \
                     module directories (without .terraform, .oxid and .git)",
                    TREE_CAP / 1024 / 1024
                );
            }
            std::fs::copy(&path, &dest)
                .with_context(|| format!("Failed to copy {}", path.display()))?;
        }
    }
    Ok(())
}

// ─── accepted differences ───────────────────────────────────────────────────

fn read_accepted(path: Option<&Path>) -> Result<Vec<Accepted>> {
    let Some(path) = path else {
        return Ok(Vec::new());
    };
    let bytes =
        std::fs::read(path).with_context(|| format!("Failed to read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| {
        format!(
            "{}: not a JSON list of accepted differences ({{\"address\", \"path\", \"reason\", \
             \"accepted_by\", \"accepted_at\", \"reference\"}})",
            path.display()
        )
    })
}

// ─── temporary directory ────────────────────────────────────────────────────

/// Verify's temporary directory: a new random name made with one non-recursive `mkdir` at 0700
/// that fails if the name exists, checked to be a directory this user owns, mode 0700; removed
/// when dropped unless kept.
struct TempDir {
    path: PathBuf,
    keep: std::cell::Cell<bool>,
}

impl TempDir {
    fn create(parent: &Path) -> Result<TempDir> {
        for _ in 0..8 {
            let id = &uuid::Uuid::new_v4().simple().to_string()[..16];
            let path = parent.join(format!("{TMP_PREFIX}{id}"));
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            match builder.create(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(e).with_context(|| format!("Failed to create {}", path.display()))
                }
            }
            #[cfg(windows)]
            crate::private_fs::owner_only(&path);
            let dir = TempDir {
                path,
                keep: std::cell::Cell::new(false),
            };
            if !private_dir(&dir.path) {
                bail!(
                    "{} is not a directory of this user's with mode 0700 after it was made: \
                     verify does not use it",
                    dir.path.display()
                );
            }
            // Who holds it: the sweep of another verify leaves a live one alone.
            write_private(
                &dir.path.join(PID_FILE),
                std::process::id().to_string().as_bytes(),
            )?;
            return Ok(dir);
        }
        bail!(
            "could not make a new temporary directory in {}",
            parent.display()
        )
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn keep(&self) -> PathBuf {
        self.keep.set(true);
        // The sweep never removes a kept directory; at worst an unmarked one goes after a day.
        let _ = std::fs::write(self.path.join(KEPT_FILE), "");
        self.path.clone()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if !self.keep.get() {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

/// A real directory (not a link) this user owns, mode 0700 (on Unix).
fn private_dir(path: &Path) -> bool {
    let Ok(m) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if !m.file_type().is_dir() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: getuid has no preconditions.
        let me = unsafe { libc::getuid() };
        m.uid() == me && m.mode() & 0o777 == 0o700
    }
    #[cfg(not(unix))]
    true
}

/// The file naming the pid of the verify that made the directory.
const PID_FILE: &str = "pid";

/// The file marking a directory `-keep` kept: the person removes it, never the sweep.
const KEPT_FILE: &str = "kept";

/// Whether the verify that made `dir` still runs (its pid file names a live process).
fn held_by_live_process(dir: &Path) -> bool {
    let pid = std::fs::read_to_string(dir.join(PID_FILE)).ok();
    let Some(pid) = pid.and_then(|p| p.trim().parse::<i32>().ok()) else {
        return false;
    };
    #[cfg(unix)]
    {
        // SAFETY: signal 0 only checks that the process exists.
        unsafe { libc::kill(pid, 0) == 0 }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

/// Remove this user's verify directories older than 24 hours (a killed verify's), but never
/// one `-keep` kept.
fn sweep_stale(parent: &Path) {
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    let day = std::time::Duration::from_secs(24 * 3600);
    for e in entries.flatten() {
        let path = e.path();
        let name = e.file_name();
        if !name.to_string_lossy().starts_with(TMP_PREFIX) || !private_dir(&path) {
            continue;
        }
        let old = (std::fs::symlink_metadata(&path).and_then(|m| m.modified()))
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > day);
        if old && !held_by_live_process(&path) && !path.join(KEPT_FILE).exists() {
            let _ = std::fs::remove_dir_all(&path);
        }
    }
}
