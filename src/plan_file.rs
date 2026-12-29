//! Saved plans (`plan -out`, `apply PLANFILE`, `show PLANFILE`): the file format, what it is
//! bound to (configuration, variables, lock file) and reading it back. Moved from `main.rs`
//! unchanged (design 0010, 16.1).

use std::path::Path;

use anyhow::{bail, Context, Result};

use crate::executor::engine::PlanOptions;
use crate::{
    config, executor, hcl, loader, provenance, provider, refuse_agent_override, replan_advice,
    revision, shell_word, state, Cli, PlanOrigin,
};

/// v2 (design 0010, 12.4): the configuration and variable digests are keyed commitments
/// (HMAC-SHA-256 with the workspace's [`CommitKey`](state::commit_key::CommitKey)), so the file
/// holds no unkeyed hash of a variable's value. 0.11.3 refuses it as an unknown format, and this
/// oxid refuses a v1 file likewise: plans never crossed versions.
pub(crate) const PLAN_FILE_FORMAT: &str = "oxid-plan-v2";

/// A plan file: `body` (a [`SavedPlan`] as JSON) kept as the exact bytes `sha256` covers.
/// Integrity only: anyone who can write the file can also recompute the hash.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct PlanFile {
    pub(crate) format: String,
    pub(crate) sha256: String,
    pub(crate) body: String,
    /// The key row the commitments' key was derived from (none: the workspace's plan key).
    /// Only selects the key: a changed one fails the commitments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) commit_kid: Option<String>,
    /// HMAC-SHA-256 of `body` with the commitment key: whoever edits a plain file can recompute
    /// `sha256`, not this, so the plan's actions and options are the ones `oxid plan` wrote.
    #[serde(default)]
    pub(crate) body_mac: String,
}

/// The [`PlanFile::body_mac`] input before the body.
const BODY_MAC: &[u8] = b"body\0";

/// What `oxid apply <file>` checks before applying `plan` (besides each row's version, in
/// the plan): same oxid, workspace, configuration and variables, and lock file.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct SavedPlan<P> {
    pub(crate) oxid_version: String,
    pub(crate) workspace: String,
    pub(crate) workspace_id: String,
    /// [`config_digest`] when made; in the file, its commitment ([`commit_config`]).
    #[serde(rename = "config_commitment")]
    pub(crate) config_sha256: String,
    pub(crate) lock_sha256: Option<String>,
    pub(crate) destroy: bool,
    /// The `-target`s it was made with, to name the command that makes it again.
    #[serde(default)]
    pub(crate) targets: Vec<String>,
    /// The `-exclude`s, `-replace`s and `-refresh-only` it was made with, likewise.
    #[serde(default)]
    pub(crate) excludes: Vec<String>,
    #[serde(default)]
    pub(crate) replace: Vec<String>,
    #[serde(default)]
    pub(crate) refresh_only: bool,
    /// The root module's ephemeral variables (names only, never a value or its hash): those
    /// without a default must be set again at apply.
    #[serde(default)]
    pub(crate) ephemeral_variables: Vec<String>,
    /// Each variable's commitment ([`commit_variables`]) at plan time, and the `-var`/
    /// `-var-file` options (no values): an apply without the same values is told which.
    #[serde(default)]
    pub(crate) variables: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) var_options: Vec<String>,
    /// Who made the plan: self-asserted by whoever can write the file, so sanitized again
    /// when read.
    #[serde(default)]
    pub(crate) made_by: Option<state::models::PlanMaker>,
    /// The configuration revision it was planned from: an apply in another checkout is checked
    /// and stamped with it (design 0008, 21.4).
    #[serde(default)]
    pub(crate) revision: Option<state::models::Revision>,
    /// The run's secrets the plan holds, which apply may not meet again (a remote state's
    /// sensitive outputs): what it must seal at rest. Only in a file that is itself encrypted.
    #[serde(default)]
    pub(crate) secrets: Vec<String>,
    /// Whether its plan read a `terraform_remote_state` with a sensitive output (`None`: it
    /// read none): agent mode refuses `show -json` of the file on `true`, and its apply records
    /// it as a run that read them does.
    #[serde(default)]
    pub(crate) read_remote_sensitive: Option<bool>,
    /// Whether agent mode refused this workspace's values when the plan was made
    /// (`state::models::remote_values_refused`): `show` of the file is refused from it alone,
    /// wherever it is read.
    #[serde(default)]
    pub(crate) show_refused: bool,
    /// What `-allow-stale-for` let through when it was made: (address, the run that last wrote
    /// it). Apply lets each through again, as Terraform carries a plan's options, but only over
    /// that same writer (not `-allow-stale`, which names no address).
    #[serde(default)]
    pub(crate) allow_stale_for: Vec<(String, Option<String>)>,
    /// The providers' cloud identities when it was made (`provenance::cloud_identities`): an
    /// apply whose providers are configured for another account, region, principal or profile
    /// is refused.
    #[serde(default)]
    pub(crate) cloud_identities: Option<serde_json::Value>,
    pub(crate) plan: P,
    /// The file's SHA-256, from `read_plan_file`: not part of the body it covers.
    #[serde(skip)]
    pub(crate) sha256: String,
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(data))
}

/// SHA-256 over the configuration files (names and contents) and the resolved variable values.
pub(crate) fn config_digest(
    cli: &Cli,
    workspace: &config::types::WorkspaceConfig,
) -> Result<String> {
    use sha2::Digest;
    let root = Path::new(&cli.config);
    // The files the loader reads: a stray .yml next to .tf files is not one of them.
    let mode = loader::detect_mode(root);
    let mut files = match root.is_file() {
        true => vec![root.to_path_buf()],
        false => std::fs::read_dir(root)?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| match mode {
                            loader::ConfigMode::Hcl => hcl::is_config_file(n),
                            loader::ConfigMode::Yaml => n.ends_with(".yaml") || n.ends_with(".yml"),
                        })
            })
            .collect(),
    };
    files.sort();
    let mut h = sha2::Sha256::new();
    for file in &files {
        let data = std::fs::read(file).with_context(|| format!("reading {}", file.display()))?;
        // Name, length, contents: no two file sets hash the same input.
        h.update(file.file_name().unwrap_or_default().as_encoded_bytes());
        h.update([0]);
        h.update((data.len() as u64).to_le_bytes());
        h.update(&data);
    }
    // Every module's configuration files (by path) and the installed modules' manifest.
    let mut dirs: Vec<std::path::PathBuf> = executor::engine::config_tree(workspace)
        .into_iter()
        .flat_map(|(_, ws)| ws.modules.iter().map(|m| m.dir.clone()))
        .collect();
    dirs.sort();
    dirs.dedup();
    let mut module_files: Vec<std::path::PathBuf> = Vec::new();
    for dir in &dirs {
        for e in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
            let p = e?.path();
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default();
            if p.is_file() && hcl::is_config_file(name) {
                module_files.push(p);
            }
        }
    }
    module_files.sort();
    module_files.push(Path::new(".terraform/modules/modules.json").to_path_buf());
    for file in &module_files {
        let Ok(data) = std::fs::read(file) else {
            continue; // no manifest: only local modules
        };
        h.update(file.as_os_str().as_encoded_bytes());
        h.update([0]);
        h.update((data.len() as u64).to_le_bytes());
        h.update(&data);
    }
    h.update(serde_json::to_vec(&variable_values(workspace)?)?);
    Ok(hex::encode(h.finalize()))
}

/// Each root variable's value in cty's JSON with its type, so a value of another type differs.
/// Ephemeral variables are left out: a saved plan holds no hash of their values, and a value
/// given again at apply may differ.
pub(crate) fn variable_values(
    workspace: &config::types::WorkspaceConfig,
) -> Result<std::collections::BTreeMap<String, String>> {
    let ephemeral = ephemeral_variables(workspace);
    executor::engine::build_variable_defaults(workspace)?
        .into_iter()
        .filter(|(k, _)| !ephemeral.contains(k))
        .map(|(k, v)| {
            let json = crate::cty::json::encode(&v.unmark_deep().0, &crate::cty::Type::Dynamic)?;
            Ok((k, json))
        })
        .collect()
}

/// The commitment to a configuration digest: keyed, so it says nothing about the inputs to
/// whoever lacks the key. Over the digest made when the configuration was loaded (an edit
/// during the plan is not bound to it), not a second read of the files.
pub(crate) fn commit_config(key: &[u8; 32], digest: &str) -> String {
    state::commit_key::commit(key, &[digest.as_bytes()])
}

/// Each root variable's commitment: HMAC-SHA-256 of its name, a zero byte and its cty JSON.
pub(crate) fn commit_variables(
    key: &[u8; 32],
    workspace: &config::types::WorkspaceConfig,
) -> Result<std::collections::BTreeMap<String, String>> {
    Ok(variable_values(workspace)?
        .into_iter()
        .map(|(k, json)| {
            let tag = state::commit_key::commit(key, &[k.as_bytes(), &[0], json.as_bytes()]);
            (k, tag)
        })
        .collect())
}

/// The names of the root module's ephemeral variables, sorted.
pub(crate) fn ephemeral_variables(workspace: &config::types::WorkspaceConfig) -> Vec<String> {
    let mut names: Vec<String> = (workspace.variables.iter())
        .filter(|v| v.ephemeral)
        .map(|v| v.name.clone())
        .collect();
    names.sort();
    names
}

/// A saved plan holds no ephemeral value, so each of its ephemeral variables without a default
/// must be set again at apply (`-var`, `-var-file`, `TF_VAR_*`); refused with their names
/// otherwise.
pub(crate) fn check_ephemeral_given(
    saved: &[String],
    workspace: &config::types::WorkspaceConfig,
    path: &str,
) -> Result<()> {
    let missing: Vec<&str> = (workspace.variables.iter())
        .filter(|v| v.ephemeral && saved.contains(&v.name))
        .filter(|v| !v.from_input && v.default.is_none())
        .map(|v| v.name.as_str())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(state::error::Refused::with_details(
        "usage",
        format!(
            "{path} was made with the ephemeral variable(s) {}, which a saved plan does not \
             keep: set them again to apply it (-var, -var-file or TF_VAR_*).",
            missing.join(", ")
        ),
        serde_json::json!({ "ephemeral_variables": missing }),
    ))
}

/// The `-var` (name only) and `-var-file` options of this command, as words to show.
pub(crate) fn var_options() -> Vec<String> {
    crate::hcl::cli_vars()
        .iter()
        .map(|v| match v {
            crate::hcl::CliVar::Var(s) => {
                let name = s.split_once('=').map_or(s.as_str(), |(n, _)| n);
                format!("-var {}", shell_word(&format!("{name}=…")))
            }
            crate::hcl::CliVar::File(f) => shell_word(&format!("-var-file={}", f.display())),
        })
        .collect()
}

/// The configuration digest and the lock file digest a saved plan is bound to.
/// shortcut: hashed just after the configuration is loaded, not from the bytes the loader read,
/// so an edit in that instant is missed; hash inside the loader if that ever matters.
pub(crate) fn digests(
    cli: &Cli,
    workspace: &config::types::WorkspaceConfig,
) -> Result<(String, Option<String>)> {
    Ok((config_digest(cli, workspace)?, lock_digest()?))
}

/// SHA-256 of `.terraform.lock.hcl` (provider versions and package hashes), if there is one.
pub(crate) fn lock_digest() -> Result<Option<String>> {
    match std::fs::read(provider::lockfile::LOCK_FILE_NAME) {
        Ok(data) => Ok(Some(sha256_hex(&data))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).context("reading .terraform.lock.hcl"),
    }
}

/// Read a plan file written by `plan -out`, refusing one modified or damaged since. `origin` is
/// set as soon as the file is known intact, so a refusal after that can record the plan.
pub(crate) fn read_plan_file(
    path: &str,
    origin: &mut Option<PlanOrigin>,
) -> Result<SavedPlan<executor::engine::PlanSummary>> {
    read_plan_bytes(path, read_plan_data(path)?, origin)
}

pub(crate) fn read_plan_data(path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).context(format!("Failed to read plan file: {}", path))
}

/// [`read_plan_file`] of the file's bytes as read once (`data`), so what is checked is what is
/// applied.
pub(crate) fn read_plan_bytes(
    path: &str,
    data: Vec<u8>,
    origin: &mut Option<PlanOrigin>,
) -> Result<SavedPlan<executor::engine::PlanSummary>> {
    read_plan_envelope(path, data, origin, None)
}

/// Refuse a plan made for another workspace than `ws` (named or not, of another state).
fn refuse_other_workspace(
    path: &str,
    workspace: &str,
    workspace_id: &str,
    ws: &state::models::Workspace,
) -> Result<()> {
    if workspace_id == ws.id {
        return Ok(());
    }
    // Same name: another state (another state directory or database).
    match workspace == ws.name {
        true => bail!(
            "{path} is a plan for workspace \"{workspace}\" of another state (workspace id \
             {workspace_id}), not the state selected here (workspace id {}): apply it with the \
             state it was made against, or plan again.",
            ws.id
        ),
        false => bail!(
            "{path} is a plan for workspace \"{workspace}\", but workspace \"{}\" is selected.",
            ws.name
        ),
    }
}

/// [`read_plan_bytes`]; with the workspace's commitment `key`, the body's MAC is checked
/// before anything in it is read (apply), and the file must name that key.
fn read_plan_envelope(
    path: &str,
    data: Vec<u8>,
    origin: &mut Option<PlanOrigin>,
    key: Option<(&state::commit_key::CommitKey, &state::models::Workspace)>,
) -> Result<SavedPlan<executor::engine::PlanSummary>> {
    let data = state::crypto::open_file(state::crypto::FileKind::Plan, data)?;
    // Parse errors are not shown: serde's messages can quote values, which may be secrets.
    let file: PlanFile = serde_json::from_slice(&data).map_err(|_| {
        anyhow::anyhow!(
            "{path} is not an oxid plan file (those from older oxid versions cannot be read), \
             or it is truncated or corrupt"
        )
    })?;
    if file.format != PLAN_FILE_FORMAT {
        bail!(
            "{path}: unsupported plan file format {:?} (this oxid reads {PLAN_FILE_FORMAT}). Re-run `oxid plan -out`.",
            file.format
        );
    }
    if sha256_hex(file.body.as_bytes()) != file.sha256 {
        bail!(
            "{path}: integrity check failed: the plan file was modified or damaged after `oxid plan` wrote it. Re-run `oxid plan -out`."
        );
    }
    if let Some((key, ws)) = key {
        // Another workspace's plan has another key: said as that (read only to refuse).
        #[derive(serde::Deserialize)]
        struct For {
            workspace: String,
            workspace_id: String,
        }
        if let Ok(f) = serde_json::from_str::<For>(&file.body) {
            refuse_other_workspace(path, &f.workspace, &f.workspace_id, ws)?;
        }
        let stale = |why: &str| {
            state::error::Refused::error(
                "saved_plan_mismatch",
                format!("Saved plan is stale: {why}. Plan again: `oxid plan -out={path}`."),
            )
        };
        if key.made {
            return Err(stale(
                "the workspace's plan key changed since it was made (none was kept beside the \
                 database: restored without its .plan-keys directory?)",
            ));
        }
        if key.kid != file.commit_kid {
            return Err(stale(
                "the workspace's plan key changed since it was made (a rekey, or encryption \
                 enabled or disabled)",
            ));
        }
        if !state::commit_key::verify(&key.key, &[BODY_MAC, file.body.as_bytes()], &file.body_mac) {
            return Err(state::error::Refused::error(
                "plan_file_invalid",
                format!(
                    "{path} was changed after `oxid plan` wrote it (its MAC does not check): \
                     plan again, `oxid plan -out={path}`. Nothing was applied."
                ),
            ));
        }
    }
    *origin = Some(PlanOrigin {
        sha256: file.sha256.clone(),
        made_by: None,
    });
    // The version first: another version may not parse.
    #[derive(serde::Deserialize)]
    struct Made {
        oxid_version: String,
        // Absent from files of versions that did not record it.
        targets: Option<Vec<String>>,
        #[serde(default)]
        excludes: Vec<String>,
        #[serde(default)]
        replace: Vec<String>,
        #[serde(default)]
        refresh_only: bool,
    }
    let made: Made = serde_json::from_str(&file.body)
        .map_err(|_| anyhow::anyhow!("{path}: the plan in the file could not be read"))?;
    if made.oxid_version != env!("CARGO_PKG_VERSION") {
        let opts = PlanOptions {
            targets: made.targets.clone().unwrap_or_default(),
            excludes: made.excludes,
            replace: made.replace,
            refresh_only: made.refresh_only,
            ..PlanOptions::default()
        };
        return Err(state::error::Refused::error(
            "saved_plan_mismatch",
            format!(
                "{path} was made by oxid {}, this is oxid {}. {}{}",
                made.oxid_version,
                env!("CARGO_PKG_VERSION"),
                replan_advice(&opts, Some(path), true),
                match made.targets {
                    Some(_) => "",
                    None => " Add the -target options it was made with, if any.",
                }
            ),
        ));
    }
    let mut saved: SavedPlan<executor::engine::PlanSummary> = serde_json::from_str(&file.body)
        .map_err(|_| anyhow::anyhow!("{path}: the plan in the file could not be read"))?;
    saved.made_by = saved.made_by.map(provenance::sanitize_plan_maker);
    executor::eval::note_run_secrets(&saved.secrets);
    if let Some(sensitive) = saved.read_remote_sensitive {
        executor::eval::note_remote_read(sensitive);
    }
    saved.sha256 = file.sha256;
    if let Some(origin) = origin {
        origin.made_by = saved.made_by.clone();
    }
    Ok(saved)
}

/// The plan in `path` and the options it was made with (`origin`: the plan, once read), if it
/// was made from what is here now (the oxid version is checked when it is read): the same
/// selected workspace, configuration and variable values (its ephemeral variables set again),
/// and lock file. Row versions are checked later, under the locks, as for any plan.
pub(crate) fn saved_plan_for(
    path: &str,
    // The file's bytes, read once
    data: Vec<u8>,
    // `digests` of the configuration loaded for this apply
    (config_sha256, lock_sha256): (String, Option<String>),
    // The workspace's commitment key (design 0010, 12.4)
    key: Option<&state::commit_key::CommitKey>,
    ws: &state::models::Workspace,
    workspace: &config::types::WorkspaceConfig,
    origin: &mut Option<PlanOrigin>,
) -> Result<(executor::engine::PlanSummary, PlanOptions)> {
    // Sealed with the workspace's key: authenticated, so what it says can be trusted. A plain
    // file's own SHA-256 can be recomputed by whoever edits it.
    let envelope = state::crypto::file_envelope(&data);
    let sealed = envelope.is_some();
    // Sealed with another data key than the workspace's current one: made before a rekey (or
    // a lost-key disable), whose new key encryption key does not open it.
    if let (Some(e), Some(current)) = (&envelope, key.and_then(|k| k.kid.as_deref())) {
        if e.kid != current {
            return Err(state::error::Refused::error(
                "saved_plan_mismatch",
                format!(
                    "Saved plan is stale: {path} is sealed with data key {}, and workspace \"{}\" \
                     now uses key {current} (a rekey since it was made). Plan again: `oxid plan \
                     -out={path}`.",
                    e.kid, ws.name
                ),
            ));
        }
    }
    let key = key.context("no plan commitment key for this workspace")?;
    let saved = read_plan_envelope(path, data, origin, Some((key, ws)))?;
    let key = &key.key;
    revision::allow_stale_writers(saved.allow_stale_for.clone());
    // An agent may not apply a human's override (a plan file is whoever wrote it's word).
    refuse_agent_override()?;
    let opts = PlanOptions {
        targets: saved.targets.clone(),
        excludes: saved.excludes.clone(),
        replace: saved.replace.clone(),
        refresh_only: saved.refresh_only,
        ..PlanOptions::default()
    };
    let stale = |what: &str| {
        state::error::Refused::error(
            "saved_plan_mismatch",
            format!(
                "Saved plan is stale: {what} changed since it was made. {}",
                replan_advice(&opts, Some(path), true)
            ),
        )
    };
    if saved.destroy {
        bail!("{path} is a destroy plan: applying saved destroy plans is not supported yet. Run `oxid destroy`.");
    }
    if !state::commit_key::verify(key, &[config_sha256.as_bytes()], &saved.config_sha256) {
        let now = variable_values(workspace)?;
        let same = |k: &str| match (saved.variables.get(k), now.get(k)) {
            (Some(tag), Some(json)) => {
                state::commit_key::verify(key, &[k.as_bytes(), &[0], json.as_bytes()], tag)
            }
            _ => false,
        };
        let differ: Vec<&str> = (saved.variables.keys().chain(now.keys()))
            .filter(|k| !same(k))
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if differ.is_empty() {
            return Err(stale("the configuration"));
        }
        if saved.variables.is_empty() && !now.is_empty() {
            // Saved by a build that did not record them.
            return Err(stale("the configuration or a variable value"));
        }
        let made_with = match saved.var_options.is_empty() {
            true => "no -var or -var-file options".to_string(),
            false => saved.var_options.join(" "),
        };
        return Err(state::error::Refused::error(
            "saved_plan_mismatch",
            format!(
                "Saved plan is stale: variable(s) {} have other values than when {path} was made. \
                 The plan was made with {made_with}: apply it with the same -var and -var-file \
                 options, and the same TF_VAR_* environment variables and .tfvars files. If the \
                 configuration changed instead: {}",
                differ.join(", "),
                replan_advice(&opts, Some(path), true)
            ),
        ));
    }
    if saved.lock_sha256 != lock_sha256 {
        return Err(stale("the provider lock file (.terraform.lock.hcl)"));
    }
    check_ephemeral_given(&saved.ephemeral_variables, workspace, path)?;
    // The providers must be configured for the same cloud identities at apply.
    provenance::expect_cloud(saved.cloud_identities.clone());
    // A sealed plan is applied with the revision it was planned from; this checkout's
    // repository answers. A plain one could claim any commit (the pinned one, say): the
    // checkout's own revision stands, and its configuration is the plan's (checked above).
    if let (Some(mut planned), Some(mut current), true) =
        (saved.revision, revision::current(), sealed)
    {
        // The file is self-asserted: an id that is not one is unknown.
        let id = |v: Option<String>| v.filter(|s| revision::is_object_id(s));
        planned.commit = id(planned.commit);
        planned.tree = id(planned.tree);
        current.revision = planned;
        revision::set_current(current);
    }
    Ok((saved.plan, opts))
}

/// Write `saved` to `path` (owner-only, replacing it), sealed with the workspace's `keys` when
/// it is encrypted; refused unencrypted where the configuration enforces encryption. `key` is
/// the workspace's commitment key (design 0010, 12.4): `saved`'s configuration digest and
/// variables are replaced by their commitments. Returns the file's SHA-256.
pub(crate) fn write(
    path: &str,
    saved: &mut SavedPlan<&executor::engine::PlanSummary>,
    keys: Option<&state::crypto::WorkspaceKeys>,
    key: Option<&state::commit_key::CommitKey>,
    workspace: &config::types::WorkspaceConfig,
) -> Result<String> {
    let key = key.context("no plan commitment key for this workspace")?;
    saved.config_sha256 = commit_config(&key.key, &saved.config_sha256);
    saved.variables = commit_variables(&key.key, workspace)?;
    let mut body = serde_json::to_string(&saved).context("Failed to serialize plan")?;
    if keys.is_some() {
        // Only secrets the plan already holds: adds nothing at rest, and lets apply seal
        // what it will not meet again (a remote state's sensitive outputs). Looked for as
        // the body writes them too: JSON escapes a newline, a quote or a backslash.
        let ephemerals = executor::journal::scanned();
        saved.secrets = (executor::eval::run_secrets().into_iter())
            .filter(|s| body.contains(s.as_str()) || body.contains(&crate::json_escaped(s)))
            .filter(|s| !ephemerals.iter().any(|e| s.contains(e.as_str())))
            .collect();
        body = serde_json::to_string(&saved).context("Failed to serialize plan")?;
    }
    executor::journal::assert_no_ephemeral_bytes(&body)?;
    let file = PlanFile {
        format: PLAN_FILE_FORMAT.to_string(),
        sha256: sha256_hex(body.as_bytes()),
        body_mac: state::commit_key::commit(&key.key, &[BODY_MAC, body.as_bytes()]),
        body,
        commit_kid: key.kid.clone(),
    };
    if keys.is_none() {
        // `plan { enforced = true }` and a workspace not encrypted (yet).
        crate::refuse_unencrypted(
            workspace.terraform_settings.as_ref(),
            "plan",
            "oxid plan -out",
            true,
        )?;
    }
    let sealed = state::crypto::seal_file(
        state::crypto::FileKind::Plan,
        keys,
        serde_json::to_vec(&file)?,
    )?;
    crate::write_private_file(Path::new(path), &sealed)
        .context(format!("Failed to write plan file: {}", path))?;
    Ok(file.sha256)
}
