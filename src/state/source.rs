//! Where a workspace's Terraform state came from: kept with each import and sync run as `provenance_json.state_source`,
//! so no migration. A directory whose source does not match its workspace's is refused
//! (`state_mismatch`) instead of planning against another project's state.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::backends::{self, Settings};

/// The key in `provenance_json`.
pub const KEY: &str = "state_source";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Source {
    /// Where it was read from, for messages (`s3://b/k`, a file, `standard input`).
    pub label: String,
    /// SHA-256 of the backend settings that decide what is read ([`settings_hash`]); none for
    /// a file or standard input, whose lineage identifies them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default)]
    pub lineage: Option<String>,
    #[serde(default)]
    pub serial: Option<u64>,
    /// The Terraform workspace read; `terraform.workspace` evaluates to it.
    #[serde(default)]
    pub workspace: Option<String>,
    /// The source is a backend oxid reads (not a file or standard input).
    #[serde(default)]
    pub backend: bool,
    /// Read with `-backend-config` (a partial configuration): `hash` covers those settings,
    /// which a later `init` without them cannot know.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// [`config_hash`]: the same settings as `hash`, from the configuration and
    /// `-backend-config` only (no environment variable, URL queries dropped). Recorded from
    /// 0.11.3 on; older sources have only `hash` (design 0009, 5.2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_hash: Option<String>,
}

/// The version of a backend's state object (design 0010, 5.6), from the response its reader
/// already gets: what the source watch compares, with [`SourceVersion::same_object`] (`==`
/// compares every field, so a full read's never equals a metadata call's).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceVersion {
    /// s3 `GetObject` ETag; azurerm ETag; http ETag header if sent.
    pub etag: Option<String>,
    /// s3 `x-amz-version-id` when the bucket is versioned.
    pub version_id: Option<String>,
    /// gcs `x-goog-generation`.
    pub generation: Option<String>,
    /// HCP current-state-version `data.id`.
    pub state_version_id: Option<String>,
    /// Every backend: SHA-256 of the body read.
    pub content_sha256: Option<String>,
    pub lineage: Option<String>,
    pub serial: Option<u64>,
}

impl SourceVersion {
    /// The version of a state body read: its SHA-256, lineage and serial (the reader adds what
    /// its backend's response says).
    pub fn of_body(state_json: &str) -> SourceVersion {
        let (lineage, serial) = lineage_serial(state_json);
        SourceVersion {
            content_sha256: Some(hex::encode(Sha256::digest(state_json.as_bytes()))),
            lineage,
            serial,
            ..SourceVersion::default()
        }
    }

    /// Whether `now` is the same state object as `self` (design 0010, 5.6): by the s3 version
    /// id when both have one, else the gcs generation, else the HCP state version id; else an
    /// equal ETag is the same; else the content hash. `None` when these cannot tell: an ETag
    /// that changed without both content hashes (an azurerm lock rewrites the blob's metadata,
    /// a new ETag for the same state), or nothing in common. The caller then reads the body
    /// and asks again.
    pub fn same_object(&self, now: &SourceVersion) -> Option<bool> {
        let both = |a: &Option<String>, b: &Option<String>| match (a, b) {
            (Some(a), Some(b)) => Some(a == b),
            _ => None,
        };
        both(&self.version_id, &now.version_id)
            .or_else(|| both(&self.generation, &now.generation))
            .or_else(|| both(&self.state_version_id, &now.state_version_id))
            .or_else(|| both(&self.etag, &now.etag).filter(|same| *same))
            .or_else(|| both(&self.content_sha256, &now.content_sha256))
    }
}

impl Source {
    /// The source recorded in a run's `provenance_json`, if any.
    pub fn from_provenance(provenance: &serde_json::Value) -> Option<Source> {
        serde_json::from_value(provenance.get(KEY)?.clone()).ok()
    }
}

/// A tfstate's `lineage` and `serial`.
pub fn lineage_serial(state_json: &str) -> (Option<String>, Option<u64>) {
    #[derive(Deserialize)]
    struct Probe {
        lineage: Option<String>,
        serial: Option<u64>,
    }
    match serde_json::from_str::<Probe>(state_json) {
        Ok(p) => (p.lineage.filter(|l| !l.is_empty()), p.serial),
        Err(_) => (None, None),
    }
}

/// A hash of the settings of a `backend_type` backend that decide **what** is read for
/// Terraform workspace `workspace` (bucket, key, address, schema, organization, ...), defaults
/// filled in and environment variables applied; never credentials, so a changed profile, role
/// or password keeps the source.
pub fn settings_hash(backend_type: &str, settings: &Settings, workspace: &str) -> String {
    what_hash(
        backend_type,
        &backends::effective(backend_type, settings.clone()),
        workspace,
    )
}

/// The hash of what `s` (settings as given) reads, for [`settings_hash`] and [`config_hash`].
fn what_hash(backend_type: &str, s: &Settings, workspace: &str) -> String {
    let text = |k: &str| backends::text(s, k).unwrap_or("").to_string();
    let what = match backend_type {
        "s3" => serde_json::json!({
            "bucket": text("bucket"),
            "key": backends::s3::object_key(s, workspace),
            "region": text("region"),
            "endpoint": (s.get("endpoints").and_then(|e| e.get("s3")))
                .and_then(|v| v.as_str())
                .map_or_else(|| text("endpoint"), str::to_string),
        }),
        "gcs" => serde_json::json!({
            "bucket": text("bucket"),
            "object": backends::gcs::object_name(s, workspace),
            "endpoint": text("storage_custom_endpoint"),
        }),
        "http" => serde_json::json!({ "address": without_userinfo(&text("address")) }),
        "pg" => serde_json::json!({
            "server": without_userinfo(&text("conn_str")),
            "schema": backends::text(s, "schema_name").unwrap_or(backends::pg::DEFAULT_SCHEMA),
            "workspace": workspace,
        }),
        "remote" | "cloud" => serde_json::json!({
            "hostname": backends::text(s, "hostname").unwrap_or("app.terraform.io"),
            "organization": text("organization"),
            "workspace": backends::remote::workspace_name(backend_type, s, workspace)
                .unwrap_or_else(|_| s.get("workspaces").map(|w| w.to_string()).unwrap_or_default()),
        }),
        "azurerm" => serde_json::json!({
            "account": text("storage_account_name"),
            "container": text("container_name"),
            "key": text("key"),
            "workspace": workspace,
        }),
        _ => {
            let mut rest = s.clone();
            rest.retain(|k, _| !is_credential(k));
            serde_json::json!({ "settings": rest, "workspace": workspace })
        }
    };
    let canonical = serde_json::json!({ "type": backend_type, "what": what }).to_string();
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// [`settings_hash`] of the settings written in the configuration and `-backend-config`
/// only: no environment variable applied, every URL's query and fragment dropped, so a
/// runner's environment or a rotated `?token=` keeps it (design 0009, 5.2).
pub fn config_hash(backend_type: &str, settings: &Settings, workspace: &str) -> String {
    what_hash(backend_type, &without_queries(settings), workspace)
}

/// Whether a setting [`settings_hash`] compares for `backend_type` comes from an environment
/// variable in this run, or holds a URL query: a `hash` recorded by 0.11.2 may then differ
/// for the environment alone (design 0009, 5.2).
pub fn env_supplied(backend_type: &str, settings: &Settings) -> bool {
    let effective = backends::effective(backend_type, settings.clone());
    // Any fixed workspace: the environment and queries do not depend on it.
    let hash = |s: &Settings| what_hash(backend_type, s, "default");
    let full = hash(&effective);
    full != hash(settings) || full != hash(&without_queries(&effective))
}

/// `settings` with the query and fragment of every URL value dropped (nested blocks such as
/// `endpoints` included).
fn without_queries(settings: &Settings) -> Settings {
    fn strip(v: &serde_json::Value) -> serde_json::Value {
        match v {
            serde_json::Value::String(s) if s.contains("://") => match reqwest::Url::parse(s) {
                Ok(mut u) => {
                    u.set_query(None);
                    u.set_fragment(None);
                    serde_json::Value::String(u.to_string())
                }
                Err(_) => v.clone(),
            },
            serde_json::Value::Object(o) => {
                serde_json::Value::Object(o.iter().map(|(k, v)| (k.clone(), strip(v))).collect())
            }
            _ => v.clone(),
        }
    }
    settings
        .iter()
        .map(|(k, v)| (k.clone(), strip(v)))
        .collect()
}

/// A setting that says how to authenticate, not what to read.
fn is_credential(name: &str) -> bool {
    const WORDS: &[&str] = &[
        "password",
        "secret",
        "token",
        "key_id",
        "access_key",
        "credential",
        "profile",
        "role",
        "assume",
        "impersonate",
        "client_",
        "sas",
        "username",
        "skip_",
        "retry",
        "lock",
    ];
    WORDS.iter().any(|w| name.contains(w))
}

/// A URL or connection string without its user name and password.
fn without_userinfo(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(mut u) => {
            let _ = u.set_password(None);
            let _ = u.set_username("");
            u.to_string()
        }
        // A `key=value` connection string: its `password=` and `user=` dropped.
        Err(_) => url
            .split_whitespace()
            .filter(|p| !p.starts_with("password=") && !p.starts_with("user="))
            .collect::<Vec<_>>()
            .join(" "),
    }
}
