//! A workspace migration's states and the edges between them (design 0010, 5.2; ADR 0001.4),
//! the JSON its record holds (fingerprints, attestation, last verify), and the pure rules the
//! commands apply to it: invalidation (5.3) and the older-runner window (5.5). The record
//! itself is stored in a side table (`state::side_tables`).

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::state::backends::Settings;
use crate::state::models::{MigrationRecordRow, RunnerSeen};
use crate::state::source::{Source, SourceVersion};

/// A migration record's state, as stored (`migration_records.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationState {
    Assessed,
    Snapshotted,
    ShadowVerified,
    SourceFrozen,
    FinalSync,
    CutoverVerified,
    OxidOwned,
    SourceWritten,
    HandBackPending,
    SourceOwned,
    Aborted,
    Retired,
}

use MigrationState::*;

/// Every state, in the order of the workflow.
pub const STATES: [MigrationState; 12] = [
    Assessed,
    Snapshotted,
    ShadowVerified,
    SourceFrozen,
    FinalSync,
    CutoverVerified,
    OxidOwned,
    SourceWritten,
    HandBackPending,
    SourceOwned,
    Aborted,
    Retired,
];

/// The edges of design 0010, 5.2 (`oxid__migration_edge` holds the same list).
const EDGES: [(MigrationState, MigrationState); 27] = [
    (Assessed, Snapshotted),
    (Snapshotted, ShadowVerified),
    (ShadowVerified, ShadowVerified),
    (ShadowVerified, SourceFrozen),
    (SourceFrozen, ShadowVerified),
    (SourceFrozen, FinalSync),
    (FinalSync, CutoverVerified),
    (CutoverVerified, OxidOwned),
    (Assessed, Aborted),
    (Snapshotted, Aborted),
    (ShadowVerified, Aborted),
    (SourceFrozen, Aborted),
    (FinalSync, Aborted),
    (CutoverVerified, Aborted),
    (OxidOwned, SourceWritten),
    (SourceWritten, OxidOwned),
    (OxidOwned, HandBackPending),
    (SourceWritten, HandBackPending),
    (HandBackPending, OxidOwned),
    (HandBackPending, SourceOwned),
    (FinalSync, FinalSync),
    (CutoverVerified, FinalSync),
    (FinalSync, OxidOwned),
    (OxidOwned, SourceOwned),
    (SourceWritten, SourceOwned),
    (OxidOwned, Retired),
    (SourceWritten, Retired),
];

/// What an active record refuses (design 0010, 5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restriction {
    /// No hook refuses anything (no record, `assessed`, or ended).
    Nothing,
    /// A bare `-take-over`, `init -adopt-lineage` and `workspace delete` are refused.
    TakeOverLineageDelete,
    /// Every new write is refused (`hand_back_pending`, `source_written`).
    Writes,
}

/// Whether a record may move from `from` to `to` (the table of design 0010, 5.2).
pub fn allowed(from: MigrationState, to: MigrationState) -> bool {
    EDGES.contains(&(from, to))
}

impl MigrationState {
    /// The name stored and shown (`source_frozen`).
    pub fn as_str(self) -> &'static str {
        match self {
            Assessed => "assessed",
            Snapshotted => "snapshotted",
            ShadowVerified => "shadow_verified",
            SourceFrozen => "source_frozen",
            FinalSync => "final_sync",
            CutoverVerified => "cutover_verified",
            OxidOwned => "oxid_owned",
            SourceWritten => "source_written",
            HandBackPending => "hand_back_pending",
            SourceOwned => "source_owned",
            Aborted => "aborted",
            Retired => "retired",
        }
    }

    /// A stored name, or `None` for one this oxid does not know.
    pub fn parse(s: &str) -> Option<MigrationState> {
        STATES.into_iter().find(|st| st.as_str() == s)
    }

    /// A record stays active until it ends.
    pub fn active(self) -> bool {
        !matches!(self, Aborted | SourceOwned | Retired)
    }

    /// Before the take-over committed: `abort` may end it.
    pub fn before_owned(self) -> bool {
        matches!(
            self,
            Assessed | Snapshotted | ShadowVerified | SourceFrozen | FinalSync | CutoverVerified
        )
    }

    /// What a record in this state refuses.
    pub fn restriction(self) -> Restriction {
        match self {
            HandBackPending | SourceWritten => Restriction::Writes,
            Assessed | SourceOwned | Aborted | Retired => Restriction::Nothing,
            _ => Restriction::TakeOverLineageDelete,
        }
    }

    /// Whether the source watch reads the source (design 0010, 5.6).
    pub fn watched(self) -> bool {
        matches!(self, OxidOwned | SourceWritten)
    }
}

impl std::fmt::Display for MigrationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The source as one step read it (design 0010, 5.6): never a credential (`Source` holds none).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Fingerprint {
    pub source: Source,
    pub version: SourceVersion,
    pub read_at: String,
    /// The `-backend-config` settings of a partial source that say where it is ([`kept`]), so
    /// the watch can read it without the flags; never a credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial: Option<Settings>,
}

/// The settings a partial configuration's `-backend-config` gave that name *where* the state
/// of a `backend_type` backend is, kept in the fingerprint for the watch: per backend, the keys
/// the settings hash reads (`source::settings_hash`), so a credential (`access_key`,
/// `password`, a token) is never kept. A URL loses its user, password, query and fragment; a
/// `conn_str` is kept only as a URL (its key=value form can hold `password=`); an object keeps
/// only the keys listed for it. What it cannot catch: a secret in a URL's path (an http address
/// `https://host/<token>/state`) or in a bucket or key name. A partial source whose settings
/// hash needs more than these is not located without its flags: the watch says it is blind.
pub fn kept(backend_type: &str, extra: &Settings) -> Settings {
    // (key, the keys kept inside it when it is an object)
    let keys: &[(&str, &[&str])] = match backend_type {
        "s3" => &[
            ("bucket", &[]),
            ("key", &[]),
            ("workspace_key_prefix", &[]),
            ("region", &[]),
            ("endpoint", &[]),
            ("endpoints", &["s3"]),
            ("use_path_style", &[]),
        ],
        "gcs" => &[
            ("bucket", &[]),
            ("prefix", &[]),
            ("storage_custom_endpoint", &[]),
        ],
        "http" => &[("address", &[])],
        "pg" => &[("conn_str", &[]), ("schema_name", &[])],
        "remote" | "cloud" => &[
            ("hostname", &[]),
            ("organization", &[]),
            ("workspaces", &["name", "prefix"]),
        ],
        "azurerm" => &[
            ("storage_account_name", &[]),
            ("container_name", &[]),
            ("key", &[]),
        ],
        "consul" => &[
            ("address", &[]),
            ("scheme", &[]),
            ("datacenter", &[]),
            ("path", &[]),
        ],
        "kubernetes" => &[("secret_suffix", &[]), ("namespace", &[]), ("host", &[])],
        "cos" | "oss" => &[
            ("bucket", &[]),
            ("prefix", &[]),
            ("key", &[]),
            ("region", &[]),
            ("endpoint", &[]),
        ],
        _ => &[],
    };
    fn url(s: &str) -> Option<serde_json::Value> {
        let mut u = reqwest::Url::parse(s).ok()?;
        u.set_query(None);
        u.set_fragment(None);
        u.set_username("").ok()?;
        u.set_password(None).ok()?;
        Some(serde_json::Value::String(u.to_string()))
    }
    fn clean(key: &str, v: &serde_json::Value, inner: &[&str]) -> Option<serde_json::Value> {
        match v {
            serde_json::Value::String(s) if s.contains("://") => url(s),
            // Not a URL: a key=value connection string, which can hold a password.
            serde_json::Value::String(_) if key == "conn_str" => None,
            serde_json::Value::Object(m) => Some(serde_json::Value::Object(
                (m.iter())
                    .filter(|(k, _)| inner.contains(&k.as_str()))
                    .filter_map(|(k, v)| Some((k.clone(), clean(k, v, &[])?)))
                    .collect(),
            )),
            serde_json::Value::Array(_) => None,
            other => Some(other.clone()),
        }
    }
    (keys.iter())
        .filter_map(|(k, inner)| Some((k.to_string(), clean(k, extra.get(*k)?, inner)?)))
        .collect()
}

/// `kept` as the arguments of a `-backend-config` file (HCL), so a command given no flags can
/// pass them where flags go.
pub fn kept_as_hcl(kept: &Settings) -> String {
    fn value(v: &serde_json::Value) -> String {
        match v {
            // A JSON string is an HCL string once `${` and `%{` are escaped.
            serde_json::Value::String(s) => serde_json::Value::String(s.clone())
                .to_string()
                .replace("${", "$${")
                .replace("%{", "%%{"),
            serde_json::Value::Object(m) => format!(
                "{{ {} }}",
                (m.iter())
                    .map(|(k, v)| format!(
                        "{} = {}",
                        serde_json::Value::String(k.clone()),
                        value(v)
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            other => other.to_string(),
        }
    }
    (kept.iter())
        .filter(|(k, _)| k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .map(|(k, v)| format!("{k} = {}\n", value(v)))
        .collect()
}

/// Whether the source a sync recorded (`synced`) is the migration's (`expected`): the same
/// label, kind, and settings, compared as `oxid sync` compares them (the configuration's
/// settings hash when both have one, which no environment variable changes; else the hash).
pub fn same_source(expected: &Source, synced: &Source) -> bool {
    let settings = match (&expected.config_hash, &synced.config_hash) {
        (Some(a), Some(b)) => a == b,
        // No hash kept (a local file): its label names it.
        _ if expected.hash.is_none() => true,
        _ => expected.hash == synced.hash,
    };
    expected.backend == synced.backend && expected.label == synced.label && settings
}

/// The fingerprint keys of `source_json`, by step.
pub mod step {
    pub const SNAPSHOTTED: &str = "snapshotted";
    pub const SOURCE_FROZEN: &str = "source_frozen";
    pub const FINAL_SYNC: &str = "final_sync";
    /// The one the watch compares.
    pub const OWNED: &str = "owned";
    /// Taken when `hand_back_pending` is recorded, for `-cancel`.
    pub const HANDBACK: &str = "handback";
}

/// `source_json`: fingerprints by step.
pub type Fingerprints = BTreeMap<String, Fingerprint>;

/// A person's attestation that Terraform's writers are paused (`freeze`), or that the old
/// backend is decommissioned (`retire`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Attestation {
    pub by: String,
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired: Option<String>,
}

/// A run id cutover makes before the run starts, with this process's holder (design 0010, 9.1
/// step 0): a newest state-writing run with exactly both is this migration's own.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRun {
    pub id: String,
    pub holder: String,
}

/// `verify_json`: the last verify, and cutover's stored run ids.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LastVerify {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_sync_run: Option<StoredRun>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_over_run: Option<StoredRun>,
    /// The handback's export run: the only export whose push ends the handback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handback_export: Option<HandbackExport>,
}

/// `verify_json.handback_export` (as `oxid sync` reads it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandbackExport {
    pub run_id: String,
    pub holder: String,
}

impl LastVerify {
    /// Whether run `run_id` of `holder` is one of this migration's own state-writing runs: the
    /// id it stored, run by the holder it stored.
    pub fn owns(&self, run_id: &str, holder: Option<&str>) -> bool {
        [&self.final_sync_run, &self.take_over_run].iter().any(|r| {
            r.as_ref()
                .is_some_and(|r| !r.id.is_empty() && r.id == run_id && holder == Some(&*r.holder))
        })
    }
}

/// A record with its JSON columns decoded.
#[derive(Debug, Clone)]
pub struct Record {
    pub row: MigrationRecordRow,
    pub state: MigrationState,
    pub fingerprints: Fingerprints,
    pub attestation: Option<Attestation>,
    pub verify: LastVerify,
}

impl Record {
    /// A stored row, decoded; a state this oxid does not know is an error (a newer oxid's).
    pub fn decode(row: MigrationRecordRow) -> anyhow::Result<Record> {
        let state = MigrationState::parse(&row.state).ok_or_else(|| {
            anyhow::anyhow!(
                "migration record {} is in state {:?}, which this oxid does not know: a newer \
                 oxid wrote it; upgrade oxid",
                row.id,
                row.state
            )
        })?;
        // A row a newer or broken writer left with other JSON reads as empty, not as an error:
        // the fingerprints decide only whether the watch compares.
        let fingerprints = serde_json::from_str(&row.source_json).unwrap_or_default();
        let attestation =
            (row.attestation_json.as_deref()).and_then(|j| serde_json::from_str(j).ok());
        let verify = (row.verify_json.as_deref())
            .and_then(|j| serde_json::from_str(j).ok())
            .unwrap_or_default();
        Ok(Record {
            row,
            state,
            fingerprints,
            attestation,
            verify,
        })
    }

    /// The row to put for this record moved to `to` (or kept, `to == self.state`), its JSON
    /// columns encoded, its event run `event_run`.
    pub fn to_row(&self, to: MigrationState, event_run: &str) -> MigrationRecordRow {
        MigrationRecordRow {
            state: to.as_str().to_string(),
            active: to.active(),
            source_json: serde_json::to_string(&self.fingerprints).unwrap_or_else(|_| "{}".into()),
            attestation_json: (self.attestation.as_ref())
                .and_then(|a| serde_json::to_string(a).ok()),
            verify_json: serde_json::to_string(&self.verify).ok(),
            last_event_run_id: Some(event_run.to_string()),
            ..self.row.clone()
        }
    }

    /// The fingerprint the source watch compares: `owned`'s, else the newest one taken.
    pub fn watched_fingerprint(&self) -> Option<&Fingerprint> {
        [
            step::OWNED,
            step::FINAL_SYNC,
            step::SOURCE_FROZEN,
            step::SNAPSHOTTED,
        ]
        .iter()
        .find_map(|k| self.fingerprints.get(*k))
    }

    /// Whether a state-writing run newer than the record's last event makes it stale (design
    /// 0010, 5.3): applied to the states before `oxid_owned` and to `hand_back_pending`.
    /// `last_write` is the workspace's newest state-writing run (its id, start and holder).
    pub fn invalidated(&self, last_write: Option<(&str, &str, Option<&str>)>) -> bool {
        if !(self.state.before_owned() || self.state == HandBackPending) {
            return false;
        }
        let Some((run, started, holder)) = last_write else {
            return false;
        };
        if self.verify.owns(run, holder) {
            return false;
        }
        match (parse_time(started), parse_time(&self.row.last_event_at)) {
            (Some(started), Some(event)) => started > event,
            // A time that does not parse cannot show the record current: fail closed.
            _ => true,
        }
    }

    /// The record as commands print it (design 0010, 14: `Record`).
    pub fn view(&self, invalidated: bool) -> serde_json::Value {
        serde_json::json!({
            "id": self.row.id,
            "state": self.state.as_str(),
            "active": self.row.active,
            "invalidated": invalidated,
            "attestation": self.attestation,
            "fingerprint": self.watched_fingerprint(),
            "last_verify": (self.verify.result.is_some()).then_some(&self.verify),
            "created_at": self.row.created_at,
            "last_event_at": self.row.last_event_at,
        })
    }
}

/// An RFC 3339 time, as both backends store them.
pub fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// How far back the older-runner check looks for gaps between runs (design 0010, 5.5).
pub const GAP_LOOKBACK_DAYS: i64 = 90;
/// The shortest window.
pub const MIN_WINDOW_DAYS: i64 = 7;
/// The longest window: twice the 90-day lookback.
pub const MAX_WINDOW_DAYS: i64 = 180;

/// Whether `version` (`runs.oxid_version`) is an oxid older than 0.11.4, or unknown (design
/// 0010, 5.5). A pre-release counts as its release.
pub fn older_than_0114(version: Option<&str>) -> bool {
    let Some(v) = version else { return true };
    let core = v.trim().trim_start_matches('v');
    let core = core.split(['-', '+']).next().unwrap_or("");
    let parts: Vec<Option<u64>> = core.split('.').map(|p| p.parse().ok()).collect();
    match parts.as_slice() {
        [Some(a), Some(b), Some(c)] => (*a, *b, *c) < (0, 11, 4),
        _ => true,
    }
}

/// The older-runner window: 7 days or, when longer, twice the longest gap between the
/// workspace's consecutive runs in the last 90 days (`starts`, any order), at most 180 days.
pub fn runner_window(starts: &[DateTime<Utc>], now: DateTime<Utc>) -> Duration {
    let cutoff = now - Duration::days(GAP_LOOKBACK_DAYS);
    let mut recent: Vec<_> = starts.iter().filter(|t| **t >= cutoff).copied().collect();
    recent.sort();
    let longest = recent
        .windows(2)
        .map(|w| w[1] - w[0])
        .max()
        .unwrap_or_else(Duration::zero);
    (longest * 2).clamp(
        Duration::days(MIN_WINDOW_DAYS),
        Duration::days(MAX_WINDOW_DAYS),
    )
}

/// The older runners still inside the window, each with the time it leaves it.
pub fn old_runners(
    runners: &[RunnerSeen],
    window: Duration,
    now: DateTime<Utc>,
) -> Vec<(RunnerSeen, DateTime<Utc>)> {
    runners
        .iter()
        .filter(|r| older_than_0114(r.oxid_version.as_deref()))
        .filter_map(|r| {
            // A time that does not parse is treated as now: refused for the whole window.
            let last = parse_time(&r.last_started_at).unwrap_or(now);
            let until = last + window;
            (until > now).then(|| (r.clone(), until))
        })
        .collect()
}
