//! `oxid migration assess`'s report (design 0010, 6.3), versioned: what the command found per
//! workspace, its status and the text it prints. The JSON Schema of version 1 is
//! [`ASSESS_SCHEMA`]. No field ever holds a secret or a state value.

use serde::Serialize;

use crate::state::backends::remote::HcpVariable;

/// The `report_version` of `oxid-migration-assess` documents.
pub const ASSESS_REPORT_VERSION: u32 = 1;

/// The `report` field of the document.
pub const ASSESS_REPORT: &str = "oxid-migration-assess";

/// The JSON Schema of [`ASSESS_REPORT_VERSION`] 1 (with `format_version`, as printed).
pub const ASSESS_SCHEMA: &str = include_str!("schema/assess-v1.json");

/// A workspace's status (design 0010, 6.2): the worst of its findings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Ready,
    /// Works, with manual work.
    Degraded,
    /// Plan or apply would refuse.
    Blocked,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Ready => "ready",
            Status::Degraded => "degraded",
            Status::Blocked => "blocked",
        }
    }
}

/// One thing a check found that is not ready.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Finding {
    /// `preflight`, `backend`, `credentials`, `providers`, `modules`, `encryption`, `hcp`,
    /// `state`.
    pub check: &'static str,
    pub severity: Status,
    /// Stable, snake_case.
    pub code: &'static str,
    /// The resource, provider or module it is about, if any.
    pub address: Option<String>,
    pub message: String,
}

impl Finding {
    pub fn new(
        check: &'static str,
        severity: Status,
        code: &'static str,
        message: impl Into<String>,
    ) -> Finding {
        Finding {
            check,
            severity,
            code,
            address: None,
            message: message.into(),
        }
    }

    pub fn at(mut self, address: impl Into<String>) -> Finding {
        self.address = Some(address.into());
        self
    }
}

/// The Terraform backend the workspace's state is read from.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Backend {
    #[serde(rename = "type")]
    pub kind: String,
    /// Where (`s3://b/k`), with no credential.
    pub label: String,
    /// Given `-backend-config`.
    pub partial: bool,
    /// `ready`, `denied` or `unchecked` with `-check-credentials`; `None` without.
    pub credentials: Option<&'static str>,
}

/// A provider the configuration requires, against `.terraform.lock.hcl`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Provider {
    pub source: String,
    pub constraint: Option<String>,
    pub locked: Option<String>,
    /// `present`, `missing` or `unmet` (the locked version fails the constraint).
    pub lock: &'static str,
    /// The kinds of hashes locked: `h1`, `zh`.
    pub hashes: Vec<&'static str>,
}

/// A module call, against `.terraform/modules/modules.json`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Module {
    pub key: String,
    pub source: String,
    pub version: Option<String>,
    pub installed: bool,
}

/// OpenTofu state encryption, from the `encryption` block and `TF_ENCRYPTION` (names only).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Encryption {
    pub configured: bool,
    pub method: Option<String>,
    pub key_provider: Option<String>,
    pub enforced: bool,
    pub supported: bool,
}

/// What an HCP Terraform workspace depends on that is not migrated (GET only, no value).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Hcp {
    pub organization: String,
    pub workspace: String,
    pub execution_mode: Option<String>,
    pub agent_pool: Option<String>,
    pub variables: Vec<HcpVariable>,
    pub variable_sets: Vec<String>,
    pub run_triggers: Vec<String>,
}

/// The workspace's migration record, when oxid holds the workspace.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Record {
    pub id: String,
    pub state: String,
}

/// One workspace's assessment.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Workspace {
    pub name: String,
    pub terraform_workspace: String,
    pub status: Status,
    pub findings: Vec<Finding>,
    pub backend: Backend,
    pub providers: Vec<Provider>,
    pub modules: Vec<Module>,
    pub encryption: Encryption,
    pub hcp: Option<Hcp>,
    pub record: Option<Record>,
}

impl Workspace {
    /// `status` from the findings.
    pub fn settle(mut self) -> Workspace {
        self.status = (self.findings.iter().map(|f| f.severity))
            .max()
            .unwrap_or(Status::Ready);
        self
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Summary {
    pub ready: usize,
    pub degraded: usize,
    pub blocked: usize,
}

/// The whole report (printed inside a `cli_json` document, which adds `format_version`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Report {
    pub report: &'static str,
    pub report_version: u32,
    pub oxid_version: &'static str,
    pub generated_at: String,
    pub config: String,
    /// `-check-credentials` was given.
    pub dynamic: bool,
    pub workspaces: Vec<Workspace>,
    pub summary: Summary,
}

impl Report {
    pub fn new(config: String, dynamic: bool, workspaces: Vec<Workspace>) -> Report {
        let mut summary = Summary::default();
        for w in &workspaces {
            *match w.status {
                Status::Ready => &mut summary.ready,
                Status::Degraded => &mut summary.degraded,
                Status::Blocked => &mut summary.blocked,
            } += 1;
        }
        Report {
            report: ASSESS_REPORT,
            report_version: ASSESS_REPORT_VERSION,
            oxid_version: env!("CARGO_PKG_VERSION"),
            generated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            config,
            dynamic,
            workspaces,
            summary,
        }
    }

    /// Every workspace is ready (exit 0; else 2).
    pub fn ready(&self) -> bool {
        self.workspaces.iter().all(|w| w.status == Status::Ready)
    }

    /// The text report: one line per workspace (`default  degraded  2 findings`), then each
    /// finding.
    pub fn text(&self) -> String {
        let width = (self.workspaces.iter().map(|w| w.name.len()))
            .max()
            .unwrap_or(0);
        let mut out = String::new();
        for w in &self.workspaces {
            let n = w.findings.len();
            out.push_str(&format!(
                "{:width$}  {:8}  {n} finding{}\n",
                w.name,
                w.status.as_str(),
                if n == 1 { "" } else { "s" }
            ));
            for f in &w.findings {
                let at = f
                    .address
                    .as_deref()
                    .map_or(String::new(), |a| format!(" {a}:"));
                out.push_str(&format!(
                    "  {:8} {}{at} {}\n",
                    f.severity.as_str(),
                    f.check,
                    f.message
                ));
            }
        }
        out
    }
}
