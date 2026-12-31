//! `oxid migration verify`'s report (design 0010, 8.3), versioned.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use serde::Serialize;
use serde_json::Value;

use super::diff::{
    Accepted, AddressDiff, Comparison, OutputDiff, PathDiff, SchemaVersionDiff, Sides, Status,
};
use super::normalize::Recorded;
use super::reference::Reference;

/// The `report_version` of `oxid-migration-verify` documents.
pub const VERIFY_REPORT_VERSION: u32 = 1;

/// The `report` field of the document.
pub const VERIFY_REPORT: &str = "oxid-migration-verify";

/// What a redacted value prints as.
pub const REDACTED: &str = "(sensitive)";

/// The sections of the plan JSON verify does not compare.
pub const NOT_COMPARED: [&str; 7] = [
    "configuration",
    "planned_values (beyond schema versions)",
    "prior_state",
    "relevant_attributes",
    "checks",
    "variables",
    // OpenTofu 1.12 writes it, oxid does not yet.
    "resource identity (#137)",
];

/// The counts of the report's addresses by status.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Summary {
    pub addresses: usize,
    pub equal: usize,
    pub differs: usize,
    pub oxid_only: usize,
    pub reference_only: usize,
    pub drift: usize,
    pub accepted: usize,
    pub inconclusive: usize,
    pub destructive_differences: usize,
}

/// A verify's outcome (printed inside a `cli_json::Document`, which adds `format_version`).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct VerifyReport {
    pub report: &'static str,
    pub report_version: u32,
    pub workspace: String,
    pub serial: i64,
    pub lineage: String,
    pub refresh: bool,
    pub reference: Option<Reference>,
    pub oxid_version: String,
    pub started_at: String,
    pub finished_at: String,
    /// `equal`, `accepted`, `differs` or `inconclusive`.
    pub result: String,
    pub summary: Summary,
    /// Every address that is not `equal`.
    pub addresses: Vec<AddressDiff>,
    /// Every output that is not `equal`.
    pub outputs: Vec<OutputDiff>,
    pub schema_versions: Vec<SchemaVersionDiff>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errored: Option<Sides<bool>>,
    /// The accepted differences used.
    pub accepted: Vec<Accepted>,
    /// Accepted entries matching no difference (a warning).
    pub stale_accepted: Vec<Accepted>,
    /// The fields the normalizer removed.
    pub recorded: Sides<Recorded>,
    pub not_compared: Vec<&'static str>,
    pub notes: Vec<String>,
}

impl VerifyReport {
    /// The report of `c`, its accepted entries applied (`accepted`, `stale`), with every
    /// sensitive value and every string holding one of `secrets` redacted.
    pub fn new(
        mut c: Comparison,
        accepted: Vec<Accepted>,
        stale: Vec<Accepted>,
        secrets: &BTreeSet<String>,
    ) -> VerifyReport {
        for a in &mut c.addresses {
            a.paths.iter_mut().for_each(|p| redact_path(p, secrets));
        }
        for o in &mut c.outputs {
            o.paths.iter_mut().for_each(|p| redact_path(p, secrets));
        }
        let mut summary = Summary {
            addresses: c.addresses.len(),
            ..Summary::default()
        };
        for a in &c.addresses {
            let n = match a.status {
                Status::Equal => &mut summary.equal,
                Status::Differs => &mut summary.differs,
                Status::OxidOnly => &mut summary.oxid_only,
                Status::ReferenceOnly => &mut summary.reference_only,
                Status::Drift => &mut summary.drift,
                Status::Accepted => &mut summary.accepted,
                Status::Inconclusive => &mut summary.inconclusive,
            };
            *n += 1;
            summary.destructive_differences += usize::from(a.destructive);
        }
        let differs = c.addresses.iter().any(|a| a.status.is_difference())
            || c.outputs.iter().any(|o| o.status.is_difference())
            || !c.schema_versions.is_empty()
            || c.errored.is_some();
        let result = if summary.inconclusive > 0 {
            "inconclusive"
        } else if differs {
            "differs"
        } else if summary.accepted > 0 {
            "accepted"
        } else {
            "equal"
        };
        c.addresses.retain(|a| a.status != Status::Equal);
        c.outputs.retain(|o| o.status != Status::Equal);
        VerifyReport {
            report: VERIFY_REPORT,
            report_version: VERIFY_REPORT_VERSION,
            result: result.to_string(),
            summary,
            addresses: c.addresses,
            outputs: c.outputs,
            schema_versions: c.schema_versions,
            errored: c.errored,
            accepted,
            stale_accepted: stale,
            not_compared: NOT_COMPARED.to_vec(),
            ..VerifyReport::default()
        }
    }

    /// Exit 0 for `equal` and `accepted`, 2 for `differs` and `inconclusive`.
    pub fn exit_code(&self) -> i32 {
        match self.result.as_str() {
            "equal" | "accepted" => 0,
            _ => 2,
        }
    }

    /// The text: a summary line, then each address that is not equal with its paths.
    pub fn text(&self) -> String {
        let mut out = String::new();
        let s = &self.summary;
        let reference = (self.reference.as_ref())
            .map(|r| format!("OpenTofu {}", r.version))
            .unwrap_or_else(|| "the reference".into());
        let _ = writeln!(
            out,
            "verify {} against {reference}: {} ({} addresses: {} equal, {} differ, {} oxid only, \
             {} reference only, {} drift, {} accepted, {} inconclusive; {} destructive)",
            self.workspace,
            self.result,
            s.addresses,
            s.equal,
            s.differs,
            s.oxid_only,
            s.reference_only,
            s.drift,
            s.accepted,
            s.inconclusive,
            s.destructive_differences,
        );
        let actions = |a: &Option<Vec<String>>| match a {
            Some(a) => a.join(","),
            None => "(none)".into(),
        };
        for a in &self.addresses {
            let name = match &a.deposed {
                Some(d) => format!("{} (deposed {d})", a.address),
                None => a.address.clone(),
            };
            let destructive = if a.destructive { ", destructive" } else { "" };
            let _ = writeln!(
                out,
                "  {name}: {} (oxid {}, reference {}{destructive})",
                a.status.as_str(),
                actions(&a.actions.oxid),
                actions(&a.actions.reference),
            );
            path_lines(&mut out, &a.paths);
        }
        for o in &self.outputs {
            let _ = writeln!(
                out,
                "  output.{}: {} (oxid {}, reference {})",
                o.name,
                o.status.as_str(),
                actions(&o.actions.oxid),
                actions(&o.actions.reference),
            );
            path_lines(&mut out, &o.paths);
        }
        for v in &self.schema_versions {
            let _ = writeln!(
                out,
                "  {}: schema version differs (oxid {:?}, reference {:?})",
                v.address, v.oxid, v.reference
            );
        }
        if let Some(e) = &self.errored {
            let _ = writeln!(out, "  errored: oxid {}, reference {}", e.oxid, e.reference);
        }
        for e in &self.stale_accepted {
            let _ = writeln!(
                out,
                "warning: accepted difference {} {} matches no difference (stale)",
                e.address,
                serde_json::json!(e.path)
            );
        }
        for n in &self.notes {
            let _ = writeln!(out, "note: {n}");
        }
        out
    }
}

fn path_lines(out: &mut String, paths: &[PathDiff]) {
    for p in paths {
        let _ = writeln!(
            out,
            "    {} {}: {} (oxid {}, reference {})",
            p.what,
            serde_json::json!(p.path),
            p.status.as_str(),
            p.oxid,
            p.reference
        );
    }
}

fn redact_path(p: &mut PathDiff, secrets: &BTreeSet<String>) {
    // A mark (unknown, sensitive) is `true` or `false`, never the value.
    let mark = p.what.ends_with("_unknown") || p.what.ends_with("_sensitive");
    if p.sensitive && !mark {
        p.oxid = Value::from(REDACTED);
        p.reference = Value::from(REDACTED);
        return;
    }
    redact(&mut p.oxid, secrets);
    redact(&mut p.reference, secrets);
}

/// Replace each string in `v` that holds one of `secrets`, and each number or bool that is one,
/// with [`REDACTED`].
pub fn redact(v: &mut Value, secrets: &BTreeSet<String>) {
    match v {
        Value::String(s)
            if secrets
                .iter()
                .any(|x| !x.is_empty() && s.contains(x.as_str())) =>
        {
            *v = Value::from(REDACTED);
        }
        // A sensitive number or bool is kept by its string form (normalize's `to_string`).
        Value::Number(_) | Value::Bool(_) if secrets.contains(&v.to_string()) => {
            *v = Value::from(REDACTED);
        }
        Value::Array(a) => a.iter_mut().for_each(|e| redact(e, secrets)),
        Value::Object(m) => m.values_mut().for_each(|e| redact(e, secrets)),
        _ => {}
    }
}
