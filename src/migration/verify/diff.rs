//! The comparison of two normalized plans, by address and path (design 0010, 8.3).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::normalize::{Change, Normalized, Path, ResourceChange, SchemaVersions, Seg};

/// The status of an address, output or path.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    #[default]
    Equal,
    Differs,
    OxidOnly,
    ReferenceOnly,
    /// Both engines report the same drift: labelled, not a difference.
    Drift,
    Accepted,
    /// A refreshed value that moved between two reference runs (ADR 0003.5).
    Inconclusive,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Equal => "equal",
            Status::Differs => "differs",
            Status::OxidOnly => "oxid_only",
            Status::ReferenceOnly => "reference_only",
            Status::Drift => "drift",
            Status::Accepted => "accepted",
            Status::Inconclusive => "inconclusive",
        }
    }

    /// A difference not accepted.
    pub fn is_difference(self) -> bool {
        matches!(
            self,
            Status::Differs | Status::OxidOnly | Status::ReferenceOnly | Status::Inconclusive
        )
    }
}

/// Each side's value of something compared.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Sides<T> {
    pub oxid: T,
    pub reference: T,
}

/// A path at which the two plans differ.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct PathDiff {
    pub path: Path,
    /// What differs there: `before`, `after`, `after_unknown`, `before_sensitive`,
    /// `after_sensitive`, `action_reason`, `replace_paths`, or `drift.` and one of those.
    pub what: String,
    pub status: Status,
    /// Either engine marks it sensitive: its values print as `(sensitive)`.
    pub sensitive: bool,
    pub oxid: Value,
    pub reference: Value,
    /// The two engines' `prior_state` differ here: refresh read different values.
    #[serde(skip)]
    pub refreshed: bool,
}

/// An address compared.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct AddressDiff {
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deposed: Option<String>,
    pub status: Status,
    pub actions: Sides<Option<Vec<String>>>,
    /// One side's actions hold `delete` or `create` where the other's do not.
    pub destructive: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<PathDiff>,
}

/// A root output compared.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct OutputDiff {
    pub name: String,
    pub status: Status,
    pub actions: Sides<Option<Vec<String>>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<PathDiff>,
}

/// A resource whose schema versions differ.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct SchemaVersionDiff {
    pub address: String,
    pub oxid: SchemaVersions,
    pub reference: SchemaVersions,
}

/// The comparison of two plans.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Comparison {
    pub addresses: Vec<AddressDiff>,
    pub outputs: Vec<OutputDiff>,
    pub schema_versions: Vec<SchemaVersionDiff>,
    /// Top-level `errored`, when the two differ.
    pub errored: Option<Sides<bool>>,
}

/// An accepted difference (ADR 0003.3), as the `-accepted` file lists it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Accepted {
    pub address: String,
    /// The path (empty or absent: every difference at the address, its actions included).
    #[serde(default)]
    pub path: Path,
    pub reason: String,
    pub accepted_by: String,
    pub accepted_at: String,
    /// The reference version it was accepted against (absent: any).
    #[serde(default)]
    pub reference: Option<String>,
}

/// Compare oxid's plan with the reference's.
pub fn compare(oxid: &Normalized, reference: &Normalized) -> Comparison {
    let mut out = Comparison::default();
    let keys: BTreeSet<&String> = (oxid.resource_changes.keys())
        .chain(reference.resource_changes.keys())
        .chain(oxid.resource_drift.keys())
        .chain(reference.resource_drift.keys())
        .collect();
    for k in keys {
        let (o, r) = (
            oxid.resource_changes.get(k),
            reference.resource_changes.get(k),
        );
        let (od, rd) = (oxid.resource_drift.get(k), reference.resource_drift.get(k));
        let Some(any) = o.or(r).or(od).or(rd) else {
            continue;
        };
        let priors = Sides {
            oxid: oxid.prior_values.get(k),
            reference: reference.prior_values.get(k),
        };
        let actions = Sides {
            oxid: o.map(|c| c.change.actions.clone()),
            reference: r.map(|c| c.change.actions.clone()),
        };
        let mut paths = Vec::new();
        let status = match (o, r) {
            // A no-op on one side and nothing on the other is the same plan.
            (Some(c), None) if !noop(c) => Status::OxidOnly,
            (None, Some(c)) if !noop(c) => Status::ReferenceOnly,
            (Some(o), Some(r)) => {
                change_diffs("", &o.change, &r.change, &priors, &mut paths);
                match o.change.actions == r.change.actions && paths.is_empty() {
                    true => Status::Equal,
                    false => Status::Differs,
                }
            }
            _ => Status::Equal,
        };
        let mut drift_paths = Vec::new();
        let drift = match (od, rd) {
            (None, None) => false,
            (Some(o), Some(r)) => {
                change_diffs("drift.", &o.change, &r.change, &priors, &mut drift_paths);
                if o.change.actions != r.change.actions {
                    drift_paths.push(path_diff(
                        Vec::new(),
                        "drift.actions",
                        serde_json::json!(o.change.actions),
                        serde_json::json!(r.change.actions),
                        false,
                    ));
                }
                true
            }
            (o, r) => {
                let shown = |c: Option<&ResourceChange>| match c {
                    Some(c) => serde_json::json!(c.change.actions),
                    None => Value::Null,
                };
                drift_paths.push(path_diff(Vec::new(), "drift", shown(o), shown(r), false));
                true
            }
        };
        let status = match (status, drift_paths.is_empty()) {
            (Status::Equal, false) => Status::Differs,
            (Status::Equal, true) if drift => Status::Drift,
            (s, _) => s,
        };
        paths.extend(drift_paths);
        let held = |a: &Option<Vec<String>>, x: &str| a.iter().flatten().any(|v| v == x);
        let destructive = ["create", "delete"]
            .iter()
            .any(|x| held(&actions.oxid, x) != held(&actions.reference, x));
        out.addresses.push(AddressDiff {
            address: any.address.clone(),
            deposed: any.deposed.clone(),
            status,
            destructive: destructive && status.is_difference(),
            actions,
            paths,
        });
    }
    let names: BTreeSet<&String> = (oxid.output_changes.keys())
        .chain(reference.output_changes.keys())
        .collect();
    let no_priors = Sides {
        oxid: None,
        reference: None,
    };
    for name in names {
        let (o, r) = (
            oxid.output_changes.get(name),
            reference.output_changes.get(name),
        );
        let mut paths = Vec::new();
        let status = match (o, r) {
            (Some(o), Some(r)) => {
                change_diffs("", o, r, &no_priors, &mut paths);
                match o.actions == r.actions && paths.is_empty() {
                    true => Status::Equal,
                    false => Status::Differs,
                }
            }
            // As for resources: a no-op only one engine lists is the same plan.
            (Some(c), None) | (None, Some(c)) if c.actions == ["no-op"] => Status::Equal,
            (Some(_), None) => Status::OxidOnly,
            _ => Status::ReferenceOnly,
        };
        out.outputs.push(OutputDiff {
            name: name.clone(),
            status,
            actions: Sides {
                oxid: o.map(|c| c.actions.clone()),
                reference: r.map(|c| c.actions.clone()),
            },
            paths,
        });
    }
    let addrs: BTreeSet<&String> = (oxid.schema_versions.keys())
        .chain(reference.schema_versions.keys())
        .collect();
    for a in addrs {
        let o = oxid.schema_versions.get(a).cloned().unwrap_or_default();
        let r = reference
            .schema_versions
            .get(a)
            .cloned()
            .unwrap_or_default();
        // A side that does not name a version (no planned value of a deleted object) is not a
        // difference; two named versions that differ are.
        let differs = |x: Option<u64>, y: Option<u64>| x.is_some() && y.is_some() && x != y;
        if differs(o.planned, r.planned) || differs(o.prior, r.prior) {
            out.schema_versions.push(SchemaVersionDiff {
                address: a.clone(),
                oxid: o,
                reference: r,
            });
        }
    }
    if oxid.errored != reference.errored {
        out.errored = Some(Sides {
            oxid: oxid.errored,
            reference: reference.errored,
        });
    }
    out
}

fn noop(c: &ResourceChange) -> bool {
    c.change.actions == ["no-op"]
}

fn path_diff(path: Path, what: &str, oxid: Value, reference: Value, refreshed: bool) -> PathDiff {
    PathDiff {
        path,
        what: what.to_string(),
        status: Status::Differs,
        sensitive: false,
        oxid,
        reference,
        refreshed,
    }
}

/// The differences between two changes, each with its sensitivity and whether refresh read
/// different values there.
fn change_diffs(
    prefix: &str,
    o: &Change,
    r: &Change,
    priors: &Sides<Option<&Value>>,
    out: &mut Vec<PathDiff>,
) {
    let start = out.len();
    let what = |w: &str| format!("{prefix}{w}");
    let refreshed = |p: &Path| {
        let at = |v: Option<&Value>| v.and_then(|v| lookup(v, p)).cloned();
        let (a, b) = (at(priors.oxid), at(priors.reference));
        (priors.oxid.is_some() || priors.reference.is_some()) && a != b
    };
    for (w, a, b) in [
        ("before", &o.before, &r.before),
        ("after", &o.after, &r.after),
    ] {
        let mut leaves = Vec::new();
        leaf_diffs(a, b, &mut Vec::new(), &mut leaves);
        for (p, a, b) in leaves {
            let fresh = refreshed(&p);
            out.push(path_diff(p, &what(w), a, b, fresh));
        }
    }
    if o.action_reason != r.action_reason {
        out.push(path_diff(
            Vec::new(),
            &what("action_reason"),
            serde_json::json!(o.action_reason),
            serde_json::json!(r.action_reason),
            false,
        ));
    }
    if o.replace_paths != r.replace_paths {
        out.push(path_diff(
            Vec::new(),
            &what("replace_paths"),
            Value::Array(o.replace_paths.clone()),
            Value::Array(r.replace_paths.clone()),
            false,
        ));
    }
    for (w, a, b) in [
        ("after_unknown", &o.after_unknown, &r.after_unknown),
        ("before_sensitive", &o.before_sensitive, &r.before_sensitive),
        ("after_sensitive", &o.after_sensitive, &r.after_sensitive),
    ] {
        for p in a.symmetric_difference(b) {
            let fresh = refreshed(p);
            out.push(path_diff(
                p.clone(),
                &what(w),
                Value::Bool(a.contains(p)),
                Value::Bool(b.contains(p)),
                fresh,
            ));
        }
    }
    let marked = |p: &Path| {
        [
            &o.before_sensitive,
            &o.after_sensitive,
            &r.before_sensitive,
            &r.after_sensitive,
        ]
        .iter()
        .any(|set| sensitive_at(set, p))
    };
    for d in &mut out[start..] {
        // A reason or the replace paths are not values; a whole change (an output) marked
        // sensitive is the empty path.
        let value = !(d.what.ends_with("action_reason") || d.what.ends_with("replace_paths"));
        d.sensitive = value && marked(&d.path);
    }
}

/// Whether `p`, a prefix of it or a value under it is in `marks` (an index into a set is
/// `"*"` there).
pub fn sensitive_at(marks: &BTreeSet<Path>, p: &Path) -> bool {
    let same =
        |m: &Seg, q: &Seg| m == q || (*m == Seg::Name("*".into()) && matches!(q, Seg::Index(_)));
    marks.iter().any(|m| {
        let n = m.len().min(p.len());
        m[..n].iter().zip(&p[..n]).all(|(a, b)| same(a, b))
    })
}

/// The value at `p` in `v`.
fn lookup<'a>(v: &'a Value, p: &Path) -> Option<&'a Value> {
    p.iter().try_fold(v, |v, seg| match (v, seg) {
        (Value::Object(m), Seg::Name(k)) => m.get(k),
        (Value::Array(a), Seg::Index(i)) => a.get(usize::try_from(*i).ok()?),
        _ => None,
    })
}

/// The leaves at which `a` and `b` differ: objects by key, arrays by index (a missing element
/// is null); a value of another shape differs whole.
fn leaf_diffs(a: &Value, b: &Value, at: &mut Path, out: &mut Vec<(Path, Value, Value)>) {
    if a == b {
        return;
    }
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            let keys: BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                at.push(Seg::Name(k.clone()));
                let null = Value::Null;
                leaf_diffs(
                    x.get(k).unwrap_or(&null),
                    y.get(k).unwrap_or(&null),
                    at,
                    out,
                );
                at.pop();
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            for i in 0..x.len().max(y.len()) {
                at.push(Seg::Index(i as u64));
                let null = Value::Null;
                leaf_diffs(
                    x.get(i).unwrap_or(&null),
                    y.get(i).unwrap_or(&null),
                    at,
                    out,
                );
                at.pop();
            }
        }
        _ => out.push((at.clone(), a.clone(), b.clone())),
    }
}

/// The accepted entries that `c` uses: each difference matching one (its address, and its
/// path, or any path when the entry names none) becomes `accepted`, and an address whose
/// differences are all accepted too. Returns (used, stale) entries.
pub fn apply_accepted(
    c: &mut Comparison,
    accepted: &[Accepted],
    reference_version: &str,
) -> (Vec<Accepted>, Vec<Accepted>) {
    let applies = |e: &Accepted| {
        e.reference
            .as_deref()
            .is_none_or(|v| v == reference_version)
    };
    let mut used = BTreeSet::new();
    for a in &mut c.addresses {
        if !a.status.is_difference() || a.status == Status::Inconclusive {
            continue;
        }
        let entries: Vec<(usize, &Accepted)> = (accepted.iter().enumerate())
            .filter(|(_, e)| applies(e) && e.address == a.address)
            .collect();
        let whole = entries.iter().find(|(_, e)| e.path.is_empty());
        for p in &mut a.paths {
            let hit = whole.or_else(|| entries.iter().find(|(_, e)| e.path == p.path));
            if let Some((i, _)) = hit {
                p.status = Status::Accepted;
                used.insert(*i);
            }
        }
        if let Some((i, _)) = whole {
            used.insert(*i);
        }
        // Different actions, or an address one side lacks, only by an entry naming no path.
        let actions_ok = whole.is_some() || a.actions.oxid == a.actions.reference;
        if actions_ok && !a.paths.iter().any(|p| p.status.is_difference()) {
            a.status = Status::Accepted;
            a.destructive = false;
        }
    }
    let (mut u, mut stale) = (Vec::new(), Vec::new());
    for (i, e) in accepted.iter().enumerate() {
        match used.contains(&i) {
            true => u.push(e.clone()),
            false => stale.push(e.clone()),
        }
    }
    (u, stale)
}

/// Mark `inconclusive` each difference of `second` in a refreshed value whose reference value
/// moved between the two reference runs (`first`, `again`); returns whether any was.
pub fn settle_refreshed(second: &mut Comparison, first: &Normalized, again: &Normalized) -> bool {
    let mut any = false;
    for a in &mut second.addresses {
        if !a.status.is_difference() {
            continue;
        }
        let k = super::normalize::key(&a.address, a.deposed.as_deref());
        let (p1, p2) = (first.prior_values.get(&k), again.prior_values.get(&k));
        let moved = |p: &Path| p1.and_then(|v| lookup(v, p)) != p2.and_then(|v| lookup(v, p));
        let mut hit = false;
        for p in &mut a.paths {
            if p.status == Status::Differs && p.refreshed && moved(&p.path) {
                p.status = Status::Inconclusive;
                hit = true;
            }
        }
        if hit {
            a.status = Status::Inconclusive;
            any = true;
        }
    }
    any
}

/// Whether any difference of `c` is in a refreshed value (the pair is then rerun once).
pub fn has_refreshed_difference(c: &Comparison) -> bool {
    (c.addresses.iter())
        .filter(|a| a.status.is_difference())
        .any(|a| a.paths.iter().any(|p| p.refreshed))
}

/// The counts of a comparison by status.
pub fn counts(c: &Comparison) -> BTreeMap<Status, usize> {
    let mut out = BTreeMap::new();
    for a in &c.addresses {
        *out.entry(a.status).or_insert(0) += 1;
    }
    out
}
