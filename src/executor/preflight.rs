//! What plan or apply would refuse, found from the parsed configuration alone, for
//! `oxid validate` (design 0009, section 8).

use std::collections::HashSet;

use crate::config::types::{
    ConnectionConfig, Expression, ProvisionerConfig, ProvisionerWhen, ResourceConfig,
    Value as Literal, WorkspaceConfig,
};

/// One construct a later plan or apply refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LazyRefusal {
    pub address: String,
    pub summary: String,
    pub detail: String,
    /// `"plan"` or `"apply"`.
    pub when: &'static str,
}

/// Every construct of `workspace` (through the module tree) that plan or apply would refuse,
/// sorted by address: the list of design 0009, section 8. Static only: a value computed at
/// plan (a connection `type` from a variable, say) is not looked at.
pub fn lazy_refusals(workspace: &WorkspaceConfig) -> Vec<LazyRefusal> {
    let mut out = Vec::new();
    for (path, ws) in super::engine::config_tree(workspace) {
        let mut found = Found {
            path: &path,
            out: &mut out,
        };
        module_refusals(ws, &mut found);
    }
    out.sort_by(|a, b| (&a.address, &a.summary).cmp(&(&b.address, &b.summary)));
    out.dedup();
    out
}

/// Where a module's refusals go, addressed below its module path.
struct Found<'a> {
    path: &'a str,
    out: &'a mut Vec<LazyRefusal>,
}

impl Found<'_> {
    fn add(&mut self, address: &str, when: &'static str, summary: String, detail: &str) {
        let address = match self.path {
            "" => address.to_string(),
            p => format!("{p}.{address}"),
        };
        self.out.push(LazyRefusal {
            address,
            summary,
            detail: detail.to_string(),
            when,
        });
    }
}

const EPHEMERAL_DETAIL: &str = "Ephemeral values are never stored: mark the receiving output or \
     variable `ephemeral = true`, or wrap the value in `ephemeralasnull()`.";

fn module_refusals(ws: &WorkspaceConfig, found: &mut Found) {
    // Rows 1 to 5: provisioners and their connections.
    for r in &ws.resources {
        let address = format!("{}.{}", r.resource_type, r.name);
        for p in &r.provisioners {
            provisioner_refusals(&address, p, r.connection.as_ref(), found);
        }
    }
    for removed in &ws.removed {
        for p in &removed.provisioners {
            provisioner_refusals(&removed.from, p, None, found);
        }
    }
    // Row 6: outputs.
    for o in ws.outputs.iter().filter(|o| !o.ephemeral) {
        if reads_ephemeral(ws, &o.value) {
            found.add(
                &format!("output.{}", o.name),
                "plan",
                "Output does not allow ephemeral value: the output's value is ephemeral, but it \
                 is not configured to allow one"
                    .into(),
                EPHEMERAL_DETAIL,
            );
        }
    }
    // Row 7: module call arguments.
    for m in &ws.modules {
        let Some(child) = m.child.as_deref() else {
            continue;
        };
        let mut names: Vec<&String> = m.variables.keys().collect();
        names.sort();
        for name in names {
            let declared = child.variables.iter().find(|v| &v.name == name);
            if declared.is_some_and(|v| !v.ephemeral) && reads_ephemeral(ws, &m.variables[name]) {
                found.add(
                    &format!("module.{}", m.name),
                    "plan",
                    format!(
                        "Variable does not allow ephemeral value: the value used for the variable \
                         \"{name}\" is ephemeral, but it is not configured to allow one"
                    ),
                    EPHEMERAL_DETAIL,
                );
            }
        }
    }
    // Row 8: `for_each`.
    let data = ws
        .data_sources
        .iter()
        .chain(ws.checks.iter().filter_map(|c| c.data.as_ref()));
    let for_each = (ws
        .resources
        .iter()
        .map(|r| (resource_address("", r), r.for_each.as_ref())))
    .chain(
        data.clone()
            .map(|r| (resource_address("data.", r), r.for_each.as_ref())),
    )
    .chain(
        ws.ephemerals
            .iter()
            .map(|r| (resource_address("ephemeral.", r), r.for_each.as_ref())),
    )
    .chain(
        ws.modules
            .iter()
            .map(|m| (format!("module.{}", m.name), m.for_each.as_ref())),
    )
    .chain(
        ws.imports
            .iter()
            .map(|i| (import_address(&i.to), i.for_each.as_ref())),
    );
    for (address, e) in for_each {
        if e.is_some_and(|e| reads_ephemeral(ws, e)) {
            found.add(
                &address,
                "plan",
                "Invalid for_each argument: ephemeral values, or values derived from ephemeral \
                 values, cannot be used as for_each arguments"
                    .into(),
                "An ephemeral value would be exposed as an instance key.",
            );
        }
    }
    // Row 9: import IDs.
    for i in &ws.imports {
        if reads_ephemeral(ws, &i.id) {
            found.add(
                &import_address(&i.to),
                "plan",
                "The import ID cannot be ephemeral".into(),
                "The ID becomes the imported object's `id`, which is stored in state.",
            );
        }
    }
    // Rows 10 and 11: function calls anywhere.
    for (address, when, e) in expressions(ws) {
        e.walk(&mut |x| {
            let Expression::FunctionCall {
                name, expand_last, ..
            } = x
            else {
                return;
            };
            match (name.strip_prefix("core::").unwrap_or(name), expand_last) {
                (f @ ("try" | "can"), true) => found.add(
                    &address,
                    "plan",
                    format!("argument expansion (`...`) in {f}() is not supported"),
                    "Pass the arguments one by one.",
                ),
                ("base64gzip", _) => found.add(
                    &address,
                    when,
                    "base64gzip: oxid cannot reproduce Go's gzip output byte for byte".into(),
                    "Compute the value outside the configuration, or apply with OpenTofu.",
                ),
                _ => {}
            }
        });
    }
    // Rows 12 to 14: `terraform_remote_state` settings.
    for r in data.filter(|r| r.resource_type == "terraform_remote_state") {
        let backend = match r.attributes.get("backend") {
            Some(Expression::Literal(Literal::String(b))) if b == "_local" => "local",
            Some(Expression::Literal(Literal::String(b))) => b.as_str(),
            _ => continue,
        };
        // Keys of a literal object; a computed `config` is checked for its backend only.
        let settings = match r.attributes.get("config").map(|e| match e {
            Expression::Literal(v) => v.to_json(),
            _ => serde_json::Value::Null,
        }) {
            Some(serde_json::Value::Object(m)) => m,
            _ => Default::default(),
        };
        if let Some(refusal) = super::builtin_provider::remote_state_refusal(backend, &settings) {
            found.add(
                &resource_address("data.", r),
                "plan",
                refusal,
                "Refused unless an oxid workspace of this database holds that state (one \
                 imported from it and applied since).",
            );
        }
    }
}

/// Rows 1 to 5 for the provisioner `p` of `address`, whose resource connects with `base`.
fn provisioner_refusals(
    address: &str,
    p: &ProvisionerConfig,
    base: Option<&ConnectionConfig>,
    found: &mut Found,
) {
    if p.provisioner_type == "local-exec" {
        return;
    }
    if crate::dag::resource_graph::uses_winrm(p, base) {
        let (what, when) = match p.when {
            ProvisionerWhen::Create => (String::new(), "plan"),
            ProvisionerWhen::Destroy => (" (when = destroy)".to_string(), "plan"),
        };
        found.add(
            address,
            when,
            format!(
                "{}{what}: oxid runs `remote-exec` and `file` provisioners over SSH only",
                crate::dag::resource_graph::winrm_what(p)
            ),
            "Connect it with `type = \"ssh\"`, or apply with OpenTofu.",
        );
    }
    // A setting of its own connection, else of the resource's.
    let setting = |name: &str| {
        let own = p.connection.as_ref();
        match name {
            "type" => own
                .and_then(|c| c.kind.as_ref())
                .or(base.and_then(|c| c.kind.as_ref())),
            _ => {
                (own.and_then(|c| c.settings.get(name))).or(base.and_then(|c| c.settings.get(name)))
            }
        }
    };
    let literal = |name: &str| match setting(name) {
        Some(Expression::Literal(Literal::String(s))) => Some(s.as_str()),
        _ => None,
    };
    if let Some(t) = literal("type").filter(|t| !["", "ssh", "winrm"].contains(t)) {
        found.add(
            address,
            "apply",
            format!("connection type '{t}' not supported"),
            "oxid connects provisioners over SSH only.",
        );
    }
    let proxy = setting("proxy_host").is_some_and(|e| {
        !matches!(e, Expression::Literal(Literal::Null))
            && !matches!(e, Expression::Literal(Literal::String(s)) if s.is_empty())
    });
    if proxy {
        found.add(
            address,
            "apply",
            "connecting through a proxy (`proxy_host`) is not supported by oxid yet".into(),
            "Use a bastion host, or apply with OpenTofu.",
        );
    }
    if let Some(t) = literal("target_platform").filter(|t| !["", "unix", "windows"].contains(t)) {
        found.add(
            address,
            "apply",
            format!("target_platform \"{t}\": it has to be either unix or windows"),
            "Set `target_platform` to \"unix\" or \"windows\".",
        );
    }
}

/// `type.name` with the mode's prefix (`data.`, `ephemeral.`, or none).
fn resource_address(mode: &str, r: &ResourceConfig) -> String {
    format!("{mode}{}.{}", r.resource_type, r.name)
}

/// An `import` block named by its `to` address.
fn import_address(to: &Expression) -> String {
    match to {
        Expression::Reference(parts) => {
            let mut s = String::new();
            for p in parts {
                if !s.is_empty() && !p.starts_with('[') {
                    s.push('.');
                }
                s.push_str(p);
            }
            format!("import to {s}")
        }
        _ => "import".into(),
    }
}

/// The expressions of a resource, data source or ephemeral block `r` at `address`.
fn resource_expressions<'w>(
    address: String,
    r: &'w ResourceConfig,
    out: &mut Vec<(String, &'static str, &'w Expression)>,
) {
    let lc = &r.lifecycle;
    let plan = (r.attributes.values())
        .chain(r.count.iter())
        .chain(r.for_each.iter())
        .chain(lc.enabled.iter())
        .chain(lc.replace_triggered_by.iter())
        .chain(
            (lc.preconditions.iter().chain(&lc.postconditions))
                .flat_map(|c| [&c.condition, &c.error_message]),
        );
    let apply = (r.connection.iter().flat_map(|c| c.expressions())).chain(
        (r.provisioners.iter()).flat_map(|p| {
            p.config
                .values()
                .chain(p.connection.iter().flat_map(|c| c.expressions()))
        }),
    );
    out.extend(plan.map(|e| (address.clone(), "plan", e)));
    out.extend(apply.map(|e| (address.clone(), "apply", e)));
}

/// Every expression of the module `ws` with the address it belongs to and when it is
/// evaluated (`apply` for provisioners and connections).
fn expressions(ws: &WorkspaceConfig) -> Vec<(String, &'static str, &Expression)> {
    let mut out: Vec<(String, &'static str, &Expression)> = Vec::new();
    for r in &ws.resources {
        resource_expressions(resource_address("", r), r, &mut out);
    }
    for r in &ws.data_sources {
        resource_expressions(resource_address("data.", r), r, &mut out);
    }
    for r in &ws.ephemerals {
        resource_expressions(resource_address("ephemeral.", r), r, &mut out);
    }
    for c in &ws.checks {
        if let Some(r) = &c.data {
            resource_expressions(resource_address("data.", r), r, &mut out);
        }
        let asserts = c
            .asserts
            .iter()
            .flat_map(|a| [&a.condition, &a.error_message]);
        out.extend(asserts.map(|e| (format!("check.{}", c.name), "plan", e)));
    }
    for o in &ws.outputs {
        let conditions = o
            .preconditions
            .iter()
            .flat_map(|c| [&c.condition, &c.error_message]);
        let all = std::iter::once(&o.value).chain(conditions);
        out.extend(all.map(|e| (format!("output.{}", o.name), "plan", e)));
    }
    for (name, e) in &ws.locals {
        out.push((format!("local.{name}"), "plan", e));
    }
    for v in &ws.variables {
        let rules = v
            .validation
            .iter()
            .flat_map(|c| [&c.condition, &c.error_message]);
        let all = v.default.iter().chain(rules);
        out.extend(all.map(|e| (format!("var.{}", v.name), "plan", e)));
    }
    for m in &ws.modules {
        let all = (m.variables.values())
            .chain(m.count.iter())
            .chain(m.for_each.iter())
            .chain(m.enabled.iter())
            .chain(m.source_expr.iter())
            .chain(m.version_expr.iter());
        out.extend(all.map(|e| (format!("module.{}", m.name), "plan", e)));
    }
    for p in &ws.providers {
        let name = match &p.alias {
            Some(a) => format!("provider.{}.{a}", p.name),
            None => format!("provider.{}", p.name),
        };
        let all = p.config.values().chain(p.for_each.iter());
        out.extend(all.map(|e| (name.clone(), "plan", e)));
    }
    for i in &ws.imports {
        let all = [&i.to, &i.id]
            .into_iter()
            .chain(i.for_each.iter())
            .chain(i.identity.iter());
        out.extend(all.map(|e| (import_address(&i.to), "plan", e)));
    }
    for removed in &ws.removed {
        let all = (removed.provisioners.iter()).flat_map(|p| {
            p.config
                .values()
                .chain(p.connection.iter().flat_map(|c| c.expressions()))
        });
        out.extend(all.map(|e| (removed.from.clone(), "apply", e)));
    }
    out
}

/// Whether `e`, in the module `ws`, reads an ephemeral value as written: an ephemeral
/// resource or an `ephemeral = true` variable, directly or through locals, outside
/// `ephemeralasnull()`.
fn reads_ephemeral(ws: &WorkspaceConfig, e: &Expression) -> bool {
    reads_ephemeral_in(ws, e, &mut HashSet::new())
}

fn reads_ephemeral_in(ws: &WorkspaceConfig, e: &Expression, seen: &mut HashSet<String>) -> bool {
    // The nodes inside `ephemeralasnull(...)`, by address: that call drops the mark.
    let mut nulled: HashSet<*const Expression> = HashSet::new();
    e.walk(&mut |x| {
        if let Expression::FunctionCall { name, args, .. } = x {
            if name.strip_prefix("core::").unwrap_or(name) == "ephemeralasnull" {
                for a in args {
                    a.walk(&mut |y| {
                        nulled.insert(y as *const Expression);
                    });
                }
            }
        }
    });
    let mut refs: Vec<Vec<String>> = Vec::new();
    e.walk(&mut |x| match x {
        Expression::Reference(parts) if !nulled.contains(&(x as *const Expression)) => {
            refs.push(parts.clone())
        }
        _ => {}
    });
    refs.iter().any(|parts| match &parts[..] {
        [kind, _, ..] if kind == "ephemeral" => true,
        [kind, name, ..] if kind == "var" => {
            (ws.variables.iter()).any(|v| &v.name == name && v.ephemeral)
        }
        [kind, name, ..] if kind == "local" => {
            seen.insert(name.clone())
                && (ws.locals.get(name)).is_some_and(|l| reads_ephemeral_in(ws, l, seen))
        }
        _ => false,
    })
}
