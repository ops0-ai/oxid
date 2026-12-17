use crate::executor::unknown::{contains_unknown, is_unknown, strip_unknowns};
use colored::Colorize;

use crate::executor::engine::{PlanSummary, PlannedChange, ResourceAction};
use crate::state::models::ResourceState;

/// Stand for a masked part of a value being shown, unchanged or changed.
const MASKED: &str = "\u{1}(sensitive value)";
const MASKED_NEW: &str = "\u{2}(sensitive value)";

/// Print a success message.
pub fn print_success(msg: &str) {
    println!("{} {}", "✓".green().bold(), msg.green());
}

/// Print an error message.
pub fn print_error(msg: &str) {
    println!("{} {}", "✗".red().bold(), msg.red());
}

/// Print a resource-level execution plan in a Terraform-like format.
pub fn print_resource_plan(plan: &PlanSummary, _targets: &[String]) {
    println!();
    // Marks of unchanged rows made precise (rows written by an earlier version): no action.
    let resaved = plan
        .changes
        .iter()
        .filter(|c| !c.resave_marks.is_empty())
        .count();
    if resaved > 0 {
        println!(
            "Note: {resaved} resource(s)' saved sensitivity records will be refreshed on the \
             next apply (no change to infrastructure)."
        );
    }

    // Outputs that change, by name as OpenTofu lists them.
    let mut outputs: Vec<_> = plan
        .outputs
        .iter()
        .filter(|o| o.action != ResourceAction::NoOp)
        .collect();
    outputs.sort_by(|a, b| a.name.cmp(&b.name));

    if plan.changes.is_empty() && outputs.is_empty() {
        println!("{}", "No changes. Infrastructure is up-to-date.".green());
        return;
    }

    // Check if there are any actionable changes (engine already filtered by target).
    // Data sources already read during the plan are not actions.
    let actionable: Vec<&PlannedChange> = plan
        .changes
        .iter()
        .filter(|c| c.action != ResourceAction::NoOp || c.moved_from.is_some())
        .filter(|c| !(c.action == ResourceAction::Read && c.planned_state.is_some()))
        .collect();

    if !actionable.is_empty() {
        // Legend
        println!("Oxid used the selected providers to generate the following execution plan.");
        println!("Resource actions are indicated with the following symbols:");

        let has_creates = actionable
            .iter()
            .any(|c| c.action == ResourceAction::Create);
        let has_updates = actionable
            .iter()
            .any(|c| c.action == ResourceAction::Update);
        let has_deletes = actionable
            .iter()
            .any(|c| c.action == ResourceAction::Delete);
        let has_replaces = |cbd: bool| {
            actionable
                .iter()
                .any(|c| c.action == ResourceAction::Replace && c.create_before_destroy == cbd)
        };
        let has_reads = actionable.iter().any(|c| c.action == ResourceAction::Read);

        if has_creates {
            println!("  {} create", "+".green().bold());
        }
        if has_updates {
            println!("  {} update in-place", "~".yellow().bold());
        }
        if has_replaces(false) {
            println!(
                "  {} destroy and then create replacement",
                "-/+".magenta().bold()
            );
        }
        if has_replaces(true) {
            println!(
                "  {} create replacement and then destroy",
                "+/-".magenta().bold()
            );
        }
        if has_deletes {
            println!("  {} destroy", "-".red().bold());
        }
        if actionable
            .iter()
            .any(|c| c.action == ResourceAction::Forget)
        {
            println!("  . forget");
        }
        if has_reads {
            println!(" {} read (data resources)", "<=".cyan().bold());
        }

        println!();
        println!("Oxid will perform the following actions:");
        println!();

        // Print each resource
        for change in &actionable {
            print_resource_change(change);
        }
    }

    // Print summary
    if plan.has_changes() || outputs.is_empty() {
        println!("{}", plan);
        println!();
    }

    if !outputs.is_empty() {
        println!("Changes to Outputs:");
        let name_width = outputs.iter().map(|o| o.name.len()).max().unwrap_or(10);
        for output in &outputs {
            let (icon, color_fn): (&str, fn(&str) -> colored::ColoredString) = match output.action {
                ResourceAction::Update => ("~", |s: &str| s.yellow()),
                ResourceAction::Delete => ("-", |s: &str| s.red()),
                _ => ("+", |s: &str| s.green()),
            };
            let new = output.value.as_ref().filter(|_| output.value_known);
            let value_display = match (&output.action, &output.prior) {
                (ResourceAction::Delete, _) if output.sensitive => {
                    "(sensitive value) -> null".to_string()
                }
                _ if output.sensitive => "(sensitive value)".to_string(),
                (ResourceAction::Delete, Some(p)) => format!("{} -> null", render(p, '-', 0)),
                (ResourceAction::Update, Some(p)) => match new {
                    Some(n) => diff(p, n, 0),
                    None => format!("{} -> (known after apply)", render(p, '-', 0)),
                },
                _ => new.map_or("(known after apply)".to_string(), |n| render(n, '+', 0)),
            };
            let line = format!(
                "  {} {:<width$} = {}",
                icon,
                output.name,
                value_display,
                width = name_width,
            );
            println!("{}", color_fn(&line));
        }
        println!();
        if !plan.has_changes() {
            println!(
                "You can apply this plan to save these new output values to the Oxid state, \
                 without changing any real infrastructure."
            );
            println!();
        }
    }
}

/// Print a single resource change with its attributes.
fn print_resource_change(change: &PlannedChange) {
    if let Some(ref from) = change.moved_from {
        // As Terraform shows an implied move; a change at the new address follows.
        println!(
            "  {} {} has moved to {}",
            "#".dimmed(),
            from.bold(),
            change.address.bold()
        );
        if change.action == ResourceAction::NoOp {
            println!();
            return;
        }
    }
    let (icon, color_fn): (&str, fn(&str) -> colored::ColoredString) = match change.action {
        ResourceAction::Create => ("+", |s: &str| s.green()),
        ResourceAction::Update => ("~", |s: &str| s.yellow()),
        ResourceAction::Delete => ("-", |s: &str| s.red()),
        ResourceAction::Replace if change.create_before_destroy => ("+/-", |s: &str| s.magenta()),
        ResourceAction::Replace => ("-/+", |s: &str| s.magenta()),
        ResourceAction::Read => ("<=", |s: &str| s.cyan()),
        ResourceAction::Forget => (".", |s: &str| s.normal()),
        ResourceAction::NoOp => return,
    };

    let action_desc = match change.action {
        ResourceAction::Create => "will be created",
        ResourceAction::Update => "will be updated in-place",
        ResourceAction::Delete => "will be destroyed",
        ResourceAction::Replace => "must be replaced",
        ResourceAction::Read => "will be read during apply",
        ResourceAction::Forget => "will be removed from the state but will not be destroyed",
        ResourceAction::NoOp => return,
    };
    // Marked parts of an attribute show as "(sensitive value)", one that changes as another
    // marker so the change shows (marked attributes are masked whole below).
    let mut shown = change.clone();
    for state in [
        &mut shown.prior_state,
        &mut shown.planned_state,
        &mut shown.user_config,
    ] {
        state.iter_mut().for_each(crate::cty::json::strip_wrappers);
    }
    let change = &shown.clone();
    for part in change.sensitive_attrs.iter().filter(|k| k.contains('[')) {
        use crate::cty::path::{marked_value, mask_leaves};
        let at = |s: Option<&serde_json::Value>| s.and_then(|s| marked_value(s, part).cloned());
        let changed = at(change.prior_state.as_ref()) != at(change.planned_state.as_ref());
        let marker = serde_json::Value::from(MASKED);
        let part = std::slice::from_ref(part);
        for state in [&mut shown.prior_state, &mut shown.user_config] {
            state.iter_mut().for_each(|s| mask_leaves(s, part, &marker));
        }
        let marker = serde_json::Value::from(if changed { MASKED_NEW } else { MASKED });
        shown
            .planned_state
            .iter_mut()
            .for_each(|s| mask_leaves(s, part, &marker));
    }
    let change = &shown;

    // Header: # aws_vpc.main will be created
    println!(
        "  {} {} {}",
        "#".dimmed(),
        change.address.bold(),
        action_desc.dimmed()
    );

    // Resource block: + resource "aws_vpc" "main" {
    let is_data = change.address.starts_with("data.");
    let (block_type, res_type, res_name) = if is_data {
        // data.aws_ami.amazon_linux → data "aws_ami" "amazon_linux"
        let stripped = change
            .address
            .strip_prefix("data.")
            .unwrap_or(&change.address);
        let parts: Vec<&str> = stripped.splitn(2, '.').collect();
        if parts.len() == 2 {
            ("data", parts[0], parts[1])
        } else {
            ("data", change.resource_type.as_str(), stripped)
        }
    } else {
        let parts: Vec<&str> = change.address.splitn(2, '.').collect();
        if parts.len() == 2 {
            ("resource", parts[0], parts[1])
        } else {
            (
                "resource",
                change.resource_type.as_str(),
                change.address.as_str(),
            )
        }
    };
    let header = format!(
        "  {} {} \"{}\" \"{}\" {{",
        icon, block_type, res_type, res_name
    );
    println!("{}", color_fn(&header));

    // Collect user-specified keys for identification
    let user_keys: std::collections::HashSet<String> = change
        .user_config
        .as_ref()
        .and_then(|v| v.as_object())
        .map(|obj| {
            obj.keys()
                .filter(|k| {
                    let v = &obj[k.as_str()];
                    !v.is_null()
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    // Print attributes from planned state
    if let Some(ref planned) = change.planned_state {
        if let Some(obj) = planned.as_object() {
            let prior_obj = change.prior_state.as_ref().and_then(|v| v.as_object());

            // Sort keys: user-specified first, then alphabetical
            let mut keys: Vec<&String> = obj.keys().collect();
            keys.sort_by(|a, b| {
                let a_user = user_keys.contains(a.as_str());
                let b_user = user_keys.contains(b.as_str());
                match (a_user, b_user) {
                    (true, false) => std::cmp::Ordering::Less,
                    (false, true) => std::cmp::Ordering::Greater,
                    _ => a.cmp(b),
                }
            });

            // Find max key length for alignment
            let max_key_len = keys.iter().map(|k| k.len()).max().unwrap_or(0).min(50);

            for key in &keys {
                let value = &obj[key.as_str()];

                // Skip null values that aren't user-specified (reduce noise)
                if value.is_null() && !user_keys.contains(key.as_str()) {
                    continue;
                }

                // Skip very large nested objects/arrays unless user-specified
                if !user_keys.contains(key.as_str()) {
                    match value {
                        serde_json::Value::Object(m) if m.len() > 8 => continue,
                        serde_json::Value::Array(a) if a.len() > 10 => continue,
                        _ => {}
                    }
                }

                let masked = change.sensitive_attrs.iter().any(|k| k == key.as_str());
                // Updates and replacements show `old -> new` for what changes.
                let changed_from = match change.action {
                    ResourceAction::Update | ResourceAction::Replace => prior_obj
                        .and_then(|p| p.get(key.as_str()))
                        .filter(|p| *p != value),
                    _ => None,
                };
                let mut display_val = match changed_from {
                    _ if masked => "(sensitive value)".to_string(),
                    Some(old) if !old.is_null() => format_change(old, value),
                    // What an update keeps is not being added: no `+` on its map entries.
                    _ if matches!(
                        change.action,
                        ResourceAction::Update | ResourceAction::Replace
                    ) && prior_obj.and_then(|p| p.get(key.as_str())) == Some(value) =>
                    {
                        format_value(value, ' ')
                    }
                    _ => format_value_short(value),
                };
                if change.action == ResourceAction::Replace
                    // A nested path marks its top-level attribute, the one shown here.
                    && change
                        .requires_replace
                        .iter()
                        .any(|k| crate::cty::path::path_steps(k).0 == key.as_str())
                {
                    display_val.push_str(" # forces replacement");
                }
                let attr_icon = match change.action {
                    ResourceAction::Update | ResourceAction::Replace => {
                        if changed_from.is_some() {
                            "~"
                        } else {
                            " "
                        }
                    }
                    _ => "+",
                };

                let line = format!(
                    "      {} {:<width$} = {}",
                    attr_icon,
                    key,
                    display_val,
                    width = max_key_len
                );
                println!("{}", color_fn(&line));
            }
        }
    } else if matches!(
        change.action,
        ResourceAction::Create | ResourceAction::Replace | ResourceAction::Read
    ) {
        // No planned state yet — show user config
        if let Some(ref config) = change.user_config {
            if let Some(obj) = config.as_object() {
                let max_key_len = obj.keys().map(|k| k.len()).max().unwrap_or(0).min(50);
                for (key, value) in obj {
                    if value.is_null() {
                        continue;
                    }
                    let display_val = if change.sensitive_attrs.iter().any(|k| k == key) {
                        "(sensitive value)".to_string()
                    } else {
                        format_value_short(value)
                    };
                    let line = format!(
                        "      + {:<width$} = {}",
                        key,
                        display_val,
                        width = max_key_len
                    );
                    println!("{}", color_fn(&line));
                }
            }
        }
    } else if change.action == ResourceAction::Delete {
        // What is destroyed: the prior attributes
        if let Some(obj) = change.prior_state.as_ref().and_then(|v| v.as_object()) {
            let mut keys: Vec<&String> =
                obj.keys().filter(|k| !obj[k.as_str()].is_null()).collect();
            keys.sort();
            let max_key_len = keys.iter().map(|k| k.len()).max().unwrap_or(0).min(50);
            for key in keys {
                let display_val = if change.sensitive_attrs.iter().any(|k| k == key) {
                    "(sensitive value)".to_string()
                } else {
                    format_value(&obj[key.as_str()], '-')
                };
                let line = format!(
                    "      - {:<width$} = {} -> null",
                    key,
                    display_val,
                    width = max_key_len
                );
                println!("{}", color_fn(&line));
            }
        }
    }

    let closing = format!(
        "  {} }}",
        if change.action == ResourceAction::Delete {
            "-"
        } else {
            " "
        }
    );
    println!("{}", color_fn(&closing));
    println!();
}

/// `old -> new`; for two maps, only the keys that change, one per line, as Terraform shows them.
fn format_change(old: &serde_json::Value, new: &serde_json::Value) -> String {
    // Two lists of blocks of one length: the changed blocks, each as its changed keys.
    if let (Some(o), Some(n)) = (old.as_array(), new.as_array()) {
        if o.len() == n.len() && o.iter().chain(n).all(|v| v.is_object()) {
            let mut lines = vec!["[".to_string()];
            for (a, b) in o.iter().zip(n).filter(|(a, b)| a != b) {
                let block = format_change(a, b).replace('\n', "\n    ");
                lines.push(format!("          ~ {block},"));
            }
            lines.push("        ]".to_string());
            return lines.join("\n");
        }
    }
    let (Some(o), Some(n)) = (old.as_object(), new.as_object()) else {
        return format!("{} -> {}", format_value_short(old), format_value_short(new));
    };
    let mut keys: Vec<&String> = o.keys().chain(n.keys()).collect();
    keys.sort();
    keys.dedup();
    let mut lines = vec!["{".to_string()];
    for k in keys {
        let line = match (o.get(k), n.get(k)) {
            (Some(a), Some(b)) if a == b => continue,
            (Some(a), Some(b)) => format!(
                "~ \"{k}\" = {} -> {}",
                format_value_short(a),
                format_value_short(b)
            ),
            (None, Some(b)) => format!("+ \"{k}\" = {}", format_value_short(b)),
            (Some(a), None) => format!("- \"{k}\" = {}", format_value_short(a)),
            (None, None) => continue,
        };
        lines.push(format!("          {line}"));
    }
    lines.push("        }".to_string());
    lines.join("\n")
}

/// Format a JSON value for short inline display.
fn format_value_short(value: &serde_json::Value) -> String {
    format_value(value, '+')
}

/// [`format_value_short`], with `sign` before the entries of a map (`-` for what is destroyed).
fn format_value(value: &serde_json::Value, sign: char) -> String {
    if is_unknown(value) {
        return "(known after apply)".dimmed().to_string();
    }
    match value {
        serde_json::Value::String(s) if s == MASKED || s == MASKED_NEW => {
            "(sensitive value)".to_string()
        }
        serde_json::Value::String(s) => quote(s),
        serde_json::Value::Null => "null".dimmed().to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => crate::executor::eval::number_string(n),
        serde_json::Value::Array(arr) => {
            if arr.is_empty() {
                "[]".to_string()
            } else if arr.len() <= 4
                && arr
                    .iter()
                    .all(|v| matches!(v, serde_json::Value::String(_)))
            {
                let items: Vec<String> = arr.iter().map(format_value_short).collect();
                format!("[{}]", items.join(", "))
            } else {
                format!("[...{} items]", arr.len())
            }
        }
        serde_json::Value::Object(obj) => {
            if obj.is_empty() {
                "{}".to_string()
            } else {
                // Multi-line block style like Terraform
                let mut lines = Vec::new();
                let max_key_len = obj.keys().map(|k| k.len()).max().unwrap_or(0);
                lines.push("{".to_string());
                for (k, v) in obj {
                    lines.push(format!(
                        "          {sign} {:<width$} = {}",
                        quote(k),
                        format_value(v, sign),
                        width = max_key_len + 2,
                    ));
                }
                lines.push("        }".to_string());
                lines.join("\n")
            }
        }
    }
}

/// A string quoted as OpenTofu shows it (`"say \"hi\""`).
fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// An object key as OpenTofu shows it: quoted unless it is an identifier.
fn key(k: &str) -> String {
    let ident = k.starts_with(|c: char| c.is_alphabetic() || c == '_')
        && k.chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-');
    match ident {
        true => k.to_string(),
        false => quote(k),
    }
}

/// The lines of a multi-line string shown as a heredoc (without the newline ending it).
fn heredoc_lines(s: &str) -> Vec<&str> {
    s.strip_suffix('\n').unwrap_or(s).split('\n').collect()
}

/// The edit script from `a` to `b` (a longest common subsequence): `' '` kept, `'-'`
/// removed, `'+'` added.
fn edits<'v, T: PartialEq>(a: &'v [T], b: &'v [T]) -> Vec<(char, &'v T)> {
    let (n, m) = (a.len(), b.len());
    // shortcut: long sequences keep only their common start and end (no quadratic table),
    // so a big output stays cheap to show; diff them exactly if that ever matters.
    if n.saturating_mul(m) > 1 << 20 {
        let pre = a.iter().zip(b).take_while(|(x, y)| x == y).count();
        let suf = a[pre..]
            .iter()
            .rev()
            .zip(b[pre..].iter().rev())
            .take_while(|(x, y)| x == y)
            .count();
        let mut out: Vec<_> = a[..pre].iter().map(|v| (' ', v)).collect();
        out.extend(a[pre..n - suf].iter().map(|v| ('-', v)));
        out.extend(b[pre..m - suf].iter().map(|v| ('+', v)));
        out.extend(a[n - suf..].iter().map(|v| (' ', v)));
        return out;
    }
    let mut lcs = vec![vec![0usize; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i][j] = match a[i] == b[j] {
                true => lcs[i + 1][j + 1] + 1,
                false => lcs[i + 1][j].max(lcs[i][j + 1]),
            };
        }
    }
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while i < n || j < m {
        if i < n && j < m && a[i] == b[j] {
            out.push((' ', &a[i]));
            (i, j) = (i + 1, j + 1);
        } else if i < n && (j == m || lcs[i + 1][j] >= lcs[i][j + 1]) {
            out.push(('-', &a[i]));
            i += 1;
        } else {
            out.push(('+', &b[j]));
            j += 1;
        }
    }
    out
}

/// Indentation of the elements of a value shown at `depth`, and of its closing line.
fn indents(depth: usize) -> (String, String) {
    (" ".repeat(2 + 4 * (depth + 1)), " ".repeat(4 * (depth + 1)))
}

/// An output value as OpenTofu shows it in a plan at nesting `depth`, `sign` before each
/// element (`+` added, `-` removed, ` ` unchanged).
fn render(v: &serde_json::Value, sign: char, depth: usize) -> String {
    use serde_json::Value as Json;
    if is_unknown(v) {
        return "(known after apply)".to_string();
    }
    let (inner, close) = indents(depth);
    match v {
        Json::String(s) if s.contains('\n') => {
            let lines: String = heredoc_lines(s)
                .iter()
                .map(|l| format!("{inner}  {l}\n"))
                .collect();
            format!("<<-EOT\n{lines}{close}EOT")
        }
        Json::String(s) => quote(s),
        Json::Array(a) if !a.is_empty() => {
            let items: String = a
                .iter()
                .map(|v| format!("{inner}{sign} {},\n", render(v, sign, depth + 1)))
                .collect();
            format!("[\n{items}{close}]")
        }
        Json::Object(m) if !m.is_empty() => {
            let width = m.keys().map(|k| key(k).chars().count()).max().unwrap_or(0);
            let items: String = m
                .iter()
                .map(|(k, v)| {
                    let v = render(v, sign, depth + 1);
                    format!("{inner}{sign} {:<width$} = {v}\n", key(k))
                })
                .collect();
            format!("{{\n{items}{close}}}")
        }
        Json::Number(n) => crate::executor::eval::number_string(n),
        v => v.to_string(),
    }
}

/// A changed output value as OpenTofu shows it: what changes inside objects and lists
/// (unchanged attributes hidden, one unchanged element kept around each change), lines of
/// multi-line strings, else `old -> new`.
// shortcut: maps and objects both say "attribute" (OpenTofu says "element" for maps), and
// lists of objects pair a removed and an added element by position, not by similarity.
fn diff(old: &serde_json::Value, new: &serde_json::Value, depth: usize) -> String {
    use serde_json::Value as Json;
    let (inner, close) = indents(depth);
    let hidden = |n: usize, what: &str| match n {
        0 => String::new(),
        1 => format!("{inner}  # (1 unchanged {what} hidden)\n"),
        n => format!("{inner}  # ({n} unchanged {what}s hidden)\n"),
    };
    match (old, new) {
        _ if old == new => render(new, ' ', depth),
        (Json::Object(o), Json::Object(n)) => {
            let mut keys: Vec<&String> = o.keys().chain(n.keys()).collect();
            keys.sort();
            keys.dedup();
            let mut lines = Vec::new();
            for k in &keys {
                match (o.get(*k), n.get(*k)) {
                    (Some(a), Some(b)) if a == b => {}
                    (Some(a), Some(b)) => lines.push(('~', key(k), diff(a, b, depth + 1))),
                    (None, Some(b)) => lines.push(('+', key(k), render(b, '+', depth + 1))),
                    (Some(Json::Null), None) => lines.push(('-', key(k), "null".to_string())),
                    (Some(a), None) => {
                        let a = render(a, '-', depth + 1);
                        lines.push(('-', key(k), format!("{a} -> null")));
                    }
                    (None, None) => {}
                }
            }
            let width = lines.iter().map(|l| l.1.chars().count()).max().unwrap_or(0);
            let shown: String = lines
                .iter()
                .map(|(s, k, v)| format!("{inner}{s} {k:<width$} = {v}\n"))
                .collect();
            let hidden = hidden(keys.len() - lines.len(), "attribute");
            format!("{{\n{shown}{hidden}{close}}}")
        }
        (Json::Array(o), Json::Array(n)) => {
            // A removed object or list followed by an added one changes in place.
            let mut ops: Vec<(char, &Json, Option<&Json>)> = Vec::new();
            for (s, v) in edits(o, n) {
                let same_kind =
                    |p: &Json| (p.is_object() && v.is_object()) || (p.is_array() && v.is_array());
                match ops.last_mut() {
                    Some((c @ '-', p, next @ None)) if s == '+' && same_kind(p) => {
                        (*c, *next) = ('~', Some(v));
                    }
                    _ => ops.push((s, v, None)),
                }
            }
            let shown = |i: usize| {
                ops[i.saturating_sub(1)..(i + 2).min(ops.len())]
                    .iter()
                    .any(|o| o.0 != ' ')
            };
            let (mut out, mut skipped) = (String::from("[\n"), 0);
            for (i, (s, v, next)) in ops.iter().enumerate() {
                if !shown(i) {
                    skipped += 1;
                    continue;
                }
                out += &hidden(std::mem::take(&mut skipped), "element");
                let v = match (s, next) {
                    ('~', Some(n)) => diff(v, n, depth + 1),
                    _ => render(v, *s, depth + 1),
                };
                out += &format!("{inner}{s} {v},\n");
            }
            format!("{out}{}{close}]", hidden(skipped, "element"))
        }
        (Json::String(a), Json::String(b)) if a.contains('\n') || b.contains('\n') => {
            let lines: String = edits(&heredoc_lines(a), &heredoc_lines(b))
                .iter()
                .map(|(s, l)| format!("{inner}{s} {l}\n"))
                .collect();
            format!("<<-EOT\n{lines}{close}EOT")
        }
        _ => format!("{} -> {}", render(old, '-', depth), render(new, '+', depth)),
    }
}

/// Format an output value for display after apply, matching Terraform's style.
pub fn format_output_value(value: &serde_json::Value, indent: usize) -> String {
    let pad = "  ".repeat(indent);
    if is_unknown(value) {
        return "(known after apply)".to_string();
    }
    match value {
        serde_json::Value::String(s) if s.contains('\n') => format!("<<EOT\n{s}\nEOT"),
        serde_json::Value::String(s) => quote(s),
        serde_json::Value::Null => "null".to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => crate::executor::eval::number_string(n),
        serde_json::Value::Array(arr) => {
            if arr.is_empty() {
                return "[]".to_string();
            }
            let mut lines = vec!["[".to_string()];
            for item in arr {
                lines.push(format!(
                    "{}  {},",
                    pad,
                    format_output_value(item, indent + 1)
                ));
            }
            lines.push(format!("{}]", pad));
            lines.join("\n")
        }
        serde_json::Value::Object(obj) => {
            if obj.is_empty() {
                return "{}".to_string();
            }
            let mut lines = vec!["{".to_string()];
            let key_width = obj.keys().map(|k| k.len()).max().unwrap_or(0);
            for (k, v) in obj {
                lines.push(format!(
                    "{}  {:<width$} = {}",
                    pad,
                    quote(k),
                    format_output_value(v, indent + 1),
                    width = key_width + 2,
                ));
            }
            lines.push(format!("{}}}", pad));
            lines.join("\n")
        }
    }
}

/// Convert a ResourceAction to Terraform-compatible action strings.
fn action_to_tf_actions(action: &ResourceAction) -> Vec<&'static str> {
    match action {
        ResourceAction::Create => vec!["create"],
        ResourceAction::Update => vec!["update"],
        ResourceAction::Delete => vec!["delete"],
        ResourceAction::Replace => vec!["delete", "create"],
        ResourceAction::Read => vec!["read"],
        ResourceAction::NoOp => vec!["no-op"],
        ResourceAction::Forget => vec!["forget"],
    }
}

/// Build `after_unknown` — marks fields in planned_state that are unknown (null in planned
/// but not explicitly set by user config).
fn build_after_unknown(planned: Option<&serde_json::Value>) -> serde_json::Value {
    match planned {
        Some(v) if is_unknown(v) => serde_json::Value::Bool(true),
        Some(serde_json::Value::Object(map)) => serde_json::Value::Object(
            map.iter()
                .filter(|(_, v)| contains_unknown(v))
                .map(|(k, v)| (k.clone(), build_after_unknown(Some(v))))
                .collect(),
        ),
        Some(serde_json::Value::Array(items)) if items.iter().any(contains_unknown) => {
            serde_json::Value::Array(
                items
                    .iter()
                    .map(|v| {
                        if contains_unknown(v) {
                            build_after_unknown(Some(v))
                        } else {
                            serde_json::Value::Bool(false)
                        }
                    })
                    .collect(),
            )
        }
        _ => serde_json::json!({}),
    }
}

/// Parse address into (type, name) — e.g. "aws_vpc.main" → ("aws_vpc", "main")
/// Strips index suffix [0] or ["key"] from name for Terraform JSON compatibility.
fn parse_address(address: &str) -> (&str, &str) {
    // Handle data sources: "data.aws_ami.name" → type="aws_ami", name="name"
    let addr = address.strip_prefix("data.").unwrap_or(address);
    if let Some(dot) = addr.find('.') {
        let name = &addr[dot + 1..];
        // Strip index suffix: "nat[0]" → "nat", "bucket[\"key\"]" → "bucket"
        let clean_name = if let Some(bracket) = name.find('[') {
            &name[..bracket]
        } else {
            name
        };
        (&addr[..dot], clean_name)
    } else {
        (addr, "")
    }
}

/// Normalize provider source to full registry path.
/// e.g. "hashicorp/aws" → "registry.terraform.io/hashicorp/aws"
fn normalize_provider_name(source: &str) -> String {
    let source = crate::provider::manager::split_instance(source).0;
    if source.matches('/').count() == 1 {
        format!("registry.terraform.io/{}", source)
    } else {
        source.to_string()
    }
}

/// Print the plan as Terraform-compatible JSON (matches `terraform show -json tfplan`).
pub fn print_plan_json(plan: &PlanSummary) {
    let version = env!("CARGO_PKG_VERSION");

    // Build resource_changes array (Terraform format)
    let resource_changes: Vec<serde_json::Value> = plan
        .changes
        .iter()
        .filter(|c| c.action != ResourceAction::Read || c.address.starts_with("data."))
        .map(|c| {
            // Dynamic values as Terraform shows them, without oxid's type wrapper.
            let mut c = c.clone();
            for state in [&mut c.prior_state, &mut c.planned_state, &mut c.user_config] {
                state.iter_mut().for_each(crate::cty::json::strip_wrappers);
            }
            let c = &c;
            let (resource_type, name) = parse_address(&c.address);
            let mode = if c.address.starts_with("data.") {
                "data"
            } else {
                "managed"
            };
            let actions = match c.action {
                ResourceAction::Replace if c.create_before_destroy => vec!["create", "delete"],
                _ => action_to_tf_actions(&c.action),
            };
            let provider_name = normalize_provider_name(&c.provider_source);

            let before_sensitive = marked_sensitive_values(c.prior_state.as_ref(), c);
            let after_sensitive = marked_sensitive_values(c.planned_state.as_ref(), c);

            let mut entry = serde_json::json!({
                "address": c.address,
                "mode": mode,
                "type": resource_type,
                "name": name,
                "provider_name": provider_name,
                "change": {
                    "actions": actions,
                    "before": c.prior_state,
                    "after": c.planned_state.as_ref().map(strip_unknowns),
                    "after_unknown": build_after_unknown(c.planned_state.as_ref()),
                    "before_sensitive": before_sensitive,
                    "after_sensitive": after_sensitive,
                }
            });
            if let Some(ref idx) = c.index {
                entry["index"] = idx.clone();
            }
            if let Some(ref from) = c.moved_from {
                entry["previous_address"] = serde_json::json!(from);
            }
            entry
        })
        .collect();

    // Build planned_values.root_module.resources
    let planned_resources: Vec<serde_json::Value> = plan
        .changes
        .iter()
        .filter(|c| {
            !c.address.starts_with("data.")
                && matches!(
                    c.action,
                    ResourceAction::Create
                        | ResourceAction::Update
                        | ResourceAction::Replace
                        | ResourceAction::NoOp
                )
        })
        .map(|c| {
            let mut c = c.clone();
            c.planned_state
                .iter_mut()
                .for_each(crate::cty::json::strip_wrappers);
            let c = &c;
            let (resource_type, name) = parse_address(&c.address);
            let provider_name = normalize_provider_name(&c.provider_source);
            let mut entry = serde_json::json!({
                "address": c.address,
                "mode": "managed",
                "type": resource_type,
                "name": name,
                "provider_name": provider_name,
                "schema_version": 0,
                "values": c.planned_state.as_ref().map(strip_unknowns),
                "sensitive_values": marked_sensitive_values(c.planned_state.as_ref(), c),
            });
            if let Some(ref idx) = c.index {
                entry["index"] = idx.clone();
            }
            entry
        })
        .collect();

    // Build planned_values.outputs (Terraform: just {"sensitive": false} per output)
    let mut planned_outputs = serde_json::Map::new();
    for output in &plan.outputs {
        let mut planned = serde_json::json!({ "sensitive": output.sensitive });
        if let Some(v) = output.value.as_ref().filter(|_| output.value_known) {
            planned["value"] = v.clone();
        }
        planned_outputs.insert(output.name.clone(), planned);
    }

    // Build output_changes (Terraform format: map of name → change object)
    let mut output_changes = serde_json::Map::new();
    for output in &plan.outputs {
        let actions = action_to_tf_actions(&output.action);
        output_changes.insert(
            output.name.clone(),
            serde_json::json!({
                "actions": actions,
                "before": null,
                "after": output.value.as_ref().filter(|_| output.value_known),
                "after_unknown": !output.value_known,
                "after_sensitive": output.sensitive,
                "before_sensitive": false,
            }),
        );
    }

    let mut json = serde_json::json!({
        "format_version": "1.2",
        "terraform_version": format!("oxid-{}", version),
        "applyable": plan.creates > 0 || plan.updates > 0 || plan.deletes > 0 || plan.replaces > 0,
        "complete": true,
        "errored": false,
        "variables": plan.variables,
        "planned_values": {
            "outputs": planned_outputs,
            "root_module": {
                "resources": planned_resources,
            }
        },
        "resource_changes": resource_changes,
        "output_changes": output_changes,
    });

    // Include configuration section if available (matches Terraform's `configuration` block)
    if !plan.configuration.is_null() {
        json["configuration"] = plan.configuration.clone();
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&json).unwrap_or_default()
    );
}

/// [`build_sensitive_values`] of `state` with `c`'s marks set: a marked part marks its whole
/// top-level attribute here. `false` for no state.
fn marked_sensitive_values(
    state: Option<&serde_json::Value>,
    c: &PlannedChange,
) -> serde_json::Value {
    if state.is_none() {
        return serde_json::json!(false);
    }
    let mut marks = build_sensitive_values(state);
    for k in &c.sensitive_attrs {
        let (top, _) = crate::cty::path::path_steps(k);
        marks[top] = serde_json::json!(true);
    }
    marks
}

/// Build sensitive_values structure matching Terraform format.
/// Objects get `{}` for each nested object, arrays get `[]` or `[false, ...]` etc.
fn build_sensitive_values(state: Option<&serde_json::Value>) -> serde_json::Value {
    match state {
        Some(serde_json::Value::Object(obj)) => {
            let mut result = serde_json::Map::new();
            for (key, value) in obj {
                match value {
                    serde_json::Value::Object(_) => {
                        result.insert(key.clone(), build_sensitive_values(Some(value)));
                    }
                    serde_json::Value::Array(arr) => {
                        let inner: Vec<serde_json::Value> = arr
                            .iter()
                            .map(|v| match v {
                                serde_json::Value::Object(_) => build_sensitive_values(Some(v)),
                                _ => serde_json::json!(false),
                            })
                            .collect();
                        result.insert(key.clone(), serde_json::Value::Array(inner));
                    }
                    _ => {} // scalar values not included in sensitive_values
                }
            }
            serde_json::Value::Object(result)
        }
        _ => serde_json::json!({}),
    }
}

/// Print a list of resources from state.
pub fn print_resource_list(resources: &[ResourceState]) {
    if resources.is_empty() {
        println!("{}", "No resources in state.".dimmed());
        return;
    }

    println!();
    println!("{}", "Resources".bold().cyan());
    println!("{}", "─".repeat(80));
    println!(
        "  {:<35} {:<20} {:<12} {}",
        "ADDRESS".bold(),
        "TYPE".bold(),
        "STATUS".bold(),
        "PROVIDER".bold()
    );
    println!("{}", "─".repeat(80));

    for resource in resources {
        let status_colored = match resource.status.as_str() {
            "created" => resource.status.green().to_string(),
            "failed" => resource.status.red().to_string(),
            "tainted" => resource.status.yellow().to_string(),
            "deleted" => resource.status.dimmed().to_string(),
            "planned" => resource.status.blue().to_string(),
            _ => resource.status.clone(),
        };

        let provider = crate::state::models::provider_instance(&resource.provider_source);
        // A child module's own configuration (`module.a.provider["…/aws"]`) too.
        let (source, alias) = crate::provider::manager::split_instance(&provider);
        let name = source.split('/').next_back().unwrap_or(source);
        let provider_short = match alias {
            Some(a) => format!("{name}.{a}"),
            None => name.to_string(),
        };

        println!(
            "  {:<35} {:<20} {:<12} {}",
            resource.address,
            resource.resource_type,
            status_colored,
            provider_short.dimmed()
        );
    }

    println!();
    println!("  {} resource(s) total.", resources.len());
    println!();
}

/// Print detailed resource state.
pub fn print_resource_detail(resource: &ResourceState) {
    println!();
    println!("{} {}", "Resource:".bold().cyan(), resource.address.bold());
    println!("{}", "─".repeat(60));
    println!("  {:<18} {}", "Type:".bold(), resource.resource_type);
    println!("  {:<18} {}", "Name:".bold(), resource.resource_name);
    println!("  {:<18} {}", "Provider:".bold(), resource.provider_source);
    println!("  {:<18} {}", "Mode:".bold(), resource.resource_mode);

    let status_colored = match resource.status.as_str() {
        "created" => resource.status.green().to_string(),
        "failed" => resource.status.red().to_string(),
        "tainted" => resource.status.yellow().to_string(),
        _ => resource.status.clone(),
    };
    println!("  {:<18} {}", "Status:".bold(), status_colored);

    if !resource.module_path.is_empty() {
        println!("  {:<18} {}", "Module:".bold(), resource.module_path);
    }

    if let Some(ref idx) = resource.index_key {
        println!("  {:<18} {}", "Index:".bold(), idx);
    }

    println!(
        "  {:<18} {}",
        "Schema Version:".bold(),
        resource
            .schema_version
            .map_or("unknown".to_string(), |v| v.to_string())
    );
    println!("  {:<18} {}", "Created:".bold(), resource.created_at);
    println!("  {:<18} {}", "Updated:".bold(), resource.updated_at);

    // Print attributes
    if resource.attributes_json != "{}" && !resource.attributes_json.is_empty() {
        println!();
        println!("  {}:", "Attributes".bold());

        if let Ok(mut attrs) = serde_json::from_str::<serde_json::Value>(&resource.attributes_json)
        {
            crate::cty::json::strip_wrappers(&mut attrs);
            let marker = serde_json::Value::from(MASKED);
            crate::cty::path::mask(&mut attrs, &resource.sensitive_attrs, &marker);
            if let Some(obj) = attrs.as_object() {
                let sensitive: std::collections::HashSet<&str> = resource
                    .sensitive_attrs
                    .iter()
                    .map(|s| s.as_str())
                    .collect();

                for (key, value) in obj {
                    let display_value = if sensitive.contains(key.as_str()) {
                        "(sensitive)".dimmed().to_string()
                    } else {
                        format_value(value, ' ')
                    };
                    println!("    {:<20} = {}", key, display_value);
                }
            }
        }
    }

    println!("{}", "─".repeat(60));
    println!();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A changed list of blocks shows which block attributes change, a masked one as
    /// "(sensitive value)", not `[...1 items] -> [...1 items]`.
    #[test]
    fn changed_block_lists_show_their_changed_attributes() {
        colored::control::set_override(false);
        let old = serde_json::json!([{"source": "d1", "key": MASKED, "mode": "rw"}]);
        let new = serde_json::json!([{"source": "d2", "key": MASKED, "mode": "rw"}]);
        let shown = format_change(&old, &new);
        assert!(shown.contains(r#"~ "source" = "d1" -> "d2""#), "{shown}");
        assert!(!shown.contains("mode") && !shown.contains("key"), "{shown}");
        let new = serde_json::json!([{"source": "d1", "key": MASKED_NEW, "mode": "rw"}]);
        let shown = format_change(&old, &new);
        assert!(
            shown.contains(r#"~ "key" = (sensitive value) -> (sensitive value)"#),
            "{shown}"
        );
    }
}
