use crate::executor::unknown::{contains_unknown, is_unknown};
use colored::Colorize;

use crate::executor::engine::{
    BlockShape, CheckResult, CheckStatus, PlanSummary, PlannedChange, ResourceAction,
};
use crate::state::models::ResourceState;

/// Stand for a masked part of a value being shown, unchanged or changed.
const MASKED: &str = "\u{1}(sensitive value)";
const MASKED_NEW: &str = "\u{2}(sensitive value)";

thread_local! {
    /// Where this module's `println!` writes while [`plan_text`] captures it.
    static CAPTURE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

// This module's `println!`: the crate's, or the capture of [`plan_text`].
macro_rules! println {
    () => {
        out(format_args!(""))
    };
    ($($arg:tt)*) => {
        out(format_args!($($arg)*))
    };
}

fn out(args: std::fmt::Arguments<'_>) {
    let captured = CAPTURE.with(|c| match &mut *c.borrow_mut() {
        Some(s) => {
            use std::fmt::Write;
            let _ = writeln!(s, "{args}");
            true
        }
        None => false,
    });
    if !captured {
        crate::stdout::print(args, true);
    }
}

/// What [`print_resource_plan`] prints for `plan` (tests).
#[doc(hidden)]
pub fn plan_text(plan: &PlanSummary) -> String {
    CAPTURE.with(|c| *c.borrow_mut() = Some(String::new()));
    print_resource_plan(plan, &[]);
    CAPTURE.with(|c| c.borrow_mut().take()).unwrap_or_default()
}

/// What `local-exec` prints instead of its command with `quiet = true` (OpenTofu 1.11.5).
pub const LOCAL_EXEC_QUIET: &str = "local-exec: Executing: Suppressed by quiet=true";
/// What replaces each line a provisioner prints (its `Executing` line too, and blank lines:
/// replace each raw line, before [`provision_output_lines`] drops blank ones) when its
/// configuration holds a sensitive value.
pub const OUTPUT_SUPPRESSED_SENSITIVE: &str =
    "(output suppressed due to sensitive value in config)";
/// [`OUTPUT_SUPPRESSED_SENSITIVE`] for an ephemeral value.
pub const OUTPUT_SUPPRESSED_EPHEMERAL: &str =
    "(output suppressed due to ephemeral value in config)";

/// `local-exec`'s line naming what it runs, Go's `%q` of the arguments as OpenTofu prints
/// it: `Executing: ["/bin/sh" "-c" "echo hi"]`.
pub fn local_exec_executing(argv: &[String]) -> String {
    let args: Vec<String> = argv.iter().map(|a| quote(a)).collect();
    format!("Executing: [{}]", args.join(" "))
}

/// `<address>: Provisioning with 'local-exec'...`, printed before a provisioner runs.
pub fn provision_start_line(address: &str, provisioner: &str) -> String {
    format!("{address}: Provisioning with '{provisioner}'...")
        .bold()
        .to_string()
}

/// The lines printed for a provisioner's `output` (its `Executing` line, or what the command
/// printed, already masked or suppressed), as OpenTofu prints them: `<address> (local-exec):
/// <line>` for each line not blank, without its trailing spaces.
pub fn provision_output_lines(address: &str, provisioner: &str, output: &str) -> Vec<String> {
    output_lines(output)
        .map(|l| format!("{address} ({provisioner}): {l}"))
        .collect()
}

/// The lines of a provisioner's output as OpenTofu splits them (at CR, LF or CRLF), without
/// trailing spaces, blank ones left out.
pub(crate) fn output_lines(output: &str) -> impl Iterator<Item = &str> {
    (output.split(['\n', '\r']).map(str::trim_end)).filter(|l| !l.is_empty())
}

/// A resource's `provisioners` in plan JSON's `configuration`, as `tofu show -json` writes
/// them: each one's type and its arguments' expressions (`expr`: how the configuration's
/// expressions are written); `None` without provisioners.
pub fn provisioners_json(
    provisioners: &[crate::config::types::ProvisionerConfig],
    expr: impl Fn(&crate::config::types::Expression) -> serde_json::Value,
) -> Option<serde_json::Value> {
    let all: Vec<serde_json::Value> = (provisioners.iter())
        .map(|p| {
            let expressions: serde_json::Map<String, serde_json::Value> = (p.config.iter())
                .map(|(k, e)| (k.clone(), expr(e)))
                .collect();
            let mut entry = serde_json::json!({ "type": p.provisioner_type });
            if !expressions.is_empty() {
                entry["expressions"] = expressions.into();
            }
            entry
        })
        .collect();
    (!all.is_empty()).then(|| all.into())
}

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
        // Null before and after (a deprecated null output is a create): nothing to show.
        .filter(|o| {
            let null = o.value_known && o.value.as_ref().is_none_or(|v| v.is_null());
            !(o.action == ResourceAction::Create && null)
        })
        .collect();
    outputs.sort_by(|a, b| a.name.cmp(&b.name));

    if plan.refresh_only {
        print_refresh_only(plan, &outputs);
        return;
    }
    if plan.changes.is_empty() && outputs.is_empty() && plan.deposed.is_empty() {
        println!("{}", "No changes. Infrastructure is up-to-date.".green());
        return;
    }

    // Check if there are any actionable changes (engine already filtered by target).
    // Data sources already read during the plan are not actions.
    let mut actionable: Vec<&PlannedChange> = plan
        .changes
        .iter()
        .filter(|c| {
            c.action != ResourceAction::NoOp || c.moved_from.is_some() || c.importing.is_some()
        })
        .filter(|c| !read_in_plan(c))
        .collect();
    actionable.sort_by_cached_key(|c| tofu_order(&c.address));
    // Deposed objects' destroys, each after its address's current object, as OpenTofu lists.
    for d in &plan.deposed {
        let at = (actionable.iter())
            .rposition(|c| c.address == d.address)
            .map_or(actionable.len(), |i| i + 1);
        actionable.insert(at, d);
    }
    // Whether a change does more than move (OpenTofu's `counts`): without one, there is no
    // legend, and output changes are said to be all the plan applies.
    let acts = actionable.iter().any(|c| c.action != ResourceAction::NoOp);

    if !actionable.is_empty() {
        if acts {
            println!("Oxid used the selected providers to generate the following execution plan.");
            println!("Resource actions are indicated with the following symbols:");
        }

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
            actionable.iter().any(|c| {
                c.action == ResourceAction::Replace
                    && c.create_before_destroy == cbd
                    && !c.forget_prior
            })
        };
        let has_reads = actionable.iter().any(|c| c.action == ResourceAction::Read);

        // In OpenTofu's order.
        if has_creates {
            println!("  {} create", "+".green().bold());
        }
        if has_updates {
            println!(
                "  {} update in-place (current -> planned)",
                "~".yellow().bold()
            );
        }
        if has_deletes {
            println!("  {} destroy", "-".red().bold());
        }
        if has_replaces(false) {
            println!(
                "{} destroy and then create replacement",
                "-/+".magenta().bold()
            );
        }
        if has_replaces(true) {
            println!(
                "{} create replacement and then destroy",
                "+/-".magenta().bold()
            );
        }
        if has_reads {
            println!(" {} read (data resources)", "<=".cyan().bold());
        }
        // OpenTofu 1.12's ForgetThenCreate (`lifecycle { destroy = false }`).
        if actionable.iter().any(|c| c.forget_prior) {
            println!(
                "{} forget and then create replacement",
                "./+".magenta().bold()
            );
        }
        if actionable
            .iter()
            .any(|c| c.action == ResourceAction::Forget)
        {
            println!("  . forget");
        }

        if acts {
            println!();
        }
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

    print_output_changes(plan, &outputs, acts);
}

/// The `Changes to Outputs` of a plan (`outputs`: those that change); `acts`: whether the
/// plan changes resources too (else it says the outputs are all it saves).
fn print_output_changes(
    plan: &PlanSummary,
    outputs: &[&crate::executor::engine::PlannedOutput],
    acts: bool,
) {
    if outputs.is_empty() {
        return;
    }
    println!("Changes to Outputs:");
    // Padded to every output's name, unchanged and null ones too, as OpenTofu pads them.
    let name_width = plan
        .outputs
        .iter()
        .map(|o| o.name.len())
        .max()
        .unwrap_or(10);
    for output in outputs {
        let (icon, color_fn): (&str, fn(&str) -> colored::ColoredString) = match output.action {
            ResourceAction::Update => ("~", |s: &str| s.yellow()),
            ResourceAction::Delete => ("-", |s: &str| s.red()),
            _ => ("+", |s: &str| s.green()),
        };
        let new = output.value.as_ref();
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
    if !acts {
        println!(
            "You can apply this plan to save these new output values to the Oxid state, \
             without changing any real infrastructure."
        );
        println!();
    }
}

/// A refresh-only plan as OpenTofu 1.11.5 shows it: the objects changed outside (its
/// `refreshed` changes, each prior object against the refreshed one) and the note, or that
/// nothing changed; it plans no action, so there is no `Plan:` line.
fn print_refresh_only(plan: &PlanSummary, outputs: &[&crate::executor::engine::PlannedOutput]) {
    let mut drift: Vec<PlannedChange> = (plan.changes.iter())
        .filter(|c| drifted(c))
        .map(drift_change)
        .collect();
    if drift.is_empty() && !outputs.is_empty() {
        print_output_changes(plan, outputs, false);
        return;
    }
    if drift.is_empty() {
        println!(
            "{}",
            "No changes. Your infrastructure still matches the configuration.".green()
        );
        println!();
        println!(
            "Oxid has checked that the real remote objects still match the result of your most \
             recent changes, and found no differences."
        );
        return;
    }
    drift.sort_by_cached_key(|c| tofu_order(&c.address));
    println!("{}", "Note: Objects have changed outside of Oxid".bold());
    println!();
    println!(
        "Oxid detected the following changes made outside of Oxid since the last \"oxid apply\" \
         which may have affected this plan:"
    );
    println!();
    for change in &drift {
        print_resource_change(change);
    }
    println!();
    println!(
        "This is a refresh-only plan, so Oxid will not take any actions to undo these. If you \
         were expecting these changes then you can apply this plan to record the updated values \
         in the Oxid state without changing any remote objects."
    );
    println!();
    print_output_changes(plan, outputs, false);
}

/// OpenTofu's order of resource instances (`AbsResourceInstance.Less`), in which it lists
/// changes: shorter module paths first, then by module call and key, data sources, then
/// ephemeral resources, then managed resources, then type, name and key (none, then numbers,
/// then strings).
pub(crate) fn tofu_order(address: &str) -> impl Ord {
    use crate::config::address::{Key, Mode};
    fn key(k: &Option<Key>) -> (u8, u64, String) {
        match k {
            None => (0, 0, String::new()),
            Some(Key::Int(i)) => (1, *i, String::new()),
            Some(Key::Str(s)) => (2, 0, s.clone()),
        }
    }
    match parse_instance(address) {
        Some((a, ephemeral)) => {
            let steps: Vec<_> = (a.module_instance().0.iter())
                .map(|(name, k)| (name.clone(), key(k)))
                .collect();
            let mode = match (ephemeral, a.mode) {
                (true, _) => 1,
                (false, Mode::Data) => 0,
                (false, Mode::Managed) => 2,
            };
            (0, steps.len(), steps, (mode, a.type_, a.name, key(&a.key)))
        }
        None => (
            1,
            0,
            Vec::new(),
            (2, address.to_string(), String::new(), key(&None)),
        ),
    }
}

/// A resource, data source or ephemeral resource instance address, parsed (an ephemeral one
/// as a data source's, with `true`).
fn parse_instance(address: &str) -> Option<(crate::config::address::Address, bool)> {
    use crate::config::address::{ephemeral_as_data, Address};
    match Address::parse(address) {
        Ok(a) => Some((a, false)),
        Err(_) => Some((Address::parse(&ephemeral_as_data(address)?).ok()?, true)),
    }
}

/// The header line under `# <address> ...` giving OpenTofu's reason for an action.
fn reason_line(change: &PlannedChange) -> Option<String> {
    use crate::config::address::{Address, Key};
    let a = Address::parse(&change.address).ok()?;
    let resource = match a.mode {
        crate::config::address::Mode::Data => format!("data.{}.{}", a.type_, a.name),
        crate::config::address::Mode::Managed => format!("{}.{}", a.type_, a.name),
    };
    let why = match change.action_reason.as_deref()? {
        "delete_because_no_resource_config" => format!("{resource} is not in configuration"),
        "delete_because_no_module" => format!("{} is not in configuration", a.module),
        "delete_because_no_move_target" => format!(
            "{} was moved to {}, which is not in configuration",
            change.moved_from.as_deref()?,
            change.address
        ),
        "delete_because_count_index" => {
            format!("index {} is out of range for count", a.key?)
        }
        "delete_because_each_key" => format!("key {} is not in for_each map", a.key?),
        "delete_because_wrong_repetition" => match a.key {
            None => "resource uses count or for_each".to_string(),
            Some(Key::Int(_)) => "resource does not use count".to_string(),
            Some(Key::Str(_)) => "resource does not use for_each".to_string(),
        },
        "delete_because_enabled_false" => return Some("(because enabled is false)".into()),
        "read_because_config_unknown" => {
            return Some("(config refers to values not yet known)".into())
        }
        "read_because_check_nested" => {
            return Some("(config will be reloaded to verify a check block)".into())
        }
        "forgot_because_lifecycle_destroy_in_config" => {
            return Some("(because lifecycle.destroy = false is set in the configuration)".into())
        }
        "forgot_because_lifecycle_destroy_in_state" => {
            return Some(
                "(because lifecycle.destroy = false was configured before this resource was removed from the configuration)"
                    .into(),
            )
        }
        "read_because_dependency_pending" => {
            return Some("(depends on a resource or a module with changes pending)".into())
        }
        _ => return None,
    };
    Some(format!("(because {why})"))
}

/// Attributes OpenTofu shows even when unchanged.
fn important(name: &str) -> bool {
    matches!(name, "id" | "name" | "tags")
}

/// Print a single resource change with its attributes, as OpenTofu shows it.
fn print_resource_change(change: &PlannedChange) {
    let action_desc = match (&change.action, change.action_reason.as_deref()) {
        // Drift a refresh-only plan found (shown as a delete or an update).
        _ if change.refreshed => match change.refreshed_gone {
            true => "has been deleted".into(),
            false => "has changed".into(),
        },
        (ResourceAction::NoOp, _) => match (&change.moved_from, &change.importing) {
            (Some(from), _) => format!("{from} has moved to {}", change.address),
            (None, Some(_)) => format!("{} will be imported", change.address),
            (None, None) => return,
        },
        (ResourceAction::Create, _) => "will be created".into(),
        (ResourceAction::Update, _) => "will be updated in-place".into(),
        (ResourceAction::Delete, _) if change.deposed.is_some() => format!(
            "(deposed object {}) will be destroyed",
            change
                .deposed
                .as_ref()
                .map(|d| d.key.as_str())
                .unwrap_or_default()
        ),
        (ResourceAction::Delete, _) => "will be destroyed".into(),
        (ResourceAction::Replace, Some("replace_by_triggers")) => {
            "will be replaced due to changes in replace_triggered_by".into()
        }
        (ResourceAction::Replace, Some("replace_because_tainted")) => {
            "is tainted, so it must be replaced".into()
        }
        (ResourceAction::Replace, Some("replace_by_request")) => {
            "will be replaced, as requested".into()
        }
        (ResourceAction::Replace, _) => "must be replaced".into(),
        (ResourceAction::Read, _) => "will be read during apply".into(),
        (ResourceAction::Forget, _) => {
            "will be removed from the state but will not be destroyed".into()
        }
    };
    // As OpenTofu 1.12 shows a ForgetThenCreate.
    let action_desc = match change.forget_prior {
        true => format!(
            "{action_desc} - older instance will not be destroyed (lifecycle.destroy = false)"
        ),
        false => action_desc,
    };
    let (icon, color_fn): (&str, fn(&str) -> colored::ColoredString) = match change.action {
        ResourceAction::Create => ("+", |s: &str| s.green()),
        ResourceAction::Update => ("~", |s: &str| s.yellow()),
        ResourceAction::Delete => ("-", |s: &str| s.red()),
        ResourceAction::Replace if change.forget_prior => ("./+", |s: &str| s.magenta()),
        ResourceAction::Replace if change.create_before_destroy => ("+/-", |s: &str| s.magenta()),
        ResourceAction::Replace => ("-/+", |s: &str| s.magenta()),
        ResourceAction::Read => ("<=", |s: &str| s.cyan()),
        ResourceAction::Forget => (".", |s: &str| s.normal()),
        ResourceAction::NoOp => ("", |s: &str| s.normal()),
    };
    // Attributes holding a dynamic value (written with its type) show their maps and objects
    // as objects (unquoted keys), as OpenTofu shows a dynamic value.
    let states = [
        &change.prior_state,
        &change.planned_state,
        &change.user_config,
    ];
    let objects: std::collections::HashSet<String> = (states.into_iter().flatten())
        .filter_map(|s| s.as_object())
        .flat_map(|m| m.iter())
        .filter(|(_, v)| crate::cty::json::is_wrapped(v))
        .map(|(k, _)| k.clone())
        .collect();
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

    match change.action {
        // A move alone: the header names both addresses.
        ResourceAction::NoOp => println!("  {} {}", "#".dimmed(), action_desc.bold()),
        _ => println!(
            "  {} {} {}",
            "#".dimmed(),
            change.address.bold(),
            action_desc.dimmed()
        ),
    }
    // A forget shows only `lifecycle { destroy = false }` as its reason, as OpenTofu 1.12.
    let forgot = |r: &str| r.starts_with("forgot_because_");
    let shown_reason = change.action != ResourceAction::Forget
        || change.action_reason.as_deref().is_some_and(forgot);
    if let Some(why) = reason_line(change).filter(|_| shown_reason) {
        println!("  {} {}", "#".dimmed(), why.dimmed());
    }
    if let Some(from) = change
        .moved_from
        .as_ref()
        .filter(|_| change.action != ResourceAction::NoOp)
    {
        println!(
            "  {} {}",
            "#".dimmed(),
            format!("(moved from {from})").dimmed()
        );
    }
    // As OpenTofu 1.11.5: the id as given, unquoted inside (a no-op import says so above).
    if let Some(i) = (change.importing.as_ref())
        .filter(|_| change.action != ResourceAction::NoOp || change.moved_from.is_some())
    {
        let line = format!("(imported from \"{}\")", i.id);
        println!("  {} {}", "#".dimmed(), line.dimmed());
    }
    if change.importing.is_some() && change.action == ResourceAction::Replace {
        let line = "Warning: this will destroy the imported resource";
        println!("  {} {}", "#".dimmed(), line.yellow());
    }

    // Block: `+ resource "aws_vpc" "main" {`, the type and name without module or key.
    let parsed = crate::config::address::Address::parse(&change.address).ok();
    let (block_type, res_type, res_name) = match parsed {
        Some(ref a) => {
            let block = match a.mode {
                crate::config::address::Mode::Data => "data",
                crate::config::address::Mode::Managed => "resource",
            };
            (block, a.type_.as_str(), a.name.as_str())
        }
        None => (
            "resource",
            change.resource_type.as_str(),
            change.address.as_str(),
        ),
    };
    let header = format!("{icon:>3} {block_type} \"{res_type}\" \"{res_name}\" {{");
    println!("{}", color_fn(&header));
    let body = attribute_lines(change, &objects);
    match change.action {
        // As OpenTofu 1.11.5 prints a forgotten object: four columns to the left.
        ResourceAction::Forget => {
            for line in body.iter().flat_map(|l| l.lines()) {
                println!("{}", color_fn(line.strip_prefix("    ").unwrap_or(line)));
            }
            println!("{}", color_fn("}"));
        }
        _ => {
            for line in body {
                println!("{}", color_fn(&line));
            }
            println!("{}", color_fn("    }"));
        }
    }
    println!();
}

/// The attribute lines of a change's block (each may span lines), as OpenTofu shows them:
/// sorted by name, null ones left out; an update or a move shows what changes, its unchanged
/// `id`, `name` and `tags`, and how many other attributes it hides.
// shortcut: an update or replacement shows nested blocks as attributes holding a list of
// objects (`change.blocks` shapes only creates, reads and deletes), every object's keys are
// quoted as map keys, and hidden blocks count as attributes; diff the blocks with
// `change.blocks` to show them as OpenTofu does.
fn attribute_lines(
    change: &PlannedChange,
    objects: &std::collections::HashSet<String>,
) -> Vec<String> {
    use serde_json::Value as Json;
    let empty = serde_json::Map::new();
    fn object<'a>(
        s: &'a Option<Json>,
        empty: &'a serde_json::Map<String, Json>,
    ) -> &'a serde_json::Map<String, Json> {
        s.as_ref().and_then(|v| v.as_object()).unwrap_or(empty)
    }
    let object = |s| object(s, &empty);
    let (prior, planned) = (object(&change.prior_state), object(&change.planned_state));
    let after = match (&change.action, &change.planned_state) {
        // Read during apply: what its configuration gives.
        (ResourceAction::Read, None) => object(&change.user_config),
        _ => planned,
    };
    let masked = |k: &str| change.sensitive_attrs.iter().any(|s| s == k);
    let forces = |k: &str| {
        change.action == ResourceAction::Replace
            // A tainted object is replaced whatever changes, as OpenTofu shows it.
            && change.action_reason.as_deref() != Some("replace_because_tainted")
            // OpenTofu 1.11.5 marks no dynamic value (`terraform_data`'s `triggers_replace`).
            && !objects.contains(k)
            // A nested path marks its top-level attribute, the one shown here.
            && (change.requires_replace.iter()).any(|p| crate::cty::path::path_steps(p).0 == k)
    };
    let null = Json::Null;
    let maps = |k: &str| !objects.contains(k);
    // An unchanged attribute with marks in an update may be what changes (its marks only):
    // shown, where OpenTofu also prints a warning about the marks.
    let marks_change = |k: &str| {
        change.action == ResourceAction::Update
            && (change.sensitive_attrs.iter().chain(&change.new_sensitive))
                .any(|p| crate::cty::path::path_steps(p).0 == k)
    };
    // An import shows the whole object, unchanged attributes too, as OpenTofu 1.11.5 does
    // (one that only moves too says it moved instead).
    let whole = change.importing.is_some()
        && (change.action != ResourceAction::NoOp || change.moved_from.is_none());
    // (sign, name, value) of each attribute shown.
    let mut lines: Vec<(char, &str, String)> = Vec::new();
    let mut hidden = 0;
    // With the schema's nested blocks (`change.blocks`), a created, read or deleted object
    // shows them as blocks after its attributes, as OpenTofu does; its attributes then leave
    // out empty strings, as OpenTofu's renderer does (legacy SDK nulls).
    let shaped = !change.blocks.is_empty()
        && matches!(
            change.action,
            ResourceAction::Create | ResourceAction::Read | ResourceAction::Delete
        );
    let is_block = |k: &str| shaped && change.blocks.contains_key(k) && !masked(k);
    // OpenTofu takes an empty string for null (the legacy SDK's unset strings), but in a
    // forgotten object.
    let blank = |v: &Json| v.is_null() || (v == "" && change.action != ResourceAction::Forget);
    let shown_attr = |k: &str, v: &Json| !blank(v) && !is_block(k);
    match change.action {
        ResourceAction::Create | ResourceAction::Read => {
            for (k, v) in after.iter().filter(|(k, v)| shown_attr(k, v)) {
                let v = match masked(k) {
                    true => "(sensitive value)".to_string(),
                    false => render_as(v, '+', 1, maps(k)),
                };
                lines.push(('+', k, v));
            }
        }
        ResourceAction::Delete | ResourceAction::Forget => {
            let (sign, end) = match change.action {
                ResourceAction::Delete => ('-', " -> null"),
                _ => (' ', ""),
            };
            for (k, v) in prior.iter().filter(|(k, v)| shown_attr(k, v)) {
                let v = match masked(k) {
                    true => "(sensitive value)".to_string(),
                    false => render_as(v, sign, 1, maps(k)),
                };
                lines.push((sign, k, format!("{v}{end}")));
            }
        }
        ResourceAction::Update | ResourceAction::Replace | ResourceAction::NoOp => {
            let mut keys: Vec<&String> = prior.keys().chain(planned.keys()).collect();
            keys.sort();
            keys.dedup();
            for k in keys {
                let (old, new) = (
                    prior.get(k).unwrap_or(&null),
                    planned.get(k).unwrap_or(&null),
                );
                if blank(old) && blank(new) {
                    continue;
                }
                let (sign, v) = match (old == new, masked(k)) {
                    (true, _) if !whole && !important(k) && !marks_change(k) => {
                        hidden += 1;
                        continue;
                    }
                    (true, true) => (' ', "(sensitive value)".to_string()),
                    (true, false) => (' ', render_as(new, ' ', 1, maps(k))),
                    (false, true) => ('~', "(sensitive value)".to_string()),
                    _ if blank(old) => ('+', render_as(new, '+', 1, maps(k))),
                    _ if blank(new) => {
                        ('-', format!("{} -> null", render_as(old, '-', 1, maps(k))))
                    }
                    _ => ('~', diff_as(old, new, 1, maps(k))),
                };
                lines.push((sign, k, v));
            }
        }
    }
    // Write-only attributes (always null) show when the object changes, as OpenTofu shows them.
    let wo = "(write-only attribute)";
    let write_only = match change.action {
        ResourceAction::Create => Some(('+', wo.to_string())),
        ResourceAction::Delete => Some(('-', format!("{wo} -> null"))),
        ResourceAction::Update | ResourceAction::Replace
            if lines.iter().any(|(sign, _, _)| *sign != ' ') =>
        {
            Some(('~', wo.to_string()))
        }
        _ => None,
    };
    // One that forces the replacement shows whatever else changes (OpenTofu makes it an update).
    let forced = (change.write_only.iter()).filter(|k| write_only.is_none() && forces(k));
    let forced: Vec<&String> = forced.collect();
    if let Some((sign, v)) = &write_only {
        for k in &change.write_only {
            lines.push((*sign, k, v.clone()));
        }
    }
    for k in &forced {
        lines.push(('~', k, wo.to_string()));
    }
    if write_only.is_some() || !forced.is_empty() {
        lines.sort_by(|a, b| a.1.cmp(b.1));
    }
    // Padded to every non-null attribute's width, hidden ones too, as OpenTofu pads them.
    let width = (prior.iter().chain(after.iter()))
        .filter(|(k, v)| !blank(v) && !is_block(k))
        .map(|(k, _)| k.chars().count())
        .chain(
            (write_only.iter()).flat_map(|_| change.write_only.iter().map(|k| k.chars().count())),
        )
        .chain(forced.iter().map(|k| k.chars().count()))
        .max()
        .unwrap_or(0);
    let mut out: Vec<String> = lines
        .into_iter()
        .map(|(sign, k, v)| {
            let mut v = v;
            if forces(k) {
                // After the first line: `= { # forces replacement`. A value becoming unknown
                // marks its old value too, as OpenTofu 1.11.5 shows it (`time_static.rfc3339`).
                let unknown = " -> (known after apply)";
                let (old, end) = match v.strip_suffix(unknown) {
                    Some(old) => (old.to_string(), format!("{unknown} # forces replacement")),
                    None => (v, String::new()),
                };
                v = old;
                let at = v.find('\n').unwrap_or(v.len());
                v.insert_str(at, " # forces replacement");
                v.push_str(&end);
            }
            format!("      {sign} {k:<width$} = {v}")
        })
        .collect();
    match hidden {
        0 => {}
        1 => out.push("        # (1 unchanged attribute hidden)".into()),
        n => out.push(format!("        # ({n} unchanged attributes hidden)")),
    }
    if shaped {
        let (sign, value) = match change.action {
            ResourceAction::Delete => ('-', prior),
            _ => ('+', after),
        };
        let blocks = change.blocks.iter().filter(|(k, _)| !masked(k));
        block_groups(blocks, value, sign, 1, !out.is_empty(), &mut out);
    }
    out
}

/// The nested blocks `shapes` (name to its nesting and nested blocks) of the block `value`,
/// at `depth` (1: a resource's), as OpenTofu shows a created (`+`) or deleted (`-`) one: by
/// name, a blank line before each group when the block shows attributes, `name {` (a map
/// block's `name "key" {`), its attributes padded, empty strings and nulls left out, its own
/// blocks, `}`; a block not known yet `name (known after apply)`; none for an empty list or a
/// null block.
fn block_groups<'a>(
    shapes: impl Iterator<Item = (&'a String, &'a BlockShape)>,
    value: &serde_json::Map<String, serde_json::Value>,
    sign: char,
    depth: usize,
    has_attributes: bool,
    out: &mut Vec<String>,
) {
    use serde_json::Value as Json;
    let pad = " ".repeat(4 * depth + 2);
    for (name, shape) in shapes {
        let Some(v) = value.get(name).filter(|v| !v.is_null()) else {
            continue;
        };
        let mut group = Vec::new();
        if is_unknown(v) {
            group.push(format!("{pad}{sign} {name} (known after apply)"));
        } else {
            let items: Vec<(String, &Json)> = match (shape.nesting, v) {
                (4, Json::Object(m)) => m
                    .iter()
                    .map(|(k, b)| (format!(" {}", quote(k)), b))
                    .collect(),
                (2 | 3, Json::Array(a)) => a.iter().map(|b| (String::new(), b)).collect(),
                (_, b @ Json::Object(_)) => vec![(String::new(), b)],
                _ => vec![],
            };
            for (key, b) in items {
                if is_unknown(b) {
                    group.push(format!("{pad}{sign} {name}{key} (known after apply)"));
                    continue;
                }
                let Some(body) = b.as_object() else { continue };
                let inner = block_body(shape, body, sign, depth + 1);
                // Nothing to show inside, not even an empty list of blocks: `name {}`.
                let bare = (shape.blocks.keys()).all(|k| body.get(k).is_none_or(|v| v.is_null()));
                if inner.is_empty() && bare {
                    group.push(format!("{pad}{sign} {name}{key} {{}}"));
                    continue;
                }
                group.push(format!("{pad}{sign} {name}{key} {{"));
                group.extend(inner);
                group.push(format!("{}}}", " ".repeat(4 * depth + 4)));
            }
        }
        if !group.is_empty() {
            if has_attributes {
                out.push(String::new());
            }
            out.extend(group);
        }
    }
}

/// The lines inside a block `body` of `shape` at `depth`: its attributes, then its blocks.
fn block_body(
    shape: &BlockShape,
    body: &serde_json::Map<String, serde_json::Value>,
    sign: char,
    depth: usize,
) -> Vec<String> {
    let end = if sign == '-' { " -> null" } else { "" };
    let attrs: Vec<(&String, &serde_json::Value)> = (body.iter())
        .filter(|(k, v)| !shape.blocks.contains_key(*k) && !v.is_null() && *v != "")
        .collect();
    let width = attrs
        .iter()
        .map(|(k, _)| key(k).chars().count())
        .max()
        .unwrap_or(0);
    let pad = " ".repeat(4 * depth + 2);
    let mut out: Vec<String> = (attrs.iter())
        .map(|(k, v)| {
            let v = render_as(v, sign, depth, true);
            format!("{pad}{sign} {:<width$} = {v}{end}", key(k))
        })
        .collect();
    let has_attributes = !out.is_empty();
    block_groups(
        shape.blocks.iter(),
        body,
        sign,
        depth,
        has_attributes,
        &mut out,
    );
    out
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

/// A string quoted as OpenTofu shows it: Go's `strconv.Quote` (`"say \"hi\""`, `"a\x01"`).
fn quote(s: &str) -> String {
    crate::cty::set::go_quote(s)
}

/// The object or list a string holds as JSON, which OpenTofu shows as `jsonencode(...)`.
fn json_text(v: &serde_json::Value) -> Option<serde_json::Value> {
    let parsed: serde_json::Value = serde_json::from_str(v.as_str()?).ok()?;
    (parsed.is_object() || parsed.is_array()).then_some(parsed)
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
    render_as(v, sign, depth, false)
}

/// [`render`]; `maps`: objects are maps, whose keys are quoted (a resource's attributes).
fn render_as(v: &serde_json::Value, sign: char, depth: usize, maps: bool) -> String {
    use serde_json::Value as Json;
    if is_unknown(v) {
        return "(known after apply)".to_string();
    }
    let key = |k: &str| if maps { quote(k) } else { key(k) };
    let (inner, close) = indents(depth);
    if let Some(j) = json_text(v) {
        let empty = j.as_object().is_some_and(|m| m.is_empty())
            || j.as_array().is_some_and(|a| a.is_empty());
        let j = render_as(&j, sign, depth + 1, false);
        return match empty {
            true => format!("jsonencode({j})"),
            false => format!("jsonencode(\n{inner}  {j}\n{close})"),
        };
    }
    match v {
        Json::String(s) if s == MASKED || s == MASKED_NEW => "(sensitive value)".to_string(),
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
                .map(|v| format!("{inner}{sign} {},\n", render_as(v, sign, depth + 1, maps)))
                .collect();
            format!("[\n{items}{close}]")
        }
        Json::Object(m) if !m.is_empty() => {
            let width = m.keys().map(|k| key(k).chars().count()).max().unwrap_or(0);
            let items: String = m
                .iter()
                .map(|(k, v)| {
                    let v = render_as(v, sign, depth + 1, maps);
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
    diff_as(old, new, depth, false)
}

/// [`diff`]; `maps` as for [`render_as`].
fn diff_as(old: &serde_json::Value, new: &serde_json::Value, depth: usize, maps: bool) -> String {
    use serde_json::Value as Json;
    let masked = |v: &Json| v.as_str().is_some_and(|s| s == MASKED || s == MASKED_NEW);
    if masked(old) || masked(new) {
        return "(sensitive value)".to_string();
    }
    let render = |v: &Json, sign: char, depth: usize| render_as(v, sign, depth, maps);
    let diff = |a: &Json, b: &Json, depth: usize| diff_as(a, b, depth, maps);
    let key = |k: &str| if maps { quote(k) } else { key(k) };
    let (inner, close) = indents(depth);
    if let (Some(a), Some(b)) = (json_text(old), json_text(new)) {
        if a != b {
            let d = diff_as(&a, &b, depth + 1, false);
            return format!("jsonencode(\n{inner}~ {d}\n{close})");
        }
    }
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
                    // An object's `id`, `name` and `tags` are shown unchanged, at any depth
                    // (OpenTofu 1.11.5); a map's elements are not.
                    // shortcut: nested blocks come here as maps, so theirs stay hidden; tell
                    // blocks from maps (`change.blocks`) to show them as OpenTofu does.
                    (Some(a), Some(b)) if a == b && important(k) && !maps => {
                        lines.push((' ', key(k), render(a, ' ', depth + 1)))
                    }
                    (Some(a), Some(b)) if a == b => {}
                    (Some(a), Some(b)) => lines.push(('~', key(k), diff(a, b, depth + 1))),
                    (None, Some(b)) => lines.push(('+', key(k), render(b, '+', depth + 1))),
                    (Some(Json::Null), None) => lines.push(('-', key(k), "null".to_string())),
                    // An output's object loses the attribute; a map's element becomes null.
                    (Some(a), None) => {
                        let a = render(a, '-', depth + 1);
                        let end = if maps { " -> null" } else { "" };
                        lines.push(('-', key(k), format!("{a}{end}")));
                    }
                    (None, None) => {}
                }
            }
            // Padded to every key's width, hidden ones too, as OpenTofu pads them.
            let width = keys
                .iter()
                .map(|k| key(k).chars().count())
                .max()
                .unwrap_or(0);
            let shown: String = lines
                .iter()
                .map(|(s, k, v)| format!("{inner}{s} {k:<width$} = {v}\n"))
                .collect();
            let what = if maps { "element" } else { "attribute" };
            let hidden = hidden(keys.len() - lines.len(), what);
            format!("{{\n{shown}{hidden}{close}}}")
        }
        (Json::Array(o), Json::Array(n)) => {
            // A removed object followed by an added one changes in place (lists do not, as in
            // OpenTofu).
            let mut ops: Vec<(char, &Json, Option<&Json>)> = Vec::new();
            for (s, v) in edits(o, n) {
                let same_kind = |p: &Json| p.is_object() && v.is_object();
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
        // An unknown side is no text to diff line by line: `<<-EOT ... EOT -> (known after
        // apply)`, as OpenTofu shows it (never the sentinel).
        (Json::String(a), Json::String(b))
            if (a.contains('\n') || b.contains('\n')) && !is_unknown(old) && !is_unknown(new) =>
        {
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

/// `after_unknown` of a planned object, as OpenTofu writes it: `true` for an unknown value,
/// the same structure for a collection (known primitives left out of objects and maps,
/// `false` in lists), `{}` for none.
fn build_after_unknown(planned: Option<&serde_json::Value>) -> serde_json::Value {
    use serde_json::Value as Json;
    let nested = |v: &Json| is_unknown(v) || v.is_object() || v.is_array();
    match planned {
        Some(v) if is_unknown(v) => Json::Bool(true),
        Some(Json::Object(map)) => Json::Object(
            map.iter()
                .filter(|(_, v)| nested(v))
                .map(|(k, v)| (k.clone(), build_after_unknown(Some(v))))
                .collect(),
        ),
        Some(Json::Array(items)) => Json::Array(
            items
                .iter()
                .map(|v| match nested(v) {
                    true => build_after_unknown(Some(v)),
                    false => Json::Bool(false),
                })
                .collect(),
        ),
        _ => serde_json::json!({}),
    }
}

/// The module address, mode, type and name of a resource instance address, as plan JSON
/// writes them (`module.a[0]`, `managed`, `aws_vpc`, `main`).
fn address_parts(address: &str) -> (String, &'static str, String, String) {
    use crate::config::address::Mode;
    match parse_instance(address) {
        Some((a, ephemeral)) => {
            let mode = match (ephemeral, a.mode) {
                (true, _) => "ephemeral",
                (false, Mode::Data) => "data",
                (false, Mode::Managed) => "managed",
            };
            (a.module, mode, a.type_, a.name)
        }
        None => (String::new(), "managed", address.to_string(), String::new()),
    }
}

/// Normalize provider source to full registry path, in lower case as OpenTofu writes it.
/// e.g. "Azure/azapi" → "registry.terraform.io/azure/azapi"
fn normalize_provider_name(source: &str) -> String {
    crate::executor::engine::provider_fqn(crate::provider::manager::split_instance(source).0)
}

/// `v` without its unknown parts, as OpenTofu writes planned values (`omitUnknowns`): an
/// unknown attribute or map element is left out, an unknown list element is null.
fn omit_unknowns(v: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value as Json;
    match v {
        v if is_unknown(v) => Json::Null,
        Json::Object(m) => Json::Object(
            m.iter()
                .filter(|(_, v)| !is_unknown(v))
                .map(|(k, v)| (k.clone(), omit_unknowns(v)))
                .collect(),
        ),
        Json::Array(a) => Json::Array(a.iter().map(omit_unknowns).collect()),
        v => v.clone(),
    }
}

/// `after_unknown` of a value: `false` when wholly known, `true` when wholly unknown, else
/// the structure of its unknown parts.
fn after_unknown(v: Option<&serde_json::Value>) -> serde_json::Value {
    match v {
        Some(v) if contains_unknown(v) => build_after_unknown(Some(v)),
        _ => serde_json::json!(false),
    }
}

/// A resource instance in plan JSON's `planned_values` or `prior_state` (`values: None`: a
/// forgotten one, which OpenTofu lists without values).
fn resource_json(c: &PlannedChange, values: Option<&serde_json::Value>) -> serde_json::Value {
    let object = resource_object(
        &c.address,
        &c.provider_source,
        c.index.clone(),
        c.schema_version.unwrap_or(0).into(),
        false,
        values,
        &c.sensitive_attrs,
    );
    serde_json::to_value(object).unwrap_or_default()
}

/// A resource instance as OpenTofu's plan and state JSON write one, from its oxid `values`
/// (with type wrappers) and the sensitive `marks` of its attributes: the one builder of
/// [`ResourceObject`]s.
pub fn resource_object(
    address: &str,
    provider_source: &str,
    index: Option<serde_json::Value>,
    schema_version: i64,
    tainted: bool,
    values: Option<&serde_json::Value>,
    marks: &[String],
) -> crate::cli_json::ResourceObject {
    let (_, mode, resource_type, name) = address_parts(address);
    crate::cli_json::ResourceObject {
        address: address.to_string(),
        mode: mode.to_string(),
        resource_type,
        name,
        index,
        provider_name: normalize_provider_name(provider_source),
        schema_version,
        tainted,
        sensitive_values: sensitive_values_of(values, marks),
        // None known yet: no `values`, as OpenTofu writes it.
        values: values
            .map(|v| omit_unknowns(&plain(v)))
            .filter(|v| v.as_object().is_none_or(|m| !m.is_empty())),
        depends_on: Vec::new(),
    }
}

/// The `root_module` of state JSON (`show -json` without a plan): the resources, in the order
/// given, nested by module instance as plan JSON's `prior_state` nests them.
pub fn state_root_module(resources: Vec<crate::cli_json::ResourceObject>) -> serde_json::Value {
    module_tree(
        resources
            .into_iter()
            .map(|r| {
                let module = address_parts(&r.address).0;
                (module, serde_json::to_value(r).unwrap_or_default())
            })
            .collect(),
    )
}

/// Resource objects (with the module address of each, in the order given) nested by module
/// instance as plan JSON writes a module: `resources`, and `child_modules` with their
/// `address`, every module between a resource and the root included.
fn module_tree(resources: Vec<(String, serde_json::Value)>) -> serde_json::Value {
    use std::collections::{BTreeMap, BTreeSet};
    let mut own: BTreeMap<String, Vec<serde_json::Value>> = BTreeMap::new();
    for (m, r) in resources {
        own.entry(m).or_default().push(r);
    }
    // Each module's children, every module between a resource and the root included; by
    // address text (`module.a[10]` before `module.a[2]`), as OpenTofu sorts them.
    let mut children: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in own.keys() {
        let mut steps = crate::config::address::ModuleInstance::parse(m).unwrap_or_default();
        let mut child = m.clone();
        while !steps.0.is_empty() {
            steps.0.pop();
            let parent = steps.to_string();
            let known = children.contains_key(&parent);
            if !children.entry(parent.clone()).or_default().insert(child) || known {
                break;
            }
            child = parent;
        }
    }
    fn build(
        at: &str,
        own: &mut BTreeMap<String, Vec<serde_json::Value>>,
        children: &BTreeMap<String, BTreeSet<String>>,
    ) -> serde_json::Value {
        let mut out = serde_json::Map::new();
        if !at.is_empty() {
            out.insert("address".into(), at.into());
        }
        if let Some(rs) = own.remove(at) {
            out.insert("resources".into(), rs.into());
        }
        let kids: Vec<_> = (children.get(at).into_iter().flatten())
            .map(|m| build(m, own, children))
            .collect();
        if !kids.is_empty() {
            out.insert("child_modules".into(), kids.into());
        }
        out.into()
    }
    build("", &mut own, &children)
}

/// A read whose result the plan already has (read during the plan): part of the prior
/// state, not a change. A check block's scoped data source, read during the plan too, is
/// read again at apply: a change.
pub(crate) fn read_in_plan(c: &PlannedChange) -> bool {
    read_with_result(c) && c.action_reason.as_deref() != Some("read_because_check_nested")
}

/// A read with the result of a read during the plan, which plan JSON's prior state lists.
fn read_with_result(c: &PlannedChange) -> bool {
    c.action == ResourceAction::Read && c.planned_state.is_some()
}

/// A read during apply: what its configuration gives; else the planned object.
fn after_value(c: &PlannedChange) -> Option<serde_json::Value> {
    match (&c.action, &c.planned_state) {
        (ResourceAction::Read, None) => c.user_config.clone(),
        _ => c.planned_state.clone(),
    }
}

/// Whether a `refreshed` change is drift: its object is gone or differs from the stored one.
pub(crate) fn drifted(c: &PlannedChange) -> bool {
    c.refreshed && (c.refreshed_gone || c.prior_state != c.planned_state)
}

/// A refresh-only plan's `refreshed` change as the drift it shows: an update from the prior
/// object to the refreshed one, or a delete of an object gone.
fn drift_change(c: &PlannedChange) -> PlannedChange {
    PlannedChange {
        action: match c.refreshed_gone {
            true => ResourceAction::Delete,
            false => ResourceAction::Update,
        },
        planned_state: c.planned_state.clone().filter(|_| !c.refreshed_gone),
        action_reason: None,
        ..c.clone()
    }
}

/// A change in plan JSON's `resource_changes` (or `resource_drift`).
fn resource_change_json(c: &PlannedChange) -> serde_json::Value {
    use serde_json::json;
    let (module, mode, resource_type, name) = address_parts(&c.address);
    let actions = match c.action {
        ResourceAction::Replace if c.forget_prior => vec!["forget", "create"],
        ResourceAction::Replace if c.create_before_destroy => vec!["create", "delete"],
        _ => action_to_tf_actions(&c.action),
    };
    let typed_after = after_value(c);
    let after = typed_after.as_ref().map(plain);
    let mut entry = json!({
        "address": c.address,
        "mode": mode,
        "type": resource_type,
        "name": name,
        "provider_name": normalize_provider_name(&c.provider_source),
        "change": {
            "actions": actions,
            "before": c.prior_state.as_ref().map(plain),
            "after": after.as_ref().map(omit_unknowns),
            "after_unknown": match after.as_ref().is_some_and(contains_unknown) {
                true => build_after_unknown(after.as_ref()),
                false => json!({}),
            },
            "before_sensitive": marked_sensitive_values(c.prior_state.as_ref(), c),
            "after_sensitive": marked_sensitive_values(typed_after.as_ref(), c),
        }
    });
    if !module.is_empty() {
        entry["module_address"] = json!(module);
    }
    if let Some(ref idx) = c.index {
        entry["index"] = idx.clone();
    }
    if let Some(ref from) = c.moved_from {
        entry["previous_address"] = json!(from);
    }
    if let Some(ref why) = c.action_reason {
        entry["action_reason"] = json!(why);
    }
    if c.action == ResourceAction::Replace
        && !c.requires_replace.is_empty()
        && c.action_reason.as_deref() != Some("replace_because_tainted")
    {
        let paths: Vec<serde_json::Value> = (c.requires_replace.iter())
            .map(|p| {
                let (top, steps) = crate::cty::path::path_steps(p);
                let mut path = vec![json!(top)];
                path.extend(steps.unwrap_or_default());
                path.into()
            })
            .collect();
        entry["change"]["replace_paths"] = paths.into();
    }
    if let Some(ref i) = c.importing {
        entry["change"]["importing"] = json!({ "id": i.id });
    }
    if let Some(ref d) = c.deposed {
        entry["deposed"] = json!(d.key);
    }
    entry
}

/// An ephemeral resource instance in plan JSON: its address, mode, type, name, key and
/// provider, never its result.
fn ephemeral_json(e: &crate::executor::engine::PlannedEphemeral) -> serde_json::Value {
    let (_, mode, resource_type, name) = address_parts(&e.address);
    let mut entry = serde_json::json!({
        "address": e.address,
        "mode": mode,
        "type": resource_type,
        "name": name,
        "provider_name": normalize_provider_name(&e.provider_source),
    });
    if let Some(ref idx) = e.index {
        entry["index"] = idx.clone();
    }
    entry
}

/// Print the plan as JSON, as `tofu show -json <plan>` writes it.
pub fn print_plan_json(plan: &PlanSummary) {
    println!(
        "{}",
        serde_json::to_string_pretty(&plan_json(plan)).unwrap_or_default()
    );
}

/// The plan as JSON, as `tofu show -json <plan>` writes it.
pub fn plan_json(plan: &PlanSummary) -> serde_json::Value {
    use serde_json::json;
    // In OpenTofu's order of resource instances. Values keep oxid's type wrapper (dynamic
    // values) for their sensitive shapes; shown as Terraform shows them, without it (`plain`).
    let mut changes: Vec<PlannedChange> = plan.changes.clone();
    changes.sort_by_cached_key(|c| tofu_order(&c.address));
    let after = after_value;

    // A refresh-only plan lists no change, only what it found changed outside (`resource_drift`).
    // Ephemeral instances among the changes, opened and never with a value, as OpenTofu lists
    // them; the deposed objects last.
    let ephemerals = plan.ephemerals.iter().filter(|_| !plan.refresh_only);
    let mut resource_changes: Vec<serde_json::Value> = (changes.iter())
        .filter(|c| !read_in_plan(c) && !plan.refresh_only)
        .map(resource_change_json)
        .chain(ephemerals.clone().map(|e| {
            let mut entry = ephemeral_json(e);
            entry["change"] = json!({
                "actions": ["open"],
                "before": null,
                "after": null,
                "after_unknown": {},
                "before_sensitive": false,
                "after_sensitive": false,
            });
            let module = address_parts(&e.address).0;
            if !module.is_empty() {
                entry["module_address"] = json!(module);
            }
            entry
        }))
        .collect();
    resource_changes.sort_by_cached_key(|c| tofu_order(c["address"].as_str().unwrap_or_default()));
    resource_changes.extend(plan.deposed.iter().map(resource_change_json));
    // A refresh-only plan's drift; a plan's objects its refresh found deleted or changed.
    let resource_drift: Vec<serde_json::Value> = (changes.iter())
        .filter_map(|c| match &c.gone {
            _ if plan.refresh_only => drifted(c).then(|| drift_change(c)),
            Some(stored) => Some(PlannedChange {
                action: ResourceAction::Delete,
                prior_state: Some(stored.clone()),
                planned_state: None,
                action_reason: None,
                importing: None,
                ..c.clone()
            }),
            None => c.drifted.as_ref().map(|stored| PlannedChange {
                action: ResourceAction::Update,
                prior_state: Some(stored.clone()),
                planned_state: c.prior_state.clone(),
                action_reason: None,
                importing: None,
                ..c.clone()
            }),
        })
        .map(|c| resource_change_json(&c))
        .collect();

    // What the plan leaves in state (nothing for a refresh-only plan); forgotten objects
    // listed without values.
    let planned_resources: Vec<(String, serde_json::Value)> = changes
        .iter()
        .filter(|c| !read_in_plan(c) && c.action != ResourceAction::Delete && !plan.refresh_only)
        .map(|c| {
            let values = match c.action {
                ResourceAction::Forget => None,
                _ => after(c),
            };
            (
                address_parts(&c.address).0,
                resource_json(c, values.as_ref()),
            )
        })
        .chain(ephemerals.map(|e| {
            let mut entry = ephemeral_json(e);
            entry["schema_version"] = json!(0);
            entry["sensitive_values"] = json!(false);
            (address_parts(&e.address).0, entry)
        }))
        .collect();
    let mut planned_resources = planned_resources;
    // `planned_values` sorts by address text (`x[10]` before `x[2]`), as OpenTofu does.
    planned_resources.sort_by(|a, b| a.1["address"].as_str().cmp(&b.1["address"].as_str()));

    // Outputs: known values with their types.
    let mut planned_outputs = serde_json::Map::new();
    let mut prior_outputs = serde_json::Map::new();
    for output in plan
        .outputs
        .iter()
        .filter(|o| o.action != ResourceAction::Delete)
    {
        let mut planned = json!({ "sensitive": output.sensitive });
        if output.value_known {
            // A saved plan reads a null value back as none.
            planned["value"] = output.value.clone().unwrap_or_default();
            // A null output with no prior value is a no-op, and OpenTofu's plan keeps only the
            // "before" of a no-op output: a null of type `dynamic`.
            if output.action == ResourceAction::NoOp && planned["value"].is_null() {
                planned["type"] = json!("dynamic");
            } else if let Some(ref t) = output.value_type {
                planned["type"] = t.clone();
            }
        }
        planned_outputs.insert(output.name.clone(), planned);
    }
    // OpenTofu's prior state: the stored outputs, with the values the plan knows.
    for output in &plan.outputs {
        let known = output.value.as_ref().filter(|_| output.value_known);
        let (value, ty) = match (known, &output.prior) {
            (Some(v), _) => (v, output.value_type.clone()),
            (None, Some(p)) => (p, Some(crate::state::models::cty_type(p))),
            (None, None) => continue,
        };
        let mut entry = json!({ "sensitive": output.sensitive, "value": value });
        if let Some(t) = ty {
            entry["type"] = t;
        }
        prior_outputs.insert(output.name.clone(), entry);
    }
    let mut output_changes = serde_json::Map::new();
    for output in &plan.outputs {
        let mut change = json!({
            "actions": action_to_tf_actions(&output.action),
            "before": output.prior,
            "after_unknown": after_unknown(output.value.as_ref()),
            "before_sensitive": output.sensitive,
            "after_sensitive": output.sensitive,
        });
        match &output.value {
            Some(v) => change["after"] = omit_unknowns(v),
            // Wholly unknown: no `after`, as OpenTofu writes it.
            None if !output.value_known => change["after_unknown"] = json!(true),
            None => change["after"] = json!(null),
        }
        output_changes.insert(output.name.clone(), change);
    }

    let mut json = json!({
        "format_version": "1.2",
        "terraform_version": crate::config::loader::OPENTOFU_LANGUAGE_VERSION,
        "applyable": plan.has_changes()
            || plan.outputs.iter().any(|o| o.action != ResourceAction::NoOp),
        "complete": true,
        "errored": false,
        "planned_values": {
            "root_module": module_tree(planned_resources),
        },
    });
    // Empty sections are left out, as OpenTofu writes them.
    if !planned_outputs.is_empty() {
        json["planned_values"]["outputs"] = planned_outputs.into();
    }
    if !output_changes.is_empty() {
        json["output_changes"] = output_changes.into();
    }
    if !resource_changes.is_empty() {
        json["resource_changes"] = resource_changes.into();
    }
    if !plan.variables.is_empty() {
        json["variables"] = json!(plan.variables);
    }
    if let Some(ts) = plan.plan_timestamp {
        json["timestamp"] = json!(ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    // The state the plan was made from (refreshed, data sources read), as OpenTofu writes
    // it; none for an empty state.
    let prior: Vec<(String, serde_json::Value)> = changes
        .iter()
        .filter_map(|c| {
            let values = match read_with_result(c) {
                true => c.planned_state.as_ref(),
                // A refresh-only plan's state is the refreshed one, without the gone objects.
                false if plan.refresh_only && c.refreshed => match c.refreshed_gone {
                    true => None,
                    false => c.planned_state.as_ref(),
                },
                false => c.prior_state.as_ref(),
            }?;
            Some((address_parts(&c.address).0, resource_json(c, Some(values))))
        })
        .collect();
    if !prior.is_empty() || !prior_outputs.is_empty() {
        json["prior_state"] = json!({
            "format_version": "1.0",
            "terraform_version": crate::config::loader::OPENTOFU_LANGUAGE_VERSION,
            "values": { "root_module": module_tree(prior) },
        });
        if !prior_outputs.is_empty() {
            json["prior_state"]["values"]["outputs"] = prior_outputs.into();
        }
    }
    if !plan.configuration.is_null() {
        json["configuration"] = plan.configuration.clone();
    }
    if !resource_drift.is_empty() {
        json["resource_drift"] = resource_drift.into();
    }
    if !plan.checks.is_empty() {
        json["checks"] = checks_json(&plan.checks);
    }
    json
}

/// Plan JSON's `checks`, as OpenTofu 1.11.5 writes `check` blocks: one entry per block (its
/// address without instance keys), sorted by it, with each instance's status and failure
/// messages; a block fails when one instance does, else is unknown when one is.
fn checks_json(checks: &[CheckResult]) -> serde_json::Value {
    use serde_json::json;
    use std::collections::BTreeMap;
    let status = |s: CheckStatus| match s {
        CheckStatus::Pass => "pass",
        CheckStatus::Fail => "fail",
        CheckStatus::Unknown => "unknown",
    };
    // By block: its address and its instances with their statuses.
    let mut blocks: BTreeMap<String, (serde_json::Value, Vec<(serde_json::Value, CheckStatus)>)> =
        BTreeMap::new();
    for c in checks {
        let (module, name) = match c.address.rsplit_once(".check.") {
            Some((m, n)) => (m, n),
            None => ("", c.address.strip_prefix("check.").unwrap_or(&c.address)),
        };
        // The block's module: the instance's without keys.
        let config_module = match crate::config::address::ModuleInstance::parse(module) {
            Ok(m) => (m.0.iter().map(|(n, _)| format!("module.{n}")))
                .collect::<Vec<_>>()
                .join("."),
            Err(_) => module.to_string(),
        };
        let display = match config_module.as_str() {
            "" => format!("check.{name}"),
            m => format!("{m}.check.{name}"),
        };
        let mut address = json!({ "kind": "check", "name": name, "to_display": display });
        let mut instance = json!({ "to_display": c.address });
        if !module.is_empty() {
            address["module"] = json!(config_module);
            instance["module"] = json!(module);
        }
        let mut i = json!({ "address": instance, "status": status(c.status) });
        if !c.failures.is_empty() {
            let problems: Vec<_> = (c.failures.iter())
                .map(|m| json!({ "message": m }))
                .collect();
            i["problems"] = problems.into();
        }
        let block = blocks
            .entry(display)
            .or_insert_with(|| (address, Vec::new()));
        block.1.push((i, c.status));
    }
    let blocks: Vec<serde_json::Value> = (blocks.into_values())
        .map(|(address, mut instances)| {
            // By module instance, as OpenTofu lists them (`x.y`: any resource in it).
            let module = |i: &serde_json::Value| i["address"]["module"].as_str().map(String::from);
            instances
                .sort_by_cached_key(|(i, _)| module(i).map(|m| tofu_order(&format!("{m}.x.y"))));
            let any = |s| instances.iter().any(|(_, t)| *t == s);
            let overall = match () {
                _ if any(CheckStatus::Fail) => CheckStatus::Fail,
                _ if any(CheckStatus::Unknown) => CheckStatus::Unknown,
                _ => CheckStatus::Pass,
            };
            let instances: Vec<serde_json::Value> = instances.into_iter().map(|(i, _)| i).collect();
            json!({ "address": address, "status": status(overall), "instances": instances })
        })
        .collect();
    blocks.into()
}

/// The warnings OpenTofu 1.11.5 gives for `check` block results (summary, detail): one per
/// failed assertion, and one for a block not known until apply.
pub fn check_warnings(checks: &[CheckResult]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for c in checks {
        match c.status {
            CheckStatus::Fail => out.extend(
                (c.failures.iter())
                    .map(|m| ("Check block assertion failed".to_string(), m.clone())),
            ),
            CheckStatus::Unknown => out.push((
                "Check block assertion known after apply".to_string(),
                "The condition could not be evaluated at this time, a result will be known when \
                 this plan is applied."
                    .to_string(),
            )),
            CheckStatus::Pass => {}
        }
    }
    out
}

/// Print the `check` blocks' warnings ([`check_warnings`]) to stderr, as oxid prints warnings.
pub fn print_check_results(checks: &[CheckResult]) {
    for (summary, detail) in check_warnings(checks) {
        eprintln!("\n{} {summary}\n\n{detail}\n", "Warning:".yellow().bold());
    }
}

/// [`build_sensitive_values`] of `state` with `c`'s marks set at their paths, as OpenTofu
/// marks a block's sensitive attribute (`"authentication_mode": [{"passwords": true}]`, null
/// or not), inside dynamic values too (L-20). A path that `state` does not have marks its
/// whole top-level attribute; one that meets an unknown value marks that value. `false` for no
/// state.
fn marked_sensitive_values(
    state: Option<&serde_json::Value>,
    c: &PlannedChange,
) -> serde_json::Value {
    sensitive_values_of(state, &c.sensitive_attrs)
}

/// [`marked_sensitive_values`] by the marks alone.
fn sensitive_values_of(state: Option<&serde_json::Value>, paths: &[String]) -> serde_json::Value {
    use serde_json::Value as Json;
    /// Sets `true` in `m` (the marks of `v`) at `steps`; false when `v` has no such part.
    fn mark_at(v: &Json, m: &mut Json, steps: &[Json]) -> bool {
        let Some((s, rest)) = steps.split_first() else {
            *m = Json::Bool(true);
            return true;
        };
        // Inside a dynamic value: its parts, whose marks `typed_sensitive` shaped (L-20).
        if let Some((_, inner)) = crate::cty::json::wrapped_json(v) {
            return mark_at(inner, m, steps);
        }
        if is_unknown(v) {
            *m = Json::Bool(true);
            return true;
        }
        match (s, v, m) {
            (Json::String(k), Json::Object(o), Json::Object(n)) => match o.get(k) {
                Some(x) => mark_at(x, n.entry(k.clone()).or_insert(Json::Bool(false)), rest),
                None => false,
            },
            (Json::Number(i), Json::Array(a), Json::Array(n)) => {
                let i = i.as_u64().map_or(usize::MAX, |i| i as usize);
                match (a.get(i), n.get_mut(i)) {
                    (Some(x), Some(y)) => mark_at(x, y, rest),
                    _ => false,
                }
            }
            _ => false,
        }
    }
    let Some(state) = state else {
        return serde_json::json!(false);
    };
    let mut marks = build_sensitive_values(Some(state));
    for k in paths {
        let (top, steps) = crate::cty::path::path_steps(k);
        let precise = match (state.get(top), steps, marks.get_mut(top)) {
            (Some(v), Some(steps), Some(m)) => mark_at(v, m, &steps),
            _ => false,
        };
        if !precise {
            marks[top] = Json::Bool(true);
        }
    }
    marks
}

/// oxid's JSON as Terraform shows it: dynamic values without their type wrapper.
fn plain(v: &serde_json::Value) -> serde_json::Value {
    let mut v = v.clone();
    crate::cty::json::strip_wrappers(&mut v);
    v
}

/// OpenTofu's `SensitiveAsBool` shape of `j`, a value of type `ty` (marks are set apart): an
/// unknown list, set or tuple is `[]`, an unknown map or object `{}`, a null or a primitive
/// false; the false parts of maps and objects are left out.
fn typed_sensitive(ty: &crate::cty::Type, j: &serde_json::Value) -> serde_json::Value {
    use crate::cty::Type;
    use serde_json::Value as Json;
    if let Some((t, v)) = crate::cty::json::wrapped_json(j) {
        return typed_sensitive(&t, v);
    }
    let unknown = is_unknown(j);
    let fields = |m: &serde_json::Map<String, Json>, t: &dyn Fn(&str) -> Type| {
        let parts = m
            .iter()
            .map(|(k, x)| (k.clone(), typed_sensitive(&t(k), x)));
        Json::Object(parts.filter(|(_, s)| *s != Json::Bool(false)).collect())
    };
    match (ty, j) {
        (_, Json::Null) => Json::Bool(false),
        (Type::List(_) | Type::Set(_) | Type::Tuple(_), _) if unknown => serde_json::json!([]),
        (Type::Map(_) | Type::Object(_), _) if unknown => serde_json::json!({}),
        (Type::List(e) | Type::Set(e), Json::Array(a)) => {
            Json::Array(a.iter().map(|x| typed_sensitive(e, x)).collect())
        }
        (Type::Tuple(ts), Json::Array(a)) => Json::Array(
            a.iter()
                .zip(ts.iter())
                .map(|(x, t)| typed_sensitive(t, x))
                .collect(),
        ),
        (Type::Map(e), Json::Object(m)) => fields(m, &|_| (**e).clone()),
        (Type::Object(o), Json::Object(m)) => {
            fields(m, &|k| o.attrs.get(k).cloned().unwrap_or(Type::Dynamic))
        }
        _ => Json::Bool(false),
    }
}

/// Build sensitive_values structure matching Terraform format.
/// Objects get `{}` for each nested object, arrays get `[]` or `[false, ...]` etc.; a dynamic
/// value (written with its type) by its type ([`typed_sensitive`]).
fn build_sensitive_values(state: Option<&serde_json::Value>) -> serde_json::Value {
    match state {
        Some(serde_json::Value::Object(obj)) => {
            let mut result = serde_json::Map::new();
            for (key, value) in obj {
                if crate::cty::json::is_wrapped(value) {
                    let s = typed_sensitive(&crate::cty::Type::Dynamic, value);
                    if s != serde_json::json!(false) {
                        result.insert(key.clone(), s);
                    }
                    continue;
                }
                match value {
                    serde_json::Value::Object(_) => {
                        result.insert(key.clone(), build_sensitive_values(Some(value)));
                    }
                    serde_json::Value::Array(arr) => {
                        let inner: Vec<serde_json::Value> = arr
                            .iter()
                            .map(|v| match v {
                                v if crate::cty::json::is_wrapped(v) => {
                                    typed_sensitive(&crate::cty::Type::Dynamic, v)
                                }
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
        let shown = diff_as(&old, &new, 1, true);
        assert!(shown.contains(r#"~ "source" = "d1" -> "d2""#), "{shown}");
        assert!(!shown.contains("mode") && !shown.contains("key"), "{shown}");
        let new = serde_json::json!([{"source": "d1", "key": MASKED_NEW, "mode": "rw"}]);
        let shown = diff_as(&old, &new, 1, true);
        // Padded to the hidden "source" too, as OpenTofu pads keys.
        assert!(
            shown.contains(r#"~ "key"    = (sensitive value)"#),
            "{shown}"
        );
    }

    /// Write-only attributes show as OpenTofu 1.11.5 shows `aws_ssm_parameter.value_wo`:
    /// `+ value_wo = (write-only attribute)` in a create, sorted and padded with the rest;
    /// in an update only when something else changes.
    #[test]
    fn write_only_attributes_show_when_the_object_changes() {
        colored::control::set_override(false);
        let change = |action, prior, planned| PlannedChange {
            address: "aws_ssm_parameter.p".into(),
            action,
            resource_type: "aws_ssm_parameter".into(),
            provider_source: String::new(),
            planned_state: planned,
            prior_state: prior,
            user_config: None,
            requires_replace: vec![],
            planned_private: vec![],
            prior_private: vec![],
            deposed: None,
            upgraded_schema_version: None,
            schema_version: None,
            index: None,
            sensitive_attrs: vec![],
            new_sensitive: vec![],
            schema_sensitive: vec![],
            blocks: Default::default(),
            write_only: vec!["value_wo".into()],
            missing_marks: vec![],
            resave_marks: vec![],
            prior_version: None,
            prior_fingerprint: None,
            moved_from: None,
            moved_object: None,
            create_before_destroy: false,
            forget_prior: false,
            save_skip_destroy: None,
            save_provider: None,
            action_reason: None,
            importing: None,
            refreshed: false,
            refreshed_gone: false,
            gone: None,
            drifted: None,
            ephemeral_paths: Vec::new(),
        };
        let state = |v: i64| {
            Some(serde_json::json!({"name": "p", "value_wo": null, "value_wo_version": v}))
        };
        let lines = |c: &PlannedChange| attribute_lines(c, &Default::default()).join("\n");
        let create = change(ResourceAction::Create, None, state(1));
        assert_eq!(
            lines(&create),
            "      + name             = \"p\"\n      + value_wo         = (write-only attribute)\n      + value_wo_version = 1"
        );
        let update = change(ResourceAction::Update, state(1), state(2));
        assert!(
            lines(&update).contains("      ~ value_wo         = (write-only attribute)\n"),
            "{}",
            lines(&update)
        );
        let same = change(ResourceAction::Update, state(1), state(1));
        assert!(!lines(&same).contains("write-only"), "{}", lines(&same));
        // The only path forcing a replacement: shown, as OpenTofu makes it an update.
        let mut forced = change(ResourceAction::Replace, state(1), state(1));
        forced.requires_replace = vec!["value_wo".into()];
        assert!(
            lines(&forced)
                .contains("~ value_wo         = (write-only attribute) # forces replacement"),
            "{}",
            lines(&forced)
        );
        let delete = change(ResourceAction::Delete, state(1), None);
        assert!(
            lines(&delete).contains("      - value_wo         = (write-only attribute) -> null"),
            "{}",
            lines(&delete)
        );

        // Nested blocks of the schema show as blocks, as `tofu plan` shows
        // aws_s3_bucket_lifecycle_configuration and aws_iam_role (terraform-aws-modules).
        let mut create = change(
            ResourceAction::Create,
            None,
            Some(serde_json::json!({
                "id": crate::executor::unknown::unknown(),
                "inline_policy": crate::executor::unknown::unknown(),
                "rule": [{
                    "id": "expire", "prefix": "", "status": "Enabled", "transition": [],
                    "expiration": [{"date": null, "days": 30, "expired_object_delete_marker": false}],
                    "filter": [{"prefix": "", "and": []}],
                }],
                "timeouts": {"create": null, "delete": ""},
            })),
        );
        create.write_only = vec![];
        let shape = |nesting, blocks: &[(&str, BlockShape)]| BlockShape {
            nesting,
            blocks: (blocks.iter())
                .map(|(k, b)| (k.to_string(), b.clone()))
                .collect(),
        };
        create.blocks = [
            ("inline_policy", shape(3, &[])),
            ("timeouts", shape(1, &[])),
            (
                "rule",
                shape(
                    2,
                    &[
                        ("expiration", shape(2, &[])),
                        ("filter", shape(2, &[("and", shape(2, &[]))])),
                        ("transition", shape(3, &[])),
                    ],
                ),
            ),
        ]
        .into_iter()
        .map(|(k, b)| (k.to_string(), b))
        .collect();
        assert_eq!(
            lines(&create),
            r#"      + id = (known after apply)

      + inline_policy (known after apply)

      + rule {
          + id     = "expire"
          + status = "Enabled"

          + expiration {
              + days                         = 30
              + expired_object_delete_marker = false
            }

          + filter {
            }
        }

      + timeouts {}"#
        );
    }

    /// A block's sensitive attribute is marked at its path in plan JSON and, when null, not
    /// shown masked, as OpenTofu 1.11.5 plans `aws_memorydb_user` with
    /// `authentication_mode { type = "iam" }`: `"authentication_mode": [{"passwords": true}]`
    /// and no `passwords` line.
    #[test]
    fn null_sensitive_block_attribute_is_marked_at_its_path_and_not_shown() {
        let planned = serde_json::json!({
            "user_name": "u", "secret": "s", "tags": {"a": "x", "b": "y"},
            "authentication_mode": [{"type": "iam", "passwords": null}],
        });
        let mut change: PlannedChange =
            serde_json::from_value(serde_json::json!({"address": "a.b", "action": "Create",
                "resource_type": "a", "provider_source": "", "requires_replace": [],
                "planned_private": []}))
            .unwrap();
        change.sensitive_attrs = vec![
            r#"authentication_mode[0]["passwords"]"#.into(),
            "secret".into(),
            r#"tags["b"]"#.into(),
            // Not in this state (a block the prior state has more of): its attribute whole.
            r#"gone[3]["x"]"#.into(),
        ];
        assert_eq!(
            marked_sensitive_values(Some(&planned), &change),
            serde_json::json!({
                "authentication_mode": [{"passwords": true}],
                "secret": true,
                "tags": {"b": true},
                "gone": true,
            })
        );
        let mut shown = planned.clone();
        crate::cty::path::mask_leaves(
            &mut shown,
            &change.sensitive_attrs[..1],
            &serde_json::json!(MASKED),
        );
        assert_eq!(shown, planned);
    }

    /// Plan JSON's `provider_name` is lower case, as OpenTofu 1.11.5 writes azapi's
    /// (`registry.terraform.io/azure/azapi` for `source = "Azure/azapi"`).
    #[test]
    fn provider_names_are_lower_case() {
        for source in [
            "Azure/azapi",
            "registry.terraform.io/Azure/azapi",
            "registry.terraform.io/Azure/azapi.west",
        ] {
            assert_eq!(
                normalize_provider_name(source),
                "registry.terraform.io/azure/azapi"
            );
        }
    }

    /// OpenTofu's order of resource instances: the root first, shorter module paths
    /// before longer ones, data sources before managed resources, keys by number.
    #[test]
    fn changes_sort_as_opentofu_lists_them() {
        let mut a = vec![
            "module.a.null_resource.x",
            "null_resource.x[10]",
            "module.a.module.b.null_resource.x",
            "null_resource.x[2]",
            "data.null_data_source.d",
            "module.a[\"k\"].null_resource.x",
            "module.a[0].null_resource.x",
            "aws_s3_bucket.b",
        ];
        a.sort_by_cached_key(|s| tofu_order(s));
        assert_eq!(
            a,
            [
                "data.null_data_source.d",
                "aws_s3_bucket.b",
                "null_resource.x[2]",
                "null_resource.x[10]",
                "module.a.null_resource.x",
                "module.a[0].null_resource.x",
                "module.a[\"k\"].null_resource.x",
                "module.a.module.b.null_resource.x",
            ]
        );
    }

    /// Unknown parts are left out of objects and null in lists, as OpenTofu writes planned
    /// values; `after_unknown` keeps the shape of collections.
    #[test]
    fn unknowns_in_plan_json() {
        let u = serde_json::json!(crate::executor::unknown::UNKNOWN_SENTINEL);
        let v = serde_json::json!({"id": u, "m": {"a": u, "b": "x"}, "l": ["k", u], "k": {}});
        assert_eq!(
            omit_unknowns(&v),
            serde_json::json!({"m": {"b": "x"}, "l": ["k", null], "k": {}})
        );
        assert_eq!(
            build_after_unknown(Some(&v)),
            serde_json::json!({"id": true, "m": {"a": true}, "l": [false, true], "k": {}})
        );
    }
}
