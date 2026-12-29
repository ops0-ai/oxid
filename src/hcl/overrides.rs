//! Override files (`override.tf`, `*_override.tf` and their `.tf.json` and `.tofu` forms), merged
//! into the blocks of the primary files as OpenTofu 1.11 merges them (`Module.mergeFile` and
//! `module_merge.go`). The merge is on the raw blocks, before they are parsed, so a merged block
//! passes every check an ordinary block does ("the resulting merged block must still comply with
//! any validation rules").

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Result};
use hcl::{Block, Body, Expression, Structure};

use super::parser::Lines;

/// A primary configuration file: its blocks and the lines they start at.
pub(crate) struct File {
    pub path: PathBuf,
    pub body: Body,
    pub lines: Lines,
}

/// Merge the override file `body` (read from `path`, its top-level blocks starting at `lines`;
/// none for JSON) into `files`, the module's primary files. What an override may add without a
/// base (a default provider configuration, `terraform` settings) goes into a file of its own,
/// attributed to `path`, at the end of `files`.
pub(crate) fn merge(
    files: &mut Vec<File>,
    path: &Path,
    body: Body,
    lines: &[usize],
    dynamics: &[Vec<usize>],
) -> Result<()> {
    let at_block = |i: usize| match lines.get(i) {
        Some(line) => format!("{}:{line}", path.display()),
        None => path.display().to_string(),
    };
    let mut body = body;
    refuse_duplicate_backends(&body, &at_block)?;
    let terraform = || (body.blocks()).filter(|b| b.identifier() == "terraform");
    // OpenTofu applies the file's backend, then its cloud block, which then wins.
    let has_cloud = terraform().any(|t| t.body.blocks().any(|b| b.identifier() == "cloud"));
    // The file's `required_version` constraints replace all of the module's.
    let has_version = terraform().any(|t| {
        t.body
            .attributes()
            .any(|a| a.key.as_str() == "required_version")
    });
    if has_cloud {
        for t in body.blocks_mut().filter(|b| b.identifier() == "terraform") {
            t.body.0.retain(|s| name(s) != "backend");
        }
    }
    if has_version {
        for t in terraform_blocks(files) {
            t.body.0.retain(|s| name(s) != "required_version");
        }
    }

    for (index, structure) in body.into_inner().into_iter().enumerate() {
        let at = at_block(index);
        let o = match structure {
            Structure::Block(b) => b,
            Structure::Attribute(a) => bail!(
                "{at}: Unsupported argument: An argument named \"{}\" is not expected here.",
                a.key
            ),
        };
        refuse_labels(&o, &at)?;
        let labels: Vec<String> = o.labels.iter().map(|l| l.as_str().to_string()).collect();
        let same = |b: &Block| {
            b.identifier() == o.identifier()
                && b.labels
                    .iter()
                    .map(|l| l.as_str())
                    .eq(labels.iter().map(String::as_str))
        };
        let ident = o.identifier().to_string();
        match (ident.as_str(), labels.as_slice()) {
            (kind @ ("resource" | "data" | "ephemeral"), [t, n]) => {
                let (summary, noun, block) = match kind {
                    "resource" => ("Missing resource to override", "resource", "a resource"),
                    "data" => (
                        "Missing data resource to override",
                        "data resource",
                        "a data",
                    ),
                    _ => (
                        "Missing ephemeral resource to override",
                        "ephemeral resource",
                        "an ephemeral",
                    ),
                };
                let (f, i) = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: {summary}: There is no {t} {noun} named \"{n}\". An override file \
                         can only override {block} block defined in a primary configuration file."
                    )
                })?;
                let dynamic_at = |k: usize| match dynamics.get(index).and_then(|d| d.get(k)) {
                    Some(line) => format!("{}:{line}", path.display()),
                    None => at.clone(),
                };
                if merge_resource(block_mut(files, (f, i)), o, kind, &at, &dynamic_at)? {
                    // The provisioners are the override's now, from another file: a location
                    // holds one file, so they get their block's (`At::provisioner`).
                    if let Some(lines) = files[f].lines.provisioners.get_mut(i) {
                        lines.clear();
                    }
                }
            }
            ("module", [n]) => {
                let base = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: Missing module call to override: There is no module call named \
                         \"{n}\". An override file can only override a module call that was \
                         defined in a primary configuration file."
                    )
                })?;
                let mut items = Vec::new();
                let mut lifecycle = false;
                for s in o.body.into_inner() {
                    match s {
                        Structure::Attribute(a) if a.key.as_str() == "depends_on" => {
                            refuse_depends_on(&a, &at)?
                        }
                        // `enabled` is not merged.
                        Structure::Block(b) if b.identifier() == "lifecycle" => {
                            if std::mem::replace(&mut lifecycle, true) {
                                bail!("{at}: {DUPLICATE_LIFECYCLE}");
                            }
                            check_lifecycle(&b, "module", &at)?;
                        }
                        Structure::Attribute(a)
                            if a.key.as_str() == "providers"
                                && matches!(&a.expr, Expression::Object(o) if o.is_empty()) => {}
                        s => items.push(s),
                    }
                }
                let repetition = repetition(&items);
                let base = block_mut(files, base);
                replace(&mut base.body, items);
                resolve_repetition(&mut base.body, repetition, "module");
            }
            ("variable", [n]) => {
                let base = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: Missing base variable declaration to override: There is no \
                         variable named \"{n}\". An override file can only override a variable \
                         that was already declared in a primary configuration file."
                    )
                })?;
                refuse_conditions(&o.body, false, &at)?;
                let base = block_mut(files, base);
                let ty = |b: &Body| b.attributes().find(|a| a.key.as_str() == "type").cloned();
                if let Some(new) = ty(&o.body) {
                    // OpenTofu takes the new type but keeps the old type's defaults.
                    let old = ty(&base.body);
                    if has_type_default(&new.expr) || old.is_some_and(|a| has_type_default(&a.expr))
                    {
                        bail!(
                            "{at}: variable \"{n}\": overriding a `type` that has or gets \
                             `optional()` defaults is not supported yet (OpenTofu keeps the \
                             original type's defaults with the new type). Declare the type in \
                             one file."
                        );
                    }
                }
                replace(&mut base.body, o.body.into_inner());
            }
            ("output", [n]) => {
                let base = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: Missing base output definition to override: There is no output \
                         named \"{n}\". An override file can only override an output that was \
                         already defined in a primary configuration file."
                    )
                })?;
                refuse_conditions(&o.body, true, &at)?;
                let mut items = Vec::new();
                for s in o.body.into_inner() {
                    match s {
                        Structure::Attribute(a) if a.key.as_str() == "depends_on" => {
                            refuse_depends_on(&a, &at)?
                        }
                        // An empty `description` or `deprecated` sets nothing.
                        Structure::Attribute(a)
                            if matches!(a.key.as_str(), "description" | "deprecated")
                                && matches!(&a.expr, Expression::String(s) if s.is_empty()) => {}
                        s => items.push(s),
                    }
                }
                replace(&mut block_mut(files, base).body, items);
            }
            ("provider", [n]) => {
                let alias = super::provider_alias(&o);
                let key = |b: &Block| {
                    b.identifier() == "provider"
                        && b.labels.first().map(|l| l.as_str()) == Some(n.as_str())
                        && super::provider_alias(b) == alias
                };
                match (find(files, key), &alias) {
                    (Some(base), _) => {
                        replace(&mut block_mut(files, base).body, o.body.into_inner())
                    }
                    (None, Some(a)) => bail!(
                        "{at}: Missing base provider configuration for override: There is no {n} \
                         provider configuration with the alias \"{a}\". An override file can \
                         only override an aliased provider configuration that was already \
                         defined in a primary configuration file."
                    ),
                    // An absent default configuration is an empty one, which this overrides.
                    (None, None) => {
                        add(files, path, o);
                    }
                }
            }
            ("locals", _) => {
                for attr in o.body.into_attributes() {
                    let n = attr.key.as_str();
                    let has = |b: &Block| {
                        b.identifier() == "locals"
                            && b.body.attributes().any(|a| a.key.as_str() == n)
                    };
                    let base = find(files, has).ok_or_else(|| {
                        anyhow!(
                            "{at}: Missing base local value definition to override: There is no \
                             local value named \"{n}\". An override file can only override a \
                             local value that was already defined in a primary configuration file."
                        )
                    })?;
                    let base = block_mut(files, base);
                    let old = base.body.attributes_mut().find(|a| a.key.as_str() == n);
                    *old.expect("found above") = attr;
                }
            }
            ("terraform", []) => merge_terraform(files, path, o),
            ("moved", _) => bail!(
                "{at}: Cannot override 'moved' blocks: Records of moved objects can appear only \
                 in normal files, not in override files."
            ),
            ("import", _) => bail!(
                "{at}: Cannot override 'import' blocks: Import blocks can appear only in normal \
                 files, not in override files."
            ),
            ("removed", _) => bail!(
                "{at}: Cannot override 'Removed' blocks: Removed blocks can appear only in normal \
                 files, not in override files."
            ),
            ("check", _) => bail!(
                "{at}: Can't override check blocks: Override files cannot override check blocks."
            ),
            (kind, _) => bail!(
                "{at}: Unsupported block type: Blocks of type \"{kind}\" are not expected here."
            ),
        }
    }
    Ok(())
}

const DUPLICATE_LIFECYCLE: &str =
    "Duplicate lifecycle block: This resource already has a lifecycle block.";

/// HCL's refusal of a top-level block with the wrong number of labels.
fn refuse_labels(o: &Block, at: &str) -> Result<()> {
    let kind = o.identifier();
    let names = match kind {
        "resource" | "data" | "ephemeral" => "type, name",
        "variable" | "output" | "module" | "provider" | "check" => "name",
        "terraform" | "locals" | "moved" | "import" | "removed" => "",
        _ => return Ok(()),
    };
    let want = names.split(", ").filter(|n| !n.is_empty()).count();
    match o.labels.len() {
        n if n < want => bail!(
            "{at}: Missing name for {kind}: All {kind} blocks must have {want} labels ({names})."
        ),
        n if n > want && want == 0 => {
            bail!("{at}: Extraneous label for {kind}: No labels are expected for {kind} blocks.")
        }
        n if n > want => bail!(
            "{at}: Extraneous label for {kind}: Only {want} labels ({names}) are expected for \
             {kind} blocks."
        ),
        _ => Ok(()),
    }
}

/// OpenTofu's refusal of a second `backend` or `cloud` block in one override file.
fn refuse_duplicate_backends(body: &Body, at_block: &dyn Fn(usize) -> String) -> Result<()> {
    for (kind, summary, detail, noun) in [
        (
            "backend",
            "Duplicate backend configuration",
            "Each override file may have only one backend configuration.",
            "A backend",
        ),
        (
            "cloud",
            "Duplicate cloud configurations",
            "A module may have only one 'cloud' block configuring a cloud backend.",
            "A cloud backend",
        ),
    ] {
        // The top-level position of each `terraform` block holding one.
        let mut seen = body.iter().enumerate().flat_map(|(i, s)| match s {
            Structure::Block(t) if t.identifier() == "terraform" => {
                let n = t.body.blocks().filter(|b| b.identifier() == kind).count();
                vec![i; n]
            }
            _ => Vec::new(),
        });
        if let (Some(first), Some(second)) = (seen.next(), seen.next()) {
            bail!(
                "{}: {summary}: {detail} {noun} was previously configured at {}.",
                at_block(second),
                at_block(first)
            );
        }
    }
    Ok(())
}

/// OpenTofu refuses a `depends_on` in an override; an empty one sets nothing and is dropped.
fn refuse_depends_on(a: &hcl::Attribute, at: &str) -> Result<()> {
    match &a.expr {
        Expression::Array(deps) if deps.is_empty() => Ok(()),
        _ => bail!("{at}: Unsupported override: The depends_on argument may not be overridden."),
    }
}

/// Whether a type constraint gives an attribute a default (`optional(type, default)`).
fn has_type_default(e: &Expression) -> bool {
    match e {
        Expression::FuncCall(f) => {
            (f.name.name.as_str() == "optional" && f.args.len() == 2)
                || f.args.iter().any(has_type_default)
        }
        Expression::Array(items) => items.iter().any(has_type_default),
        Expression::Object(o) => o.values().any(has_type_default),
        _ => false,
    }
}

/// The name an override item replaces: an argument's name, a block's type, or the type a
/// `dynamic` block generates (OpenTofu's `MergeBodies`).
fn name(s: &Structure) -> &str {
    match s {
        Structure::Attribute(a) => a.key.as_str(),
        Structure::Block(b) if b.identifier() == "dynamic" => {
            b.labels.first().map_or("dynamic", |l| l.as_str())
        }
        Structure::Block(b) => b.identifier(),
    }
}

/// `items` replace every item of `base` with the same name: an argument replaces the argument,
/// blocks replace all blocks of their type. Keyed by name alone, so a `.tf.json` object
/// overrides a native-syntax block of that name.
fn replace(base: &mut Body, items: Vec<Structure>) {
    let names: HashSet<String> = items.iter().map(|s| name(s).to_string()).collect();
    base.0.retain(|s| !names.contains(name(s)));
    base.0.extend(items);
}

/// Merge an override `resource`, `data` or `ephemeral` block (`kind`) into its base. Returns
/// whether the override replaced the provisioners.
/// `dynamic_at(k)`: where the override's `k`th `dynamic` block is.
fn merge_resource(
    base: &mut Block,
    o: Block,
    kind: &str,
    at: &str,
    dynamic_at: &dyn Fn(usize) -> String,
) -> Result<bool> {
    let mut dynamics = 0;
    let mut items = Vec::new();
    let mut lifecycle = false;
    for s in o.body.into_inner() {
        match s {
            Structure::Attribute(a) if a.key.as_str() == "depends_on" => refuse_depends_on(&a, at)?,
            Structure::Block(lc) if lc.identifier() == "lifecycle" => {
                if std::mem::replace(&mut lifecycle, true) {
                    bail!("{at}: {DUPLICATE_LIFECYCLE}");
                }
                check_lifecycle(&lc, kind, at)?;
                // Data and ephemeral resources merge nothing from `lifecycle`.
                if kind == "resource" {
                    merge_lifecycle(&mut base.body, lc.body);
                }
            }
            // Refused here, so the error names the override file (the parser sees it merged).
            Structure::Block(d)
                if d.identifier() == "dynamic"
                    && (d.labels.first()).is_some_and(|l| {
                        ["lifecycle", "provisioner", "connection"].contains(&l.as_str())
                    }) =>
            {
                bail!(
                    "{}: dynamic blocks cannot generate meta-argument blocks",
                    dynamic_at(dynamics)
                )
            }
            s => {
                dynamics += usize::from(name(&s) == "dynamic");
                items.push(s)
            }
        }
    }
    let provisioners = items.iter().any(|s| name(s) == "provisioner");
    let repetition = repetition(&items);
    replace(&mut base.body, items);
    resolve_repetition(&mut base.body, repetition, kind);
    Ok(provisioners)
}

/// Whether override `items` set `count` or `for_each`, and only one of them (the loader refuses
/// both, as OpenTofu does).
fn repetition(items: &[Structure]) -> bool {
    let set = |k: &str| items.iter().any(|s| name(s) == k);
    set("count") != set("for_each")
}

/// After an override set `count` or `for_each` (`set`), what OpenTofu 1.11.5 expands when the
/// merged block has more than one of `count`, `for_each` and `lifecycle { enabled }`: for a
/// resource, `count`, then `enabled`, then `for_each`; for a module call, `count`, then
/// `for_each`, then `enabled`. The others are dropped, as OpenTofu ignores them.
fn resolve_repetition(body: &mut Body, set: bool, kind: &str) {
    if !set {
        return;
    }
    let has = |b: &Body, k: &str| b.0.iter().any(|s| name(s) == k);
    let enabled = |b: &Body| {
        b.blocks()
            .any(|lc| lc.identifier() == "lifecycle" && has(&lc.body, "enabled"))
    };
    let drop_enabled = |b: &mut Body| {
        for lc in b.blocks_mut().filter(|lc| lc.identifier() == "lifecycle") {
            lc.body.0.retain(|s| name(s) != "enabled");
        }
    };
    if has(body, "count") {
        body.0.retain(|s| name(s) != "for_each");
        drop_enabled(body);
    } else if kind == "module" {
        if has(body, "for_each") {
            drop_enabled(body);
        }
    } else if enabled(body) {
        body.0.retain(|s| name(s) != "for_each");
    }
}

/// OpenTofu's checks of an override's `lifecycle` block, for a `kind` block: the arguments its
/// schema knows, those valid for the kind, and no condition blocks.
fn check_lifecycle(lc: &Block, kind: &str, at: &str) -> Result<()> {
    for a in lc.body.attributes() {
        let k = a.key.as_str();
        let known = match kind {
            "module" => k == "enabled",
            _ => matches!(
                k,
                "create_before_destroy"
                    | "prevent_destroy"
                    | "ignore_changes"
                    | "replace_triggered_by"
                    | "enabled"
            ),
        };
        if !known {
            bail!("{at}: Unsupported argument: An argument named \"{k}\" is not expected here.");
        }
        match kind {
            "data" if k != "enabled" => bail!(
                "{at}: Invalid data resource lifecycle argument: The lifecycle argument \"{k}\" \
                 is defined only for managed resources (\"resource\" blocks), and is not valid \
                 for data resources."
            ),
            "ephemeral" if k != "enabled" => bail!(
                "{at}: Invalid lifecycle configuration for ephemeral resource: The lifecycle \
                 argument \"{k}\" cannot be used in ephemeral resources. This is meant to be \
                 used strictly in \"resource\" blocks."
            ),
            _ => {}
        }
    }
    if kind == "module" {
        if let Some(b) = lc.body.blocks().next() {
            let t = b.identifier();
            bail!("{at}: Unsupported block type: Blocks of type \"{t}\" are not expected here.");
        }
    }
    if let Some(b) = lc
        .body
        .blocks()
        .find(|b| !matches!(b.identifier(), "precondition" | "postcondition"))
    {
        let t = b.identifier();
        bail!("{at}: Unsupported block type: Blocks of type \"{t}\" are not expected here.");
    }
    refuse_conditions(&lc.body, false, at)
}

/// A resource's `lifecycle` merged argument by argument: `create_before_destroy`,
/// `prevent_destroy` and `ignore_changes`; OpenTofu merges no other (`replace_triggered_by`,
/// `enabled`).
fn merge_lifecycle(base: &mut Body, o: Body) {
    let is_all = |e: &Expression| match e {
        Expression::Variable(v) => v.as_str() == "all",
        Expression::String(s) => s == "all",
        _ => false,
    };
    for attr in o.into_attributes() {
        let lifecycle = || {
            base.0.iter().find_map(|s| match s {
                Structure::Block(b) if b.identifier() == "lifecycle" => Some(b),
                _ => None,
            })
        };
        match attr.key.as_str() {
            "create_before_destroy" | "prevent_destroy" => {}
            "ignore_changes" => {
                // An empty list sets nothing, and `all` once set stays set.
                let empty = matches!(&attr.expr, Expression::Array(a) if a.is_empty());
                let base_all = lifecycle().is_some_and(|b| {
                    b.body
                        .attributes()
                        .any(|a| a.key.as_str() == "ignore_changes" && is_all(&a.expr))
                });
                if empty || base_all {
                    continue;
                }
            }
            _ => continue,
        }
        if lifecycle().is_none() {
            base.0
                .push(Structure::Block(Block::builder("lifecycle").build()));
        }
        let lc = base.0.iter_mut().find_map(|s| match s {
            Structure::Block(b) if b.identifier() == "lifecycle" => Some(b),
            _ => None,
        });
        replace(&mut lc.expect("added above").body, vec![attr.into()]);
    }
}

/// OpenTofu's refusal of a `precondition`, `postcondition` or `validation` block in an override
/// (directly in `body`; an `output`'s postcondition is refused as in any file).
fn refuse_conditions(body: &Body, output: bool, at: &str) -> Result<()> {
    if let Some(b) = body.blocks().find(|b| {
        matches!(
            b.identifier(),
            "precondition" | "postcondition" | "validation"
        )
    }) {
        let t = b.identifier();
        if output && t == "postcondition" {
            bail!(
                "{at}: Postconditions are not allowed: Output values can only have \
                 preconditions, not postconditions."
            );
        }
        bail!("{at}: Can't override {t} blocks: Override files cannot override \"{t}\" blocks.");
    }
    Ok(())
}

/// The `terraform` settings of an override: `required_version` (the module's were removed by
/// [`merge`]: each of the file's is added) and the backend (`backend` or `cloud`, either replacing
/// both) replace the base's; each `required_providers` entry replaces the entry of that name;
/// an `encryption` block merges into the module's ([`merge_encryption`], #37). OpenTofu takes
/// nothing else from an override file's `terraform` block.
fn merge_terraform(files: &mut Vec<File>, path: &Path, o: Block) {
    let is = |id: &'static str| move |b: &Block| b.identifier() == id;
    // The first `terraform` block, added when the module has none.
    let target = |files: &mut Vec<File>| match find(files, is("terraform")) {
        Some(t) => t,
        None => add(files, path, Block::builder("terraform").build()),
    };
    for s in o.body.into_inner() {
        match s {
            Structure::Attribute(a) if a.key.as_str() == "required_version" => {
                // A block of its own: every block's constraint applies.
                add(
                    files,
                    path,
                    Block::builder("terraform").add_attribute(a).build(),
                );
            }
            Structure::Block(b) if matches!(b.identifier(), "backend" | "cloud") => {
                for t in terraform_blocks(files) {
                    t.body.0.retain(|s| !matches!(name(s), "backend" | "cloud"));
                }
                let t = target(files);
                block_mut(files, t).body.0.push(b.into());
            }
            Structure::Block(b) if b.identifier() == "required_providers" => {
                for entry in b.body.into_inner() {
                    let n = name(&entry).to_string();
                    for t in terraform_blocks(files) {
                        for rp in t
                            .body
                            .blocks_mut()
                            .filter(|b| b.identifier() == "required_providers")
                        {
                            rp.body.0.retain(|s| name(s) != n);
                        }
                    }
                    // The module's one `required_providers` block, or a new one.
                    let has_rp = |t: &Block| t.body.blocks().any(is("required_providers"));
                    if !terraform_blocks(files).any(|t| has_rp(t)) {
                        let t = target(files);
                        let rp = Block::builder("required_providers").build();
                        block_mut(files, t).body.0.push(rp.into());
                    }
                    let rp = terraform_blocks(files)
                        .flat_map(|t| t.body.blocks_mut())
                        .find(|b| b.identifier() == "required_providers");
                    rp.expect("found or added above").body.0.push(entry);
                }
            }
            Structure::Block(b) if b.identifier() == "encryption" => {
                let base = terraform_blocks(files)
                    .flat_map(|t| t.body.blocks_mut())
                    .find(|e| e.identifier() == "encryption");
                match base {
                    Some(e) => merge_encryption(e, b),
                    None => {
                        let t = target(files);
                        block_mut(files, t).body.0.push(b.into());
                    }
                }
            }
            _ => {}
        }
    }
}

/// An override's `encryption` block merged into the module's, as OpenTofu's `MergeConfigs`
/// (the rules [`crate::state::tofu_encryption::merge`] applies to `TF_ENCRYPTION`): a
/// `key_provider` or `method` of the same type and name takes the override's arguments (but
/// `encrypted_metadata_alias`), others are added; `state`, `plan` and the remote state data
/// sources' targets merge by [`merge_target`]. Anything else is added for the parser to refuse.
fn merge_encryption(base: &mut Block, o: Block) {
    let same = |a: &Block, b: &Block| {
        a.identifier() == b.identifier()
            && a.labels
                .iter()
                .map(|l| l.as_str())
                .eq(b.labels.iter().map(|l| l.as_str()))
    };
    for s in o.body.into_inner() {
        let Structure::Block(o) = s else {
            base.body.0.push(s);
            continue;
        };
        let found = base.body.blocks_mut().find(|b| same(b, &o));
        match (o.identifier(), found) {
            ("key_provider" | "method", Some(b)) => {
                let items = (o.body.into_inner().into_iter())
                    .filter(|s| name(s) != "encrypted_metadata_alias")
                    .collect();
                replace(&mut b.body, items);
            }
            ("state" | "plan", Some(b)) => {
                warn_unencrypted(b, &o);
                merge_target(b, o)
            }
            ("remote_state_data_sources", Some(b)) => {
                for inner in o.body.into_inner() {
                    let found = match &inner {
                        Structure::Block(i) => b.body.blocks_mut().find(|b| same(b, i)),
                        Structure::Attribute(_) => None,
                    };
                    match (found, inner) {
                        (Some(b), Structure::Block(i)) => merge_target(b, i),
                        (_, inner) => b.body.0.push(inner),
                    }
                }
            }
            _ => base.body.0.push(o.into()),
        }
    }
}

/// OpenTofu lets an override switch a target to an `unencrypted` method (how encryption is
/// migrated away): kept, but said, unless either block enforces encryption (then refused later).
fn warn_unencrypted(base: &Block, o: &Block) {
    let attr = |b: &Block, k: &str| b.body.attributes().find(|a| a.key.as_str() == k).cloned();
    let method = attr(o, "method").map(|a| a.expr.to_string());
    let enforced = [base, o]
        .iter()
        .any(|b| attr(b, "enforced").is_some_and(|a| a.expr != Expression::Bool(false)));
    if method.is_some_and(|m| m.contains("method.unencrypted.")) && !enforced {
        tracing::warn!(
            "an override file sets encryption `{}` to an unencrypted method: OpenTofu then \
             writes it in plain text",
            o.identifier()
        );
    }
}

/// A target in both: the override's `method` (none when it sets none, which the parser then
/// refuses as OpenTofu does), `enforced` when either is, and the override's `fallback`, else
/// the base's.
fn merge_target(base: &mut Block, o: Block) {
    let is_true = |b: &Block| {
        b.body
            .attributes()
            .any(|a| a.key.as_str() == "enforced" && matches!(a.expr, Expression::Bool(true)))
    };
    let keep_enforced = is_true(base);
    let has_fallback = o.body.blocks().any(|b| b.identifier() == "fallback");
    base.body.0.retain(|s| match name(s) {
        "enforced" => keep_enforced,
        "fallback" => !has_fallback,
        _ => false,
    });
    let items =
        (o.body.into_inner().into_iter()).filter(|s| !(keep_enforced && name(s) == "enforced"));
    base.body.0.extend(items);
}

fn terraform_blocks(files: &mut [File]) -> impl Iterator<Item = &mut Block> {
    files
        .iter_mut()
        .flat_map(|f| f.body.0.iter_mut())
        .filter_map(|s| match s {
            Structure::Block(b) if b.identifier() == "terraform" => Some(b),
            _ => None,
        })
}

/// The first top-level block of `files` that `pred` accepts: (file, position).
fn find(files: &[File], pred: impl Fn(&Block) -> bool) -> Option<(usize, usize)> {
    files.iter().enumerate().find_map(|(f, file)| {
        let i = file
            .body
            .0
            .iter()
            .position(|s| matches!(s, Structure::Block(b) if pred(b)));
        i.map(|i| (f, i))
    })
}

fn block_mut(files: &mut [File], (f, i): (usize, usize)) -> &mut Block {
    match &mut files[f].body.0[i] {
        Structure::Block(b) => b,
        Structure::Attribute(_) => unreachable!("find returns blocks"),
    }
}

/// `block` as a new file of `path`'s: (file, position).
fn add(files: &mut Vec<File>, path: &Path, block: Block) -> (usize, usize) {
    files.push(File {
        path: path.to_path_buf(),
        body: Body(vec![block.into()]),
        lines: Lines::default(),
    });
    (files.len() - 1, 0)
}
