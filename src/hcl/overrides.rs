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

/// Merge the override file `body` (read from `path`) into `files`, the module's primary files.
/// What an override may add without a base (a default provider configuration, `terraform`
/// settings) goes into a file of its own, attributed to `path`, at the end of `files`.
pub(crate) fn merge(files: &mut Vec<File>, path: &Path, body: Body) -> Result<()> {
    let at = path.display().to_string();
    for (kind, summary, detail) in [
        (
            "backend",
            "Duplicate backend configuration",
            "Each override file may have only one backend configuration.",
        ),
        (
            "cloud",
            "Duplicate cloud configurations",
            "A module may have only one 'cloud' block configuring a cloud backend.",
        ),
    ] {
        let n = (body.blocks().filter(|b| b.identifier() == "terraform"))
            .flat_map(|t| t.body.blocks())
            .filter(|b| b.identifier() == kind)
            .count();
        if n > 1 {
            bail!("{at}: {summary}: {detail}");
        }
    }

    for structure in body.into_inner() {
        let o = match structure {
            Structure::Block(b) => b,
            Structure::Attribute(a) => bail!(
                "{at}: Unsupported argument: An argument named \"{}\" is not expected here.",
                a.key
            ),
        };
        let labels: Vec<String> = o.labels.iter().map(|l| l.as_str().to_string()).collect();
        let same = |b: &Block| {
            b.identifier() == o.identifier()
                && b.labels
                    .iter()
                    .map(|l| l.as_str())
                    .eq(labels.iter().map(String::as_str))
        };
        match (o.identifier(), labels.as_slice()) {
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
                let managed = kind == "resource";
                if merge_resource(block_mut(files, (f, i)), o, managed, &at)? {
                    // The provisioners are the override's now: their lines are not known.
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
                for s in o.body.into_inner() {
                    match s {
                        Structure::Attribute(a) if a.key.as_str() == "depends_on" => {
                            refuse_depends_on(&a, &at)?
                        }
                        // `enabled` is not merged.
                        Structure::Block(b) if b.identifier() == "lifecycle" => {}
                        Structure::Attribute(a)
                            if a.key.as_str() == "providers"
                                && matches!(&a.expr, Expression::Object(o) if o.is_empty()) => {}
                        s => items.push(s),
                    }
                }
                replace(&mut block_mut(files, base).body, items);
            }
            ("variable", [n]) => {
                let base = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: Missing base variable declaration to override: There is no \
                         variable named \"{n}\". An override file can only override a variable \
                         that was already declared in a primary configuration file."
                    )
                })?;
                refuse_conditions(&o.body, &at)?;
                replace(&mut block_mut(files, base).body, o.body.into_inner());
            }
            ("output", [n]) => {
                let base = find(files, same).ok_or_else(|| {
                    anyhow!(
                        "{at}: Missing base output definition to override: There is no output \
                         named \"{n}\". An override file can only override an output that was \
                         already defined in a primary configuration file."
                    )
                })?;
                refuse_conditions(&o.body, &at)?;
                let mut items = Vec::new();
                for s in o.body.into_inner() {
                    match s {
                        Structure::Attribute(a) if a.key.as_str() == "depends_on" => {
                            refuse_depends_on(&a, &at)?
                        }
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
            ("terraform", []) => merge_terraform(files, path, o)?,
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

/// OpenTofu refuses a `depends_on` in an override; an empty one sets nothing and is dropped.
fn refuse_depends_on(a: &hcl::Attribute, at: &str) -> Result<()> {
    match &a.expr {
        Expression::Array(deps) if deps.is_empty() => Ok(()),
        _ => bail!("{at}: Unsupported override: The depends_on argument may not be overridden."),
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

/// Merge an override `resource`, `data` or `ephemeral` block (`managed`: a resource) into its
/// base. Returns whether the override replaced the provisioners.
fn merge_resource(base: &mut Block, o: Block, managed: bool, at: &str) -> Result<bool> {
    let mut items = Vec::new();
    for s in o.body.into_inner() {
        match s {
            Structure::Attribute(a) if a.key.as_str() == "depends_on" => refuse_depends_on(&a, at)?,
            Structure::Block(lc) if lc.identifier() == "lifecycle" => {
                refuse_conditions(&lc.body, at)?;
                // Data and ephemeral resources merge nothing from `lifecycle`.
                if managed {
                    merge_lifecycle(&mut base.body, lc.body);
                }
            }
            s => items.push(s),
        }
    }
    let provisioners = items.iter().any(|s| name(s) == "provisioner");
    replace(&mut base.body, items);
    Ok(provisioners)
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
/// (directly in `body`).
fn refuse_conditions(body: &Body, at: &str) -> Result<()> {
    if let Some(b) = body.blocks().find(|b| {
        matches!(
            b.identifier(),
            "precondition" | "postcondition" | "validation"
        )
    }) {
        let t = b.identifier();
        bail!("{at}: Can't override {t} blocks: Override files cannot override \"{t}\" blocks.");
    }
    Ok(())
}

/// The `terraform` settings of an override: `required_version` and the backend (`backend` or
/// `cloud`, either replacing both) replace the base's; each `required_providers` entry replaces
/// the entry of that name. OpenTofu takes nothing else from an override file's `terraform` block.
fn merge_terraform(files: &mut Vec<File>, path: &Path, o: Block) -> Result<()> {
    let is = |id: &'static str| move |b: &Block| b.identifier() == id;
    // The first `terraform` block, added when the module has none.
    let target = |files: &mut Vec<File>| match find(files, is("terraform")) {
        Some(t) => t,
        None => add(files, path, Block::builder("terraform").build()),
    };
    for s in o.body.into_inner() {
        match s {
            Structure::Attribute(a) if a.key.as_str() == "required_version" => {
                for t in terraform_blocks(files) {
                    t.body.0.retain(|s| name(s) != "required_version");
                }
                let t = target(files);
                block_mut(files, t).body.0.push(a.into());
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
            Structure::Block(b) if b.identifier() == "encryption" => bail!(
                "{}: an `encryption` block in an override file is not supported yet: move it into \
                 the module's primary files.",
                path.display()
            ),
            _ => {}
        }
    }
    Ok(())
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
