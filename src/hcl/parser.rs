use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{bail, Context, Result};
use hcl::edit::visit::Visit;

use crate::config::types::*;

/// Parse a single HCL file into a partial WorkspaceConfig.
pub fn parse_hcl(content: &str, file_path: &Path) -> Result<WorkspaceConfig> {
    let (body, lines) = hcl_body(content, file_path)?;
    parse_hcl_body(body, file_path, &lines)
}

/// Where the blocks of a file start (1-based lines; empty for JSON, which has none).
#[derive(Debug, Default)]
pub(crate) struct Lines {
    /// The line of each top-level structure.
    pub blocks: Vec<usize>,
    /// The lines of the `provisioner` blocks directly inside each top-level block, in order.
    pub provisioners: Vec<Vec<usize>>,
}

/// Parse HCL source into a body, with the lines its blocks start at.
pub(crate) fn hcl_body(content: &str, file_path: &Path) -> Result<(hcl::Body, Lines)> {
    use hcl::edit::Span;
    let (mut body, content) = parse_repeated_keys::<hcl::edit::structure::Body>(content)
        .and_then(|(b, c)| Ok((exact_literals(b, |v, b| v.visit_body(b))?, c)))
        .with_context(|| format!("Failed to parse HCL in: {}", file_path.display()))?;
    hcl::edit::visit_mut::VisitMut::visit_body_mut(&mut FlushHeredocs, &mut body);
    let line = |s: &dyn Span| {
        s.span()
            .map_or(0, |r| content[..r.start].matches('\n').count() + 1)
    };
    let lines = Lines {
        blocks: body.iter().map(|s| line(s)).collect(),
        provisioners: (body.iter())
            .map(|s| match s.as_block() {
                Some(b) => (b.body.iter())
                    .filter_map(|i| i.as_block())
                    .filter(|i| i.ident.as_str() == "provisioner")
                    .map(|i| line(i))
                    .collect(),
                None => Vec::new(),
            })
            .collect(),
    };
    Ok((body.into(), lines))
}

/// Where a top-level block is: its file and line, and the lines of its provisioners.
struct At<'a> {
    file: &'a str,
    line: usize,
    provisioners: &'a [usize],
}

impl At<'_> {
    fn location(&self) -> SourceLocation {
        self.location_at(self.line)
    }

    fn location_at(&self, line: usize) -> SourceLocation {
        SourceLocation {
            file: self.file.to_string(),
            line,
            column: 0,
            config_type: ConfigType::Hcl,
        }
    }

    /// The `n`th provisioner block's location (the block's own line in JSON: none).
    fn provisioner(&self, n: usize) -> SourceLocation {
        self.location_at(self.provisioners.get(n).copied().unwrap_or(self.line))
    }

    /// The same file and line, for a block nested in this one (no provisioner lines).
    fn nested(&self) -> At<'_> {
        At {
            file: self.file,
            line: self.line,
            provisioners: &[],
        }
    }
}

// ─── Flush heredocs ─────────────────────────────────────────────────────────

/// Dedents every flush heredoc (`<<-`) as hclsyntax does, which hcl-edit does differently:
/// hclsyntax removes the indent after the `~` strip markers have trimmed the lines next to
/// them (a line a marker empties counts as unindented, and a line after a marker that took
/// its newline does not start a line), and from the lines inside directives too.
struct FlushHeredocs;

impl hcl::edit::visit_mut::VisitMut for FlushHeredocs {
    fn visit_heredoc_template_mut(&mut self, node: &mut hcl::edit::template::HeredocTemplate) {
        hcl::edit::visit_mut::visit_heredoc_template_mut(self, node);
        if let Some(n) = node.indent() {
            flush_heredoc(&mut node.template, n);
        }
    }
}

/// `template` as hclsyntax's flush heredoc gives it, from hcl-edit's, which removed `indent`
/// from the lines starting its top-level literals.
// shortcut: hcl-edit's dedent is undone with spaces, so where markers keep the indent a tab
// in it shows as a space and a line of only the indent as empty; read the heredoc's source
// text instead if that shows up.
fn flush_heredoc(template: &mut hcl::edit::template::Template, indent: usize) {
    use hcl::edit::template::{Directive, Element, Template};

    /// hclsyntax's tokens of `t` in order: a literal line after strip markers, or `None` for
    /// an interpolation or directive marker. `strip`: the enclosing markers next to `t`.
    fn tokens(t: &Template, strip: (bool, bool), out: &mut Vec<Option<String>>) {
        let strips = |e: &Element| match e {
            Element::Literal(_) => (false, false),
            Element::Interpolation(i) => (i.strip.strip_start(), i.strip.strip_end()),
            Element::Directive(d) => match &**d {
                Directive::If(d) => (
                    d.if_expr.strip.strip_start(),
                    d.endif_expr.strip.strip_end(),
                ),
                Directive::For(d) => (
                    d.for_expr.strip.strip_start(),
                    d.endfor_expr.strip.strip_end(),
                ),
            },
        };
        let elements: Vec<&Element> = t.iter().collect();
        for (i, e) in elements.iter().enumerate() {
            match e {
                Element::Literal(lit) => {
                    let before = i.checked_sub(1).map_or(strip.0, |p| strips(elements[p]).1);
                    let after = elements.get(i + 1).map_or(strip.1, |n| strips(n).0);
                    let lines = line_tokens(lit);
                    let last = lines.len() - 1;
                    for (j, line) in lines.into_iter().enumerate() {
                        let line = if j == 0 && before {
                            line.trim_start()
                        } else {
                            line
                        };
                        let line = if j == last && after {
                            line.trim_end()
                        } else {
                            line
                        };
                        out.push(Some(line.to_string()));
                    }
                }
                Element::Interpolation(_) => out.push(None),
                Element::Directive(d) => match &**d {
                    Directive::If(d) => {
                        out.push(None);
                        let then_end = match &d.else_expr {
                            Some(e) => e.strip.strip_start(),
                            None => d.endif_expr.strip.strip_start(),
                        };
                        let then_strip = (d.if_expr.strip.strip_end(), then_end);
                        tokens(&d.if_expr.template, then_strip, out);
                        if let Some(e) = &d.else_expr {
                            out.push(None);
                            let end = d.endif_expr.strip.strip_start();
                            tokens(&e.template, (e.strip.strip_end(), end), out);
                        }
                        out.push(None);
                    }
                    Directive::For(d) => {
                        out.push(None);
                        let body_strip = (
                            d.for_expr.strip.strip_end(),
                            d.endfor_expr.strip.strip_start(),
                        );
                        tokens(&d.for_expr.template, body_strip, out);
                        out.push(None);
                    }
                },
            }
        }
    }

    /// Removes `least` characters from the tokens `starts` (by position, counted in `at`).
    fn dedent(t: &mut Template, least: usize, starts: &HashSet<usize>, at: &mut usize) {
        for e in t.iter_mut() {
            match e {
                Element::Literal(lit) => {
                    let text: String = line_tokens(lit)
                        .into_iter()
                        .map(|line| {
                            let line = match starts.contains(at) {
                                true => line.chars().skip(least).collect(),
                                false => line.to_string(),
                            };
                            *at += 1;
                            line
                        })
                        .collect();
                    *lit.as_mut() = text;
                }
                Element::Interpolation(_) => *at += 1,
                Element::Directive(d) => match &mut **d {
                    Directive::If(d) => {
                        *at += 1;
                        dedent(&mut d.if_expr.template, least, starts, at);
                        if let Some(e) = &mut d.else_expr {
                            *at += 1;
                            dedent(&mut e.template, least, starts, at);
                        }
                        *at += 1;
                    }
                    Directive::For(d) => {
                        *at += 1;
                        dedent(&mut d.for_expr.template, least, starts, at);
                        *at += 1;
                    }
                },
            }
        }
    }

    // Undo hcl-edit's dedent (`Template::dedent`): the same lines get the indent back, a line
    // it emptied before an interpolation or directive too (that was its indent).
    let mut skip_first = false;
    for i in 0..template.len() {
        let next_is_literal = matches!(template.get(i + 1), None | Some(Element::Literal(_)));
        let Some(Element::Literal(lit)) = template.get_mut(i) else {
            skip_first = true;
            continue;
        };
        let pieces: Vec<&str> = lit.split('\n').collect();
        let last = pieces.len() - 1;
        let text = (pieces.iter().enumerate())
            .map(|(j, line)| {
                let keep = j == 0 && skip_first;
                match !keep && (!line.is_empty() || (j == last && !next_is_literal)) {
                    true => format!("{}{line}", " ".repeat(indent)),
                    false => line.to_string(),
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        skip_first = !text.ends_with('\n');
        *lit.as_mut() = text;
    }

    // hclsyntax's flushHeredocTemplateParts: the least indent of the tokens starting a line
    // (an interpolation or directive there has none; a blank line does not count).
    let mut toks = Vec::new();
    tokens(template, (false, false), &mut toks);
    let (mut least, mut starts, mut newline) = (usize::MAX, HashSet::new(), true);
    for (i, tok) in toks.iter().enumerate() {
        if std::mem::take(&mut newline) {
            match tok {
                Some(v) if v.trim_start().is_empty() && v.ends_with('\n') => {}
                Some(v) => {
                    least = least.min(v.chars().count() - v.trim_start().chars().count());
                    starts.insert(i);
                }
                None => least = 0,
            }
        }
        newline = tok.as_ref().is_some_and(|v| v.ends_with('\n'));
    }
    // Removed from those lines before the markers trim (none trims a line's start: what
    // precedes a line start is a newline).
    if least != usize::MAX {
        dedent(template, least, &starts, &mut 0);
    }
}

/// A literal's lines as hclsyntax's heredoc scanner makes them tokens, each with its newline;
/// an empty literal is one empty token.
fn line_tokens(s: &str) -> Vec<&str> {
    match s.is_empty() {
        true => vec![""],
        false => s.split_inclusive('\n').collect(),
    }
}

/// Parse an hcl::Body into a partial WorkspaceConfig.
///
/// This is the core block-iteration logic shared by both HCL and JSON parsers.
/// The JSON parser builds an `hcl::Body` programmatically and feeds it here.
pub(crate) fn parse_hcl_body(
    body: hcl::Body,
    file_path: &Path,
    lines: &Lines,
) -> Result<WorkspaceConfig> {
    let mut workspace = WorkspaceConfig::default();
    let file_str = file_path.to_string_lossy().to_string();

    for (i, structure) in body.into_inner().into_iter().enumerate() {
        let at = At {
            file: &file_str,
            line: lines.blocks.get(i).copied().unwrap_or(0),
            provisioners: lines.provisioners.get(i).map_or(&[], Vec::as_slice),
        };
        match structure {
            hcl::Structure::Block(block) => {
                let ident = block.identifier().to_string();
                let ctx = || format!("{}: in {} block", file_str, block_label(&block));
                match ident.as_str() {
                    "terraform" => {
                        let settings = parse_terraform_block(&block).with_context(ctx)?;
                        crate::hcl::merge_terraform_settings(
                            &mut workspace.terraform_settings,
                            Some(settings),
                        )
                        .with_context(ctx)?;
                    }
                    "provider" => {
                        if let Some(provider) =
                            parse_provider_block(&block, &file_str).with_context(ctx)?
                        {
                            workspace.providers.push(provider);
                        }
                    }
                    "resource" => {
                        if let Some(resource) =
                            parse_resource_block(&block, &at).with_context(ctx)?
                        {
                            workspace.resources.push(resource);
                        }
                    }
                    "data" => {
                        if let Some(data) = parse_resource_block(&block, &at).with_context(ctx)? {
                            workspace.data_sources.push(data);
                        }
                    }
                    "ephemeral" => {
                        if let Some(e) = parse_resource_block(&block, &at).with_context(ctx)? {
                            workspace.ephemerals.push(e);
                        }
                    }
                    "variable" => {
                        if let Some(var) = parse_variable_block(&block).with_context(ctx)? {
                            workspace.variables.push(var);
                        }
                    }
                    "output" => {
                        if let Some(out) = parse_output_block(&block).with_context(ctx)? {
                            workspace.outputs.push(out);
                        }
                    }
                    "module" => {
                        if let Some(module) = parse_module_block(&block).with_context(ctx)? {
                            workspace.modules.push(module);
                        }
                    }
                    "locals" => {
                        let locals = parse_locals_block(&block).with_context(ctx)?;
                        workspace.locals.extend(locals);
                    }
                    "moved" => workspace
                        .moved
                        .push(parse_moved_block(&block).with_context(ctx)?),
                    "removed" => workspace
                        .removed
                        .push(parse_removed_block(&block, &at).with_context(ctx)?),
                    "check" => workspace
                        .checks
                        .push(parse_check_block(&block, &at).with_context(ctx)?),
                    "import" => workspace
                        .imports
                        .push(parse_import_block(&block, &at).with_context(ctx)?),
                    other => bail!("{}: unknown top-level block type `{}`", file_str, other),
                }
            }
            hcl::Structure::Attribute(attr) => {
                bail!(
                    "{}: unexpected top-level attribute `{}` (attributes must be inside a block)",
                    file_str,
                    attr.key
                );
            }
        }
    }

    Ok(workspace)
}

fn block_label(block: &hcl::Block) -> String {
    let mut s = block.identifier().to_string();
    for l in block.labels() {
        s.push_str(&format!(" \"{}\"", l.as_str()));
    }
    s
}

// ─── Block Parsers ───────────────────────────────────────────────────────────

fn parse_terraform_block(block: &hcl::Block) -> Result<TerraformSettings> {
    let mut settings = TerraformSettings::default();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Block(inner_block) => {
                let ident = inner_block.identifier().to_string();
                match ident.as_str() {
                    "required_providers" => {
                        for attr_structure in inner_block.body().iter() {
                            if let hcl::Structure::Attribute(attr) = attr_structure {
                                let name = attr.key.to_string();
                                let req = parse_required_provider(&name, &attr.expr)?;
                                settings.required_providers.insert(name, req);
                            }
                        }
                    }
                    "backend" | "cloud" if settings.backend.is_some() => {
                        bail!("only one backend or cloud block is allowed in a configuration")
                    }
                    "backend" => {
                        settings.backend = Some(parse_backend_block(inner_block));
                        settings.backend_settings = Some(block_json(inner_block.body()));
                    }
                    // HCP Terraform: read for import only, as a backend (design 0008, 3.2).
                    "cloud" => {
                        let json = block_json(inner_block.body());
                        let text = |k: &str| json.get(k).and_then(|v| v.as_str()).map(String::from);
                        let ws = json.get("workspaces").and_then(|w| w.as_object());
                        settings.cloud = Some(CloudConfig {
                            organization: text("organization"),
                            hostname: text("hostname"),
                            token: text("token"),
                            workspaces: ws.map(|w| CloudWorkspaces {
                                name: w.get("name").and_then(|v| v.as_str()).map(String::from),
                                tags: (w.get("tags").and_then(|t| t.as_array()))
                                    .map(|t| {
                                        t.iter()
                                            .filter_map(|v| v.as_str().map(String::from))
                                            .collect()
                                    })
                                    .unwrap_or_default(),
                                project: w
                                    .get("project")
                                    .and_then(|v| v.as_str())
                                    .map(String::from),
                            }),
                        });
                        settings.backend = Some(BackendConfig::Other {
                            backend_type: "cloud".to_string(),
                            settings: Default::default(),
                            non_literal: non_literal_args(inner_block.body()),
                        });
                        settings.backend_settings = Some(json);
                    }
                    // Accepted and not sent: providers get the all-null value, as before. It
                    // only feeds a provider's User-Agent.
                    "provider_meta" => settings.provider_meta = true,
                    "encryption" if settings.encryption.is_some() => {
                        bail!("Duplicate encryption configuration: only one encryption block is allowed")
                    }
                    "encryption" => {
                        settings.encryption = Some(
                            parse_encryption_block(inner_block).context("terraform.encryption")?,
                        )
                    }
                    // Unknown blocks may change where state is kept: ignoring one could plan
                    // against the wrong (empty) state.
                    other => {
                        return Err(crate::state::error::Refused::error(
                            "unsupported",
                            format!("terraform.{other} blocks are not supported by oxid"),
                        ))
                    }
                }
            }
            hcl::Structure::Attribute(attr) => match attr.key.as_str() {
                "required_version" => {
                    settings.required_version = Some(expr_to_string(&attr.expr));
                }
                // tf.json gives `provider_meta` as an attribute (see the block form above).
                "provider_meta" => settings.provider_meta = true,
                other => bail!("terraform.{other} is not supported by oxid"),
            },
        }
    }

    Ok(settings)
}

/// `terraform { encryption { ... } }`: kept as written, evaluated (if ever) where state is
/// decrypted.
fn parse_encryption_block(block: &hcl::Block) -> Result<EncryptionConfig> {
    let mut enc = EncryptionConfig::default();
    let mut seen_remote = false;
    let once = |slot: &mut Option<EncryptionTarget>, b: &hcl::Block| {
        if slot.is_some() {
            bail!("only one `{}` block is allowed", b.identifier());
        }
        let enforced = matches!(b.identifier(), "state" | "plan");
        *slot =
            Some(parse_encryption_target(b, enforced).with_context(|| b.identifier().to_string())?);
        Ok(())
    };
    for structure in block.body().iter() {
        let b = match structure {
            hcl::Structure::Block(b) => b,
            hcl::Structure::Attribute(a) => bail!("unknown argument `{}`", a.key()),
        };
        match b.identifier() {
            kind @ ("key_provider" | "method") => {
                let [t, n] = b.labels() else {
                    bail!("a `{kind}` block needs two labels, its type and its name");
                };
                let parsed = EncryptionBlock {
                    kind: t.as_str().to_string(),
                    name: n.as_str().to_string(),
                    config: parse_body_map(b).with_context(|| format!("{kind}.{}", t.as_str()))?,
                };
                match kind {
                    "key_provider" => enc.key_providers.push(parsed),
                    _ => enc.methods.push(parsed),
                }
            }
            "state" => once(&mut enc.state, b)?,
            "plan" => once(&mut enc.plan, b)?,
            "remote_state_data_sources" if seen_remote => {
                bail!("Duplicate remote_state_data_sources block")
            }
            "remote_state_data_sources" => {
                seen_remote = true;
                for inner in b.body().iter() {
                    match inner {
                        hcl::Structure::Block(d) if d.identifier() == "default" => {
                            once(&mut enc.remote_state_default, d)?
                        }
                        hcl::Structure::Block(d)
                            if d.identifier() == "remote_state_data_source" =>
                        {
                            let [address] = d.labels() else {
                                bail!(
                                    "a `remote_state_data_source` block needs one label, its \
                                     address"
                                );
                            };
                            let target = parse_encryption_target(d, false).with_context(|| {
                                format!("remote_state_data_source \"{}\"", address.as_str())
                            })?;
                            enc.remote_state_data_sources
                                .push((address.as_str().to_string(), target));
                        }
                        hcl::Structure::Block(d) => {
                            bail!(
                                "remote_state_data_sources: unexpected `{}` block",
                                d.identifier()
                            )
                        }
                        hcl::Structure::Attribute(a) => {
                            bail!("remote_state_data_sources: unknown argument `{}`", a.key())
                        }
                    }
                }
            }
            other => bail!("unexpected `{other}` block"),
        }
    }
    Ok(enc)
}

/// A `state`, `plan`, `default` or `remote_state_data_source` block, or a `fallback` in one.
/// `enforced`: whether `enforced` may be set (`state` and `plan` only, as in OpenTofu).
fn parse_encryption_target(block: &hcl::Block, enforced: bool) -> Result<EncryptionTarget> {
    let mut target = EncryptionTarget {
        method: None,
        enforced: false,
        fallback: None,
    };
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(a) => match a.key() {
                // tf.json may write the reference as a plain string, as OpenTofu reads it.
                "method" => {
                    target.method = Some(match a.expr() {
                        hcl::Expression::String(s) => parse_expression_str(s)?,
                        e => hcl_expr_to_expression(e)?,
                    })
                }
                "enforced" if enforced => {
                    target.enforced = constant_bool(a.expr(), "encryption", "enforced")?
                }
                other => bail!(
                    "Unsupported argument: An argument named \"{other}\" is not expected here."
                ),
            },
            hcl::Structure::Block(b) if b.identifier() == "fallback" => {
                if target.fallback.is_some() {
                    bail!("only one `fallback` block is allowed");
                }
                let fallback = parse_encryption_target(b, false).context("fallback")?;
                target.fallback = Some(Box::new(fallback));
            }
            hcl::Structure::Block(b) => bail!("unexpected `{}` block", b.identifier()),
        }
    }
    Ok(target)
}

/// A block's arguments and nested blocks as an argument map (nested blocks as maps, as in a
/// resource).
fn parse_body_map(block: &hcl::Block) -> Result<HashMap<String, Expression>> {
    let mut config = HashMap::new();
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let expr = hcl_expr_to_expression(&attr.expr)
                    .with_context(|| format!("in argument `{}`", attr.key))?;
                config.insert(attr.key.to_string(), expr);
            }
            hcl::Structure::Block(inner) => add_nested_block(&mut config, inner, block.body())?,
        }
    }
    Ok(config)
}

/// Whether `e` is a constant written out: no reference, call or interpolation anywhere.
fn is_literal(e: &Expression) -> bool {
    let mut literal = true;
    e.walk(&mut |x| match x {
        Expression::Literal(v) => {
            let mut keys = Vec::new();
            crate::config::loader::template_keys(v, &mut keys);
            literal &= keys.is_empty();
        }
        Expression::Template(parts) => {
            literal &= parts.iter().all(|p| matches!(p, TemplatePart::Literal(_)))
        }
        // `-1`: its operand decides.
        Expression::UnaryOp { .. } => {}
        _ => literal = false,
    });
    literal
}

fn parse_backend_block(block: &hcl::Block) -> BackendConfig {
    let backend_type = block
        .labels()
        .first()
        .map(|l| l.as_str().to_string())
        .unwrap_or_default();

    let mut attrs: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    // The arguments written as expressions (`bucket = var.b`): their text is not their value.
    let mut non_literal = Vec::new();
    let literal = |e: &hcl::Expression| hcl_expr_to_expression(e).is_ok_and(|e| is_literal(&e));
    for structure in block.body().iter() {
        match structure {
            // The s3 backend's `assume_role = { role_arn = ... }` (OpenTofu 1.6+): kept as
            // `role_arn`, which state import refuses rather than ignores.
            hcl::Structure::Attribute(attr) if attr.key.as_str() == "assume_role" => {
                let arn = match &attr.expr {
                    hcl::Expression::Object(o) => o
                        .iter()
                        .find(|(k, _)| k.to_string().trim_matches('"') == "role_arn")
                        .map(|(_, v)| (expr_to_string(v), literal(v))),
                    _ => None,
                };
                let (arn, is_literal) = arn.unwrap_or_else(|| ("(assume_role)".to_string(), true));
                if !is_literal && !attrs.contains_key("role_arn") {
                    non_literal.push("role_arn".to_string());
                }
                attrs.entry("role_arn".to_string()).or_insert(arn);
            }
            hcl::Structure::Attribute(attr) => {
                let key = attr.key.to_string();
                non_literal.retain(|k| *k != key);
                if !literal(&attr.expr) {
                    non_literal.push(key.clone());
                }
                attrs.insert(key, expr_to_string(&attr.expr));
            }
            // The block form, which OpenTofu refuses, is refused for import too.
            hcl::Structure::Block(b) if b.identifier() == "assume_role" => {
                let arn = (b.body().attributes())
                    .find(|a| a.key.as_str() == "role_arn")
                    .map_or_else(
                        || "(assume_role block)".to_string(),
                        |a| expr_to_string(&a.expr),
                    );
                attrs.entry("role_arn".to_string()).or_insert(arn);
            }
            hcl::Structure::Block(_) => {}
        }
    }

    // Nested arguments written as expressions too (`endpoints { s3 = var.e }`).
    for arg in non_literal_args(block.body()) {
        if !non_literal.contains(&arg) {
            non_literal.push(arg);
        }
    }
    match backend_type.as_str() {
        "s3" => BackendConfig::S3 {
            bucket: attrs.remove("bucket").unwrap_or_default(),
            key: attrs.remove("key").unwrap_or_default(),
            region: attrs.remove("region"),
            dynamodb_table: attrs.remove("dynamodb_table"),
            role_arn: attrs.remove("role_arn"),
            endpoint: attrs.remove("endpoint"),
            profile: attrs.remove("profile"),
            assume_role: None,
            assume_role_with_web_identity: None,
            workspace_key_prefix: None,
            use_path_style: false,
            sts_endpoint: None,
            non_literal,
        },
        "local" => BackendConfig::Local {
            path: attrs.remove("path"),
            non_literal,
        },
        // Its settings are in `TerraformSettings::backend_settings`.
        _ => BackendConfig::Other {
            backend_type,
            settings: Default::default(),
            non_literal: non_literal_args(block.body()),
        },
    }
}

/// A block body's literal arguments and nested blocks as JSON (a repeated block: the last).
fn block_json(body: &hcl::Body) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::new();
    for structure in body.iter() {
        match structure {
            hcl::Structure::Attribute(attr) => match hcl_expr_to_expression(&attr.expr) {
                Ok(e @ Expression::Literal(_)) if is_literal(&e) => {
                    if let Expression::Literal(v) = e {
                        out.insert(attr.key.to_string(), v.to_json());
                    }
                }
                _ => {}
            },
            hcl::Structure::Block(b) => {
                out.insert(
                    b.identifier().to_string(),
                    serde_json::Value::Object(block_json(b.body())),
                );
            }
        }
    }
    out
}

/// The arguments of a block body (nested blocks' as `block.arg`) that are expressions.
fn non_literal_args(body: &hcl::Body) -> Vec<String> {
    let literal = |e: &hcl::Expression| hcl_expr_to_expression(e).is_ok_and(|e| is_literal(&e));
    let mut out = Vec::new();
    for structure in body.iter() {
        match structure {
            hcl::Structure::Attribute(attr) if !literal(&attr.expr) => {
                out.push(attr.key.to_string())
            }
            hcl::Structure::Attribute(_) => {}
            hcl::Structure::Block(b) => out.extend(
                non_literal_args(b.body())
                    .into_iter()
                    .map(|a| format!("{}.{a}", b.identifier())),
            ),
        }
    }
    out
}

fn parse_required_provider(name: &str, expr: &hcl::Expression) -> Result<RequiredProvider> {
    let mut source = String::new();
    let mut version = None;
    let mut configuration_aliases = Vec::new();

    match expr {
        hcl::Expression::Object(obj) => {
            for (key_expr, value_expr) in obj {
                let key = object_key_to_string(key_expr)?;
                match key.as_str() {
                    "source" => source = expr_to_string(value_expr),
                    "version" => version = Some(expr_to_string(value_expr)),
                    "configuration_aliases" => {
                        configuration_aliases = expr_to_string_list(value_expr)
                            .with_context(|| format!("required_providers.{name}"))?
                    }
                    other => bail!("required_providers.{name}: unknown argument `{other}`"),
                }
            }
        }
        // Legacy form: `aws = "~> 5.0"` is a version constraint only.
        hcl::Expression::String(v) => version = Some(v.clone()),
        other => bail!(
            "required_providers.{}: expected an object or a version string, got `{}`",
            name,
            other
        ),
    }
    if source.is_empty() {
        source = format!("hashicorp/{}", name);
    }
    // OpenTofu refuses a `v` prefix on provider versions (modules allow it).
    let v_prefixed = |c: &str| {
        let c = c.trim_start_matches(|ch: char| "~><=! ".contains(ch));
        c.starts_with('v')
    };
    if let Some(v) = version.as_deref().filter(|v| v.split(',').any(v_prefixed)) {
        bail!(
            "required_providers.{name}: invalid version constraint \"{v}\": a \"v\" prefix \
             should not be used when specifying versions"
        );
    }

    Ok(RequiredProvider {
        source,
        version,
        configuration_aliases,
    })
}

fn parse_provider_block(block: &hcl::Block, file: &str) -> Result<Option<ProviderConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut alias = None;
    let mut for_each = None;
    let mut config = HashMap::new();
    let mut block_paths = HashSet::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                if key == "alias" {
                    alias = Some(expr_to_string(&attr.expr));
                } else if key == "for_each" {
                    for_each = Some(hcl_expr_to_expression(&attr.expr)?);
                } else {
                    config.insert(key.to_string(), hcl_expr_to_expression(&attr.expr)?);
                }
            }
            // Nested provider blocks (e.g. aws `default_tags {}`, `assume_role {}`)
            hcl::Structure::Block(inner) => {
                add_nested_block(&mut config, inner, block.body())?;
                collect_block_paths(inner, "", &mut block_paths);
            }
        }
    }

    if for_each.is_some() && alias.is_none() {
        bail!(
            "provider \"{name}\": Alias required when using \"for_each\": The for_each \
             argument is allowed only for provider configurations with an alias."
        );
    }

    Ok(Some(ProviderConfig {
        name: name.clone(),
        source: format!("hashicorp/{}", name),
        version_constraint: None,
        alias,
        for_each,
        config,
        block_paths: (!file.ends_with(".json")).then_some(block_paths),
    }))
}

/// A `resource`, `data` or `ephemeral` block.
fn parse_resource_block(block: &hcl::Block, at: &At) -> Result<Option<ResourceConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.len() != 2 {
        bail!(
            "a `{}` block needs two labels, its type and its name",
            block.identifier()
        );
    }

    parse_resource_body(block, labels[0].clone(), labels[1].clone(), at)
}

fn parse_resource_body(
    block: &hcl::Block,
    resource_type: String,
    name: String,
    at: &At,
) -> Result<Option<ResourceConfig>> {
    let kind = block.identifier();
    let mut provider_ref = None;
    let mut count = None;
    let mut for_each = None;
    let mut depends_on = Vec::new();
    let mut lifecycle = LifecycleConfig::default();
    let mut seen_lifecycle = false;
    let mut attributes = HashMap::new();
    let mut block_paths = HashSet::new();
    let mut provisioners = Vec::new();
    let mut connection = None;
    // Only a managed resource takes provisioners and a connection, as in OpenTofu.
    let meta_block = |ident: &str| match kind {
        "ephemeral" => anyhow::anyhow!(
            "Invalid configuration block for ephemeral resource: The block type \"{ident}\" \
             cannot be used in ephemeral resources. This is meant to be used strictly in \
             \"resource\" blocks."
        ),
        _ => anyhow::anyhow!(
            "Unsupported block type: Blocks of type \"{ident}\" are not expected here."
        ),
    };

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                let expr = || {
                    hcl_expr_to_expression(&attr.expr)
                        .with_context(|| format!("in attribute `{}`", key))
                };
                match key {
                    "provider" => provider_ref = Some(expr_to_string(&attr.expr)),
                    "count" => count = Some(expr()?),
                    "for_each" => for_each = Some(expr()?),
                    "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                    // tf.json can deliver these as attributes rather than blocks
                    "dynamic" => bail!("`dynamic` must be a block"),
                    "provisioner" | "connection" => bail!(
                        "Unsupported argument: An argument named \"{key}\" is not expected \
                         here. Did you mean to define a block of type \"{key}\"?"
                    ),
                    _ => {
                        attributes.insert(key.to_string(), expr()?);
                    }
                }
            }
            hcl::Structure::Block(inner_block) => match inner_block.identifier() {
                "lifecycle" if seen_lifecycle => bail!("only one lifecycle block is allowed"),
                "lifecycle" => {
                    seen_lifecycle = true;
                    // `destroy` is a managed resource's only, as in OpenTofu.
                    let destroy = inner_block
                        .body()
                        .attributes()
                        .any(|a| a.key() == "destroy");
                    if block.identifier() == "data" && destroy {
                        bail!(
                            "Unsupported argument: An argument named \"destroy\" is not expected here (in a data block's lifecycle)."
                        );
                    }
                    // An ephemeral resource's lifecycle takes conditions and `enabled` only.
                    if let Some(a) = (inner_block.body().attributes())
                        .find(|a| kind == "ephemeral" && a.key() != "enabled")
                    {
                        bail!(
                            "Invalid lifecycle configuration for ephemeral resource: The \
                             lifecycle argument \"{}\" cannot be used in ephemeral resources. \
                             This is meant to be used strictly in \"resource\" blocks.",
                            a.key()
                        );
                    }
                    lifecycle = parse_lifecycle_block(inner_block)?
                }
                ident @ ("provisioner" | "connection") if kind != "resource" => {
                    return Err(meta_block(ident))
                }
                "provisioner" => {
                    let location = at.provisioner(provisioners.len());
                    provisioners.push(parse_provisioner_block(inner_block, location)?)
                }
                "connection" if connection.is_some() => bail!(
                    "Duplicate connection block: This resource already has a connection block."
                ),
                "connection" => connection = Some(connection_config(parse_body_map(inner_block)?)),
                "dynamic"
                    if inner_block.labels().first().is_some_and(|l| {
                        ["lifecycle", "provisioner", "connection"].contains(&l.as_str())
                    }) =>
                {
                    bail!("dynamic blocks cannot generate meta-argument blocks")
                }
                _ => {
                    add_nested_block(&mut attributes, inner_block, block.body())?;
                    collect_block_paths(inner_block, "", &mut block_paths);
                }
            },
        }
    }

    Ok(Some(ResourceConfig {
        resource_type,
        name,
        provider_ref,
        count,
        for_each,
        depends_on,
        lifecycle,
        attributes,
        block_paths,
        provisioners,
        connection,
        source_location: Some(at.location()),
    }))
}

/// A `provisioner "type" { ... }` block. Types OpenTofu removed or never had are refused here,
/// as OpenTofu refuses them at init; the others are kept, refused only by a plan that would
/// run one oxid cannot.
fn parse_provisioner_block(
    block: &hcl::Block,
    location: SourceLocation,
) -> Result<ProvisionerConfig> {
    let provisioner_type = match block.labels() {
        [t] => t.as_str().to_string(),
        _ => bail!("a provisioner block needs one label, its type"),
    };
    match provisioner_type.as_str() {
        "local-exec" | "remote-exec" | "file" => {}
        t @ ("chef" | "habitat" | "puppet" | "salt-masterless") => bail!(
            "The \"{t}\" provisioner has been removed: The \"{t}\" provisioner is deprecated \
             and has been removed from OpenTofu."
        ),
        t => bail!(
            "Missing required provisioner plugin: This configuration requires provisioner \
             plugin \"{t}\", which isn't available (oxid has local-exec, remote-exec and file)."
        ),
    }
    let what = format!("provisioner \"{provisioner_type}\"");
    // `when = destroy`; quoted keywords are OpenTofu 0.11's form, still accepted (and the only
    // form in tf.json).
    let keyword = |e: &hcl::Expression| match e {
        hcl::Expression::Variable(v) => Some(v.to_string()),
        hcl::Expression::String(s) => Some(s.clone()),
        _ => None,
    };
    let mut when = ProvisionerWhen::Create;
    let mut on_failure = OnFailure::Fail;
    let mut config = HashMap::new();
    let mut connection = None;
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => match attr.key() {
                "when" => {
                    when = match keyword(attr.expr()).as_deref() {
                        Some("create") => ProvisionerWhen::Create,
                        Some("destroy") => ProvisionerWhen::Destroy,
                        _ => bail!(
                            "{what}: Invalid \"when\" keyword: The \"when\" argument requires one \
                             of the following keywords: create or destroy."
                        ),
                    }
                }
                "on_failure" => {
                    on_failure = match keyword(attr.expr()).as_deref() {
                        Some("fail") => OnFailure::Fail,
                        Some("continue") => OnFailure::Continue,
                        _ => bail!(
                            "{what}: Invalid \"on_failure\" keyword: The \"on_failure\" argument \
                             requires one of the following keywords: continue or fail."
                        ),
                    }
                }
                key => {
                    let expr = hcl_expr_to_expression(attr.expr())
                        .with_context(|| format!("{what}: in argument `{key}`"))?;
                    config.insert(key.to_string(), expr);
                }
            },
            hcl::Structure::Block(inner) => match inner.identifier() {
                "connection" if connection.is_some() => bail!(
                    "{what}: Duplicate connection block: This provisioner already has a \
                     connection block."
                ),
                "connection" => {
                    connection = Some(connection_config(
                        parse_body_map(inner).context(what.clone())?,
                    ))
                }
                "lifecycle" => bail!(
                    "{what}: Reserved block type name in provisioner block: The block type name \
                     \"lifecycle\" is reserved for use by OpenTofu in a future version."
                ),
                other => bail!(
                    "{what}: Unsupported block type: Blocks of type \"{other}\" are not \
                     expected here."
                ),
            },
        }
    }
    Ok(ProvisionerConfig {
        provisioner_type,
        config,
        when,
        on_failure,
        connection,
        location: Some(location),
    })
}

/// A `connection` block's arguments, its `type` apart.
fn connection_config(mut settings: HashMap<String, Expression>) -> ConnectionConfig {
    ConnectionConfig {
        kind: settings.remove("type"),
        settings,
    }
}

/// Record the dotted path of `block` and of the blocks nested in it; a `dynamic "x"` block
/// counts as an `x` block with the body of its `content`.
fn collect_block_paths(block: &hcl::Block, prefix: &str, out: &mut HashSet<String>) {
    let content = block.body().blocks().find(|b| b.identifier() == "content");
    let (name, body) = match (block.identifier(), block.labels().first(), content) {
        ("dynamic", Some(label), Some(content)) => (label.as_str(), content.body()),
        (ident, _, _) => (ident, block.body()),
    };
    let path = format!("{prefix}{name}");
    for inner in body.blocks() {
        collect_block_paths(inner, &format!("{path}."), out);
    }
    out.insert(path);
}

/// Add a nested block to an attribute map. Repeated blocks of the same name are
/// collected into a list (e.g. repeated `filter` blocks in data sources). `body` holds the
/// block: a name set both as an argument there and by a block is refused, as in OpenTofu (one
/// would replace the other; in tf.json, where blocks are arguments, write them all under
/// `dynamic` or none).
fn add_nested_block(
    attributes: &mut HashMap<String, Expression>,
    inner_block: &hcl::Block,
    body: &hcl::Body,
) -> Result<()> {
    let (ident, nested) = nested_block(inner_block)?;
    if body.attributes().any(|a| a.key() == ident) {
        bail!("`{ident}` is set both as an argument and as a block");
    }
    let existing = match attributes.remove(&ident) {
        None => None,
        Some(Expression::Literal(v)) => Some(v),
        Some(e @ Expression::DynamicBlocks { .. }) => Some(Value::Expr(Box::new(e))),
        Some(_) => bail!(
            "`{}` is set both as an attribute expression and as a block",
            ident
        ),
    };
    let merged = match push_block(existing, nested) {
        Value::Expr(e) => *e,
        v => Expression::Literal(v),
    };
    attributes.insert(ident, merged);
    Ok(())
}

/// A nested block as its name and value: a block's body as a map, or a `dynamic "x"` block
/// as `x` and an [`Expression::DynamicBlocks`].
fn nested_block(block: &hcl::Block) -> Result<(String, Value)> {
    if block.identifier() != "dynamic" {
        // shortcut: map-nested blocks (`rule "a" { ... }`) would need their labels kept as
        // keys; refused until a provider needs them, rather than sent without the label.
        if let Some(label) = block.labels().first() {
            bail!(
                "labelled nested blocks (`{} \"{}\"`) are not supported yet",
                block.identifier(),
                label.as_str()
            );
        }
        return Ok((
            block.identifier().to_string(),
            parse_nested_block_as_value(block)?,
        ));
    }
    let name = match block.labels() {
        [label] => label.as_str().to_string(),
        _ => bail!("a dynamic block needs one label, the type of the blocks it generates"),
    };
    let what = format!("dynamic block \"{name}\"");
    let mut for_each = None;
    let mut iterator = name.clone();
    let mut content = None;
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => match attr.key.as_str() {
                "for_each" => {
                    for_each =
                        Some(hcl_expr_to_expression(&attr.expr).with_context(|| what.clone())?)
                }
                "iterator" => iterator = expr_to_string(&attr.expr),
                "labels" => bail!("{what}: labels are not supported"),
                other => bail!("{what}: unknown argument `{other}`"),
            },
            hcl::Structure::Block(inner) if inner.identifier() == "content" => {
                if content.is_some() || !inner.labels().is_empty() {
                    bail!("{what}: expected one `content` block, without labels");
                }
                content = Some(parse_nested_block_as_value(inner).with_context(|| what.clone())?);
            }
            hcl::Structure::Block(inner) => {
                bail!("{what}: unexpected `{}` block", inner.identifier())
            }
        }
    }
    if !is_identifier(&iterator) {
        bail!("{what}: `iterator` must be a name, got `{iterator}`");
    }
    let dynamic = Expression::DynamicBlocks {
        for_each: Box::new(for_each.with_context(|| format!("{what}: `for_each` is required"))?),
        iterator,
        content: Box::new(Expression::Literal(
            content.with_context(|| format!("{what}: a `content` block is required"))?,
        )),
    };
    Ok((name, Value::Expr(Box::new(dynamic))))
}

/// `new` after `existing`, the blocks already given under the same name: a list in source
/// order, where a `dynamic` block is one element (see [`Expression::DynamicBlocks`]).
fn push_block(existing: Option<Value>, new: Value) -> Value {
    match existing {
        None => new,
        Some(Value::List(mut items)) => {
            items.push(new);
            Value::List(items)
        }
        Some(other) => Value::List(vec![other, new]),
    }
}

/// An HCL identifier: a letter or `_`, then letters, digits, `_` and `-`.
fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

fn parse_lifecycle_block(block: &hcl::Block) -> Result<LifecycleConfig> {
    let mut lc = LifecycleConfig::default();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "create_before_destroy" => {
                        lc.create_before_destroy =
                            literal_bool(&attr.expr, &format!("lifecycle.{key}"))?
                    }
                    "prevent_destroy" => {
                        lc.prevent_destroy = literal_bool(&attr.expr, &format!("lifecycle.{key}"))?
                    }
                    "destroy" => {
                        lc.skip_destroy = !literal_bool(&attr.expr, &format!("lifecycle.{key}"))?
                    }
                    "ignore_changes" => lc.ignore_changes = parse_ignore_changes(&attr.expr)?,
                    "replace_triggered_by" => {
                        lc.replace_triggered_by = parse_replace_triggered_by(&attr.expr)?
                    }
                    "enabled" => {
                        lc.enabled =
                            Some(hcl_expr_to_expression(&attr.expr).context("lifecycle.enabled")?)
                    }
                    other => bail!("unknown lifecycle argument `{}`", other),
                }
            }
            hcl::Structure::Block(inner) => match inner.identifier() {
                "precondition" => lc.preconditions.push(parse_condition_block(inner)?),
                "postcondition" => lc.postconditions.push(parse_condition_block(inner)?),
                other => bail!("unknown lifecycle block `{}`", other),
            },
        }
    }

    Ok(lc)
}

/// A `precondition` or `postcondition` block: `condition` (required) and `error_message`.
fn parse_condition_block(block: &hcl::Block) -> Result<ValidationRule> {
    let kind = block.identifier();
    let mut condition = None;
    let mut error_message = Expression::Literal(Value::String(String::new()));
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => match attr.key() {
                "condition" => condition = Some(hcl_expr_to_expression(attr.expr())?),
                "error_message" => error_message = hcl_expr_to_expression(attr.expr())?,
                other => bail!("unknown {kind} argument `{other}`"),
            },
            hcl::Structure::Block(inner) => {
                bail!("unexpected `{}` block in {kind}", inner.identifier())
            }
        }
    }
    Ok(ValidationRule {
        condition: condition.with_context(|| format!("{kind} needs a `condition`"))?,
        error_message,
    })
}

/// `replace_triggered_by = [aws_x.a, aws_x.b.id]`: references, written bare (strings in
/// tf.json).
fn parse_replace_triggered_by(expr: &hcl::Expression) -> Result<Vec<Expression>> {
    let hcl::Expression::Array(items) = expr else {
        bail!("lifecycle.replace_triggered_by must be a list of references, got `{expr}`");
    };
    items
        .iter()
        .map(|item| {
            let e = match item {
                hcl::Expression::String(s) => parse_expression_str(s)?,
                other => hcl_expr_to_expression(other)?,
            };
            match e {
                Expression::Reference(_) => Ok(e),
                _ => bail!("lifecycle.replace_triggered_by: `{item}` is not a reference"),
            }
        })
        .collect()
}

/// The argument `what` (`lifecycle.destroy`), a literal bool.
fn literal_bool(expr: &hcl::Expression, what: &str) -> Result<bool> {
    match expr {
        hcl::Expression::Bool(b) => Ok(*b),
        // cty's string-to-bool conversion, as OpenTofu applies it.
        hcl::Expression::String(s) if s == "true" || s == "1" => Ok(true),
        hcl::Expression::String(s) if s == "false" || s == "0" => Ok(false),
        other => bail!("{what} must be a literal true or false, got `{other}`"),
    }
}

/// `ignore_changes = all` or `ignore_changes = [path, ...]`, each path as written (`tags`,
/// `a[0].b`, `tags["Name"]`); tf.json gives them as strings.
fn parse_ignore_changes(expr: &hcl::Expression) -> Result<Vec<String>> {
    match expr {
        hcl::Expression::Variable(v) if v.as_str() == "all" => Ok(vec!["all".to_string()]),
        hcl::Expression::String(s) if s == "all" => Ok(vec!["all".to_string()]),
        hcl::Expression::Array(items) => items
            .iter()
            .map(|item| {
                let parsed: Option<hcl::Expression> = match item {
                    hcl::Expression::String(s) => s.parse().ok(),
                    other => Some(other.clone()),
                };
                // A static attribute path: a name, then names and literal keys only, written
                // with `[n]` for a legacy `.n` index.
                use hcl::expr::TraversalOperator as Op;
                let path = match parsed {
                    Some(hcl::Expression::Variable(v)) => Some(v.to_string()),
                    Some(hcl::Expression::Traversal(t)) => match &t.expr {
                        hcl::Expression::Variable(v) => {
                            t.operators
                                .iter()
                                .try_fold(v.to_string(), |p, op| match op {
                                    Op::GetAttr(n) => Some(format!("{p}.{n}")),
                                    Op::LegacyIndex(n) => Some(format!("{p}[{n}]")),
                                    Op::Index(hcl::Expression::Number(n)) => {
                                        Some(format!("{p}[{n}]"))
                                    }
                                    Op::Index(hcl::Expression::String(k)) => {
                                        Some(format!("{p}[{}]", hcl::Expression::String(k.clone())))
                                    }
                                    _ => None,
                                })
                        }
                        _ => None,
                    },
                    _ => None,
                };
                path.with_context(|| {
                    format!("lifecycle.ignore_changes: `{item}` is not an attribute path")
                })
            })
            .collect(),
        other => bail!(
            "lifecycle.ignore_changes must be `all` or a list of attribute names, got `{}`",
            other
        ),
    }
}

fn parse_variable_block(block: &hcl::Block) -> Result<Option<VariableConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut var_type = None;
    let mut default = None;
    let mut description = None;
    let mut sensitive = false;
    let mut validation = Vec::new();
    let mut nullable = true;
    let mut ephemeral = false;
    let mut deprecated = None;

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "type" => var_type = Some(expr_to_string(&attr.expr)),
                    "default" => default = Some(hcl_expr_to_expression(&attr.expr)?),
                    "description" => description = Some(expr_to_string(&attr.expr)),
                    "sensitive" => sensitive = constant_bool(&attr.expr, &name, key)?,
                    "ephemeral" => ephemeral = constant_bool(&attr.expr, &name, key)?,
                    "nullable" => match attr.expr {
                        hcl::Expression::Bool(b) => nullable = b,
                        ref other => bail!(
                            "variable \"{}\": `nullable` must be true or false, got `{}`",
                            name,
                            other
                        ),
                    },
                    // Only a warning when the variable is set, in OpenTofu.
                    "deprecated" => deprecated = Some(deprecation(&attr.expr, "variable", &name)?),
                    other => bail!("variable \"{name}\": `{other}` is not supported by oxid"),
                }
            }
            hcl::Structure::Block(inner_block) => {
                if inner_block.identifier() != "validation" {
                    bail!(
                        "variable \"{name}\": `{}` blocks are not supported",
                        inner_block.identifier()
                    );
                }
                let mut condition = Expression::Literal(Value::Bool(true));
                let mut error_message = Expression::Literal(Value::String(String::new()));

                for s in inner_block.body().iter() {
                    if let hcl::Structure::Attribute(a) = s {
                        let k: &str = &a.key;
                        match k {
                            "condition" => condition = hcl_expr_to_expression(&a.expr)?,
                            "error_message" => error_message = hcl_expr_to_expression(&a.expr)?,
                            other => {
                                bail!("variable \"{name}\": unknown validation argument `{other}`")
                            }
                        }
                    }
                }

                validation.push(ValidationRule {
                    condition,
                    error_message,
                });
            }
        }
    }

    Ok(Some(VariableConfig {
        name,
        var_type,
        config_default: default.clone(),
        default,
        description,
        sensitive,
        validation,
        nullable,
        from_input: false,
        ephemeral,
        deprecated,
        const_value: false,
    }))
}

fn parse_output_block(block: &hcl::Block) -> Result<Option<OutputConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut value = Expression::Literal(Value::Null);
    let mut description = None;
    let mut sensitive = false;
    let mut depends_on = Vec::new();
    let mut preconditions = Vec::new();
    let mut ephemeral = false;
    let mut deprecated = None;

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "value" => value = hcl_expr_to_expression(&attr.expr)?,
                    "description" => description = Some(expr_to_string(&attr.expr)),
                    "sensitive" => sensitive = constant_bool(&attr.expr, &name, key)?,
                    "ephemeral" => ephemeral = constant_bool(&attr.expr, &name, key)?,
                    "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                    // Only a warning for callers of a module, in OpenTofu.
                    "deprecated" => deprecated = Some(deprecation(&attr.expr, "output", &name)?),
                    other => bail!("output \"{name}\": `{other}` is not supported by oxid"),
                }
            }
            hcl::Structure::Block(inner) if inner.identifier() == "precondition" => preconditions
                .push(parse_condition_block(inner).with_context(|| format!("output \"{name}\""))?),
            hcl::Structure::Block(inner) => bail!(
                "output \"{}\": `{}` blocks are not supported",
                name,
                inner.identifier()
            ),
        }
    }

    Ok(Some(OutputConfig {
        name,
        value,
        description,
        sensitive,
        depends_on,
        preconditions,
        ephemeral,
        deprecated,
    }))
}

fn parse_module_block(block: &hcl::Block) -> Result<Option<ModuleRef>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut source = None;
    let mut version = None;
    let mut count = None;
    let mut for_each = None;
    let mut depends_on = Vec::new();
    let mut variables = HashMap::new();
    let mut providers = HashMap::new();
    let mut enabled = None;
    let mut seen_lifecycle = false;
    // OpenTofu 1.8+ evaluates variables and locals here ("early evaluation"); oxid does not.
    let literal = |key: &str, expr: &hcl::Expression| match expr {
        hcl::Expression::String(s) => Ok(s.clone()),
        other => bail!(
            "module \"{name}\": `{key}` must be a literal string, got `{other}` (variables and \
             locals in `source` and `version`, OpenTofu's early evaluation, are not supported)"
        ),
    };

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                let expr = || {
                    hcl_expr_to_expression(&attr.expr)
                        .with_context(|| format!("module \"{name}\": in argument `{key}`"))
                };
                match key {
                    "source" => source = Some(literal(key, &attr.expr)?),
                    "version" => version = Some(literal(key, &attr.expr)?),
                    "count" => count = Some(expr()?),
                    "for_each" => for_each = Some(expr()?),
                    "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                    "providers" => {
                        let hcl::Expression::Object(obj) = &attr.expr else {
                            bail!("module \"{name}\": `providers` must be an object");
                        };
                        for (k, v) in obj {
                            let k = match k {
                                hcl::expr::ObjectKey::Identifier(id) => id.to_string(),
                                // A repeated key arrives respelled (`parse_repeated_keys`).
                                hcl::expr::ObjectKey::Expression(e) => {
                                    let mut e = e;
                                    while let hcl::Expression::Parenthesis(inner) = e {
                                        e = inner.as_ref();
                                    }
                                    expr_to_string(e)
                                }
                                _ => bail!("module \"{name}\": unsupported `providers` key"),
                            };
                            if providers.insert(k.clone(), expr_to_string(v)).is_some() {
                                bail!(
                                    "module \"{name}\": Duplicate provider address: A provider \
                                     configuration was already passed to {k}. Each child \
                                     provider configuration can be assigned only once."
                                );
                            }
                        }
                    }
                    // Reserved, as blocks; tf.json gives blocks as attributes.
                    "lifecycle" | "_" | "locals" => bail!(
                        "module \"{name}\": `{key}` is reserved in a module call and is not \
                         supported"
                    ),
                    _ => {
                        variables.insert(key.to_string(), expr()?);
                    }
                }
            }
            hcl::Structure::Block(inner) => match inner.identifier() {
                // OpenTofu 1.11: `enabled` is the only argument.
                "lifecycle" if seen_lifecycle => bail!(
                    "module \"{name}\": Duplicate lifecycle block: This module call already has \
                     a lifecycle block."
                ),
                "lifecycle" => {
                    seen_lifecycle = true;
                    for s in inner.body().iter() {
                        match s {
                            hcl::Structure::Attribute(a) if a.key() == "enabled" => {
                                enabled =
                                    Some(hcl_expr_to_expression(a.expr()).with_context(|| {
                                        format!("module \"{name}\": lifecycle.enabled")
                                    })?)
                            }
                            hcl::Structure::Attribute(a) => bail!(
                                "module \"{name}\": Unsupported argument: An argument named \
                                 \"{}\" is not expected here.",
                                a.key()
                            ),
                            hcl::Structure::Block(b) => bail!(
                                "module \"{name}\": Unsupported block type: Blocks of type \
                                 \"{}\" are not expected here.",
                                b.identifier()
                            ),
                        }
                    }
                }
                "_" => bail!("module \"{name}\": the `_` escape block is not supported"),
                other => bail!("module \"{name}\": unexpected `{other}` block"),
            },
        }
    }

    Ok(Some(ModuleRef {
        source: source.with_context(|| format!("module \"{name}\": `source` is required"))?,
        name,
        version,
        source_expr: None,
        version_expr: None,
        count,
        for_each,
        depends_on,
        variables,
        providers,
        outputs: Vec::new(),
        dir: std::path::PathBuf::new(),
        child: None,
        enabled,
    }))
}

/// A `moved` or `removed` address: a resource (instance) or a module call (instance),
/// relative to the module it is declared in.
fn parse_config_address(block: &str, key: &str, expr: &hcl::Expression) -> Result<String> {
    use crate::config::address::{Address, Mode, ModuleInstance};
    let s = match expr {
        hcl::Expression::String(s) => s.clone(),
        other => expr_to_string(other),
    };
    let resource = Address::parse(&s).is_ok_and(|a| {
        a.mode == Mode::Managed
            && !["var", "local", "each", "count", "path", "self", "terraform"]
                .contains(&a.type_.as_str())
    });
    let module = ModuleInstance::parse(&s).is_ok_and(|m| !m.is_root());
    if !resource && !module {
        bail!("{block}.{key}: `{s}` is not a resource or module address");
    }
    Ok(s)
}

fn parse_moved_block(block: &hcl::Block) -> Result<MovedBlock> {
    if !block.labels().is_empty() {
        bail!("moved blocks take no labels");
    }
    let (mut from, mut to) = (None, None);
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => match attr.key() {
                "from" => from = Some(parse_config_address("moved", "from", attr.expr())?),
                "to" => to = Some(parse_config_address("moved", "to", attr.expr())?),
                other => bail!("moved: unknown argument `{other}`"),
            },
            hcl::Structure::Block(inner) => {
                bail!("moved: unexpected `{}` block", inner.identifier())
            }
        }
    }
    Ok(MovedBlock {
        from: from.context("moved: `from` is required")?,
        to: to.context("moved: `to` is required")?,
    })
}

fn parse_removed_block(block: &hcl::Block, at: &At) -> Result<RemovedBlock> {
    if !block.labels().is_empty() {
        bail!("removed blocks take no labels");
    }
    let (mut from, mut destroy) = (None, None);
    let mut seen_lifecycle = false;
    let mut provisioners = Vec::new();
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) if attr.key() == "from" => {
                let address = parse_config_address("removed", "from", attr.expr())?;
                // A resource or module call, not one of its instances (as OpenTofu).
                if address.contains('[') {
                    bail!("removed.from: `{address}` names an instance; give the resource or module without a key");
                }
                from = Some(address)
            }
            hcl::Structure::Attribute(attr) => {
                bail!("removed: unknown argument `{}`", attr.key())
            }
            hcl::Structure::Block(inner) if inner.identifier() == "lifecycle" => {
                if std::mem::replace(&mut seen_lifecycle, true) {
                    bail!("removed: only one lifecycle block is allowed");
                }
                for s in inner.body().iter() {
                    match s {
                        hcl::Structure::Attribute(a) if a.key() == "destroy" => {
                            destroy = Some(literal_bool(a.expr(), "lifecycle.destroy")?)
                        }
                        hcl::Structure::Attribute(a) => {
                            bail!("removed: unknown lifecycle argument `{}`", a.key())
                        }
                        hcl::Structure::Block(b) => {
                            bail!("removed: unexpected lifecycle `{}` block", b.identifier())
                        }
                    }
                }
            }
            hcl::Structure::Block(inner) if inner.identifier() == "provisioner" => {
                let location = at.provisioner(provisioners.len());
                let p = parse_provisioner_block(inner, location)?;

                if p.when != ProvisionerWhen::Destroy {
                    bail!(
                        "Invalid \"removed.provisioner\" block: \"removed\" blocks can only \
                         contain destroy provisioners. \"removed.provisioner.when = destroy\" \
                         expected"
                    );
                }
                provisioners.push(p);
            }
            hcl::Structure::Block(inner) => {
                bail!("removed: `{}` blocks are not supported", inner.identifier())
            }
        }
    }
    let from: String = from.context("removed: `from` is required")?;
    let module = crate::config::address::ModuleInstance::parse(&from).is_ok_and(|m| !m.is_root());
    if module && !provisioners.is_empty() {
        bail!(
            "Invalid \"removed\" block: provisioners in a \"removed\" block can only target \
             resources. Found one block that is targeting a module: `{from}`."
        );
    }
    Ok(RemovedBlock {
        from,
        destroy,
        provisioners,
    })
}

/// `check "name" { data ... assert { ... } }`: at most one scoped data source, at least one
/// assertion, each with an `error_message`, as OpenTofu requires.
fn parse_check_block(block: &hcl::Block, at: &At) -> Result<CheckBlock> {
    let name = match block.labels() {
        [n] => n.as_str().to_string(),
        _ => bail!("a check block needs one label, its name"),
    };
    let what = format!("check \"{name}\"");
    let (mut data, mut asserts) = (None, Vec::new());
    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Block(b) if b.identifier() == "data" => {
                if data.is_some() {
                    bail!(
                        "{what}: Multiple data resource blocks: This check block already has a \
                         data resource defined."
                    );
                }
                let [t, n] = b.labels() else {
                    bail!("{what}: a data block needs two labels, its type and its name");
                };
                // As OpenTofu: one instance, no lifecycle.
                if let Some(a) =
                    (b.body().attributes()).find(|a| ["count", "for_each"].contains(&a.key()))
                {
                    bail!(
                        "{what}: Invalid \"{}\" attribute: \"{}\" is not supported within \
                         nested data blocks.",
                        a.key(),
                        a.key()
                    );
                }
                if b.body().blocks().any(|i| i.identifier() == "lifecycle") {
                    bail!(
                        "{what}: Invalid lifecycle block: Nested data blocks do not support \
                         \"lifecycle\" blocks, as the lifecycle is managed by the containing \
                         block."
                    );
                }
                let (t, n) = (t.as_str().to_string(), n.as_str().to_string());
                data = parse_resource_body(b, t, n, &at.nested()).context(what.clone())?;
            }
            hcl::Structure::Block(b) if b.identifier() == "assert" => {
                if !b.body().attributes().any(|a| a.key() == "error_message") {
                    bail!(
                        "{what}: Missing required argument: The argument \"error_message\" is \
                         required, but no definition was found."
                    );
                }
                asserts.push(parse_condition_block(b).context(what.clone())?);
            }
            hcl::Structure::Block(b) => bail!(
                "{what}: Unsupported block type: Blocks of type \"{}\" are not expected here.",
                b.identifier()
            ),
            hcl::Structure::Attribute(a) => bail!(
                "{what}: Unsupported argument: An argument named \"{}\" is not expected here.",
                a.key()
            ),
        }
    }
    if asserts.is_empty() {
        bail!("{what}: Zero assert blocks: Check blocks must have at least one assert block.");
    }
    Ok(CheckBlock {
        name,
        data,
        asserts,
        location: Some(at.location()),
    })
}

/// `import { to, id, for_each, provider }`. `to` is an address expression (a string in
/// tf.json); OpenTofu 1.11 has no `identity`.
fn parse_import_block(block: &hcl::Block, at: &At) -> Result<ImportBlock> {
    if !block.labels().is_empty() {
        bail!("import blocks take no labels");
    }
    let missing = |arg: &str| {
        anyhow::anyhow!(
            "import: Missing required argument: The argument \"{arg}\" is required, but no \
             definition was found."
        )
    };
    let (mut to, mut id, mut for_each, mut provider) = (None, None, None, None);
    for structure in block.body().iter() {
        let attr = match structure {
            hcl::Structure::Attribute(a) => a,
            hcl::Structure::Block(b) => bail!(
                "import: Unsupported block type: Blocks of type \"{}\" are not expected here.",
                b.identifier()
            ),
        };
        let expr = || {
            hcl_expr_to_expression(attr.expr()).with_context(|| format!("import.{}", attr.key()))
        };
        match attr.key() {
            "to" => {
                to = Some(match attr.expr() {
                    hcl::Expression::String(s) if at.file.ends_with(".json") => {
                        parse_expression_str(s).context("import.to")?
                    }
                    hcl::Expression::String(_) | hcl::Expression::TemplateExpr(_)
                        if !at.file.ends_with(".json") =>
                    {
                        bail!(
                            "import: Invalid import address expression: `to` must be a resource \
                         address, written without quotes."
                        )
                    }
                    _ => expr()?,
                })
            }
            "id" => id = Some(expr()?),
            "for_each" => for_each = Some(expr()?),
            "provider" => provider = Some(expr_to_string(attr.expr())),
            other => bail!(
                "import: Unsupported argument: An argument named \"{other}\" is not expected \
                 here."
            ),
        }
    }
    Ok(ImportBlock {
        to: to.ok_or_else(|| missing("to"))?,
        id: id.ok_or_else(|| missing("id"))?,
        for_each,
        provider,
        identity: None,
        location: Some(at.location()),
    })
}

fn parse_locals_block(block: &hcl::Block) -> Result<HashMap<String, Expression>> {
    let mut locals = HashMap::new();

    for structure in block.body().iter() {
        if let hcl::Structure::Attribute(attr) = structure {
            let expr = hcl_expr_to_expression(&attr.expr)
                .with_context(|| format!("in local `{}`", attr.key))?;
            locals.insert(attr.key.to_string(), expr);
        }
    }

    Ok(locals)
}

// ─── Expression Conversion ──────────────────────────────────────────────────

/// Parse a standalone HCL expression string (e.g. `upper(var.x)`).
pub fn parse_expression_str(expr_str: &str) -> Result<Expression> {
    let dummy = format!("x = {}", expr_str);
    let body = parse_body(&dummy).with_context(|| format!("invalid expression `{}`", expr_str))?;
    let attr = body
        .attributes()
        .next()
        .with_context(|| format!("invalid expression `{}`", expr_str))?;
    hcl_expr_to_expression(attr.expr())
}

/// Parse the content of a quoted string as a template. A template that is exactly one
/// interpolation returns the inner expression, so `"${var.list}"` keeps its non-string type.
pub fn parse_template(raw: &str) -> Result<Expression> {
    parse_template_in(raw, Quoted::Yes)
}

/// Parse a heredoc's content, a template file (`templatefile`) or a `.tf.json` string, as
/// hclsyntax's `ParseTemplate` reads them: no backslash escapes, and a `~` strip marker trims
/// the adjacent line only.
pub fn parse_template_text(raw: &str) -> Result<Expression> {
    parse_template_in(raw, Quoted::No)
}

/// Whether a template is a quoted string's content, which differs from other templates in two
/// ways: its backslash escapes are decoded (hcl-rs decodes those outside directives itself),
/// and as it is one line, a strip marker trims all the whitespace next to it.
#[derive(Clone, Copy, PartialEq)]
enum Quoted {
    Yes,
    No,
}

fn parse_template_in(raw: &str, quoted: Quoted) -> Result<Expression> {
    let template: hcl::Template = parse_repeated_keys(raw)
        .and_then(|(t, _)| exact_literals(t, |v, t| v.visit_template(t)))
        .map(hcl::edit::template::Template::into)
        .with_context(|| format!("invalid template string \"{}\"", raw))?;
    let parts = template_parts(&template, false, false, quoted, 0)?;
    if let [TemplatePart::Interpolation(expr)] = parts.as_slice() {
        return Ok((**expr).clone());
    }
    Ok(Expression::Template(parts))
}

/// A quoted string's escapes (`\n`, `\"`, `\u00e9`, ...) decoded, as hclsyntax decodes them.
fn unescape(s: &str) -> Result<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let hex = |chars: &mut std::str::Chars, n: usize| -> Result<char> {
            let digits: String = chars.take(n).collect();
            u32::from_str_radix(&digits, 16)
                .ok()
                .filter(|_| digits.len() == n)
                .and_then(char::from_u32)
                .with_context(|| format!("invalid escape sequence \"\\{digits}\""))
        };
        out.push(match chars.next() {
            Some('n') => '\n',
            Some('r') => '\r',
            Some('t') => '\t',
            Some('"') => '"',
            Some('\\') => '\\',
            Some('u') => hex(&mut chars, 4)?,
            Some('U') => hex(&mut chars, 8)?,
            other => bail!(
                "Invalid escape sequence: The symbol \"{}\" is not a valid escape sequence selector.",
                other.map(String::from).unwrap_or_default()
            ),
        });
    }
    Ok(out)
}

/// `s` with leading whitespace trimmed from its first line (up to and including the first
/// newline), as a strip marker trims the token after it in a multi-line template.
fn trim_first_line(s: &str) -> String {
    let end = s.find('\n').map_or(s.len(), |i| i + 1);
    format!("{}{}", s[..end].trim_start(), &s[end..])
}

/// `s` with trailing whitespace trimmed from its last line (the text after the newline that
/// ends the line before it), as a strip marker trims the token before it.
fn trim_last_line(s: &str) -> String {
    let body = s.strip_suffix('\n').unwrap_or(s);
    let start = body.rfind('\n').map_or(0, |i| i + 1);
    format!("{}{}", &s[..start], s[start..].trim_end())
}

/// The parts of `template`, with `~` strip markers applied: in a quoted string a marker trims
/// all whitespace from the adjacent literal, newlines included (as OpenTofu does; hcl-rs's own
/// evaluator stops at a newline); elsewhere only the adjacent line's, as hclsyntax's scanner
/// makes each line a token. `trim_first` / `trim_last`: the enclosing directive's markers next
/// to this template; `depth`: how many directives enclose it.
fn template_parts(
    template: &hcl::Template,
    trim_first: bool,
    trim_last: bool,
    quoted: Quoted,
    depth: usize,
) -> Result<Vec<TemplatePart>> {
    use hcl::template::{Directive, Element};
    // (strip before, strip after) of an element
    let strips = |e: &Element| match e {
        Element::Literal(_) => (false, false),
        Element::Interpolation(i) => (i.strip.strip_start(), i.strip.strip_end()),
        Element::Directive(d) => match &**d {
            Directive::If(d) => (d.if_strip.strip_start(), d.endif_strip.strip_end()),
            Directive::For(d) => (d.for_strip.strip_start(), d.endfor_strip.strip_end()),
        },
    };
    let elements = template.elements();
    let mut parts = Vec::new();
    for (i, element) in elements.iter().enumerate() {
        parts.push(match element {
            Element::Literal(s) => {
                let trim_start = match i.checked_sub(1) {
                    Some(prev) => strips(&elements[prev]).1,
                    None => trim_first,
                };
                let trim_end = match elements.get(i + 1) {
                    Some(next) => strips(next).0,
                    None => trim_last,
                };
                let mut s = match (quoted, depth) {
                    (Quoted::Yes, 1..) => unescape(s)?,
                    _ => s.to_string(),
                };
                if trim_start {
                    s = match quoted {
                        Quoted::Yes => s.trim_start().to_string(),
                        Quoted::No => trim_first_line(&s),
                    };
                }
                if trim_end {
                    s = match quoted {
                        Quoted::Yes => s.trim_end().to_string(),
                        Quoted::No => trim_last_line(&s),
                    };
                }
                TemplatePart::Literal(s)
            }
            Element::Interpolation(interp) => {
                TemplatePart::Interpolation(Box::new(hcl_expr_to_expression(&interp.expr)?))
            }
            Element::Directive(d) => match &**d {
                Directive::If(d) => {
                    let then_end = match &d.false_template {
                        Some(_) => d.else_strip.strip_start(),
                        None => d.endif_strip.strip_start(),
                    };
                    TemplatePart::If {
                        condition: Box::new(hcl_expr_to_expression(&d.cond_expr)?),
                        then_parts: template_parts(
                            &d.true_template,
                            d.if_strip.strip_end(),
                            then_end,
                            quoted,
                            depth + 1,
                        )?,
                        else_parts: match &d.false_template {
                            Some(t) => template_parts(
                                t,
                                d.else_strip.strip_end(),
                                d.endif_strip.strip_start(),
                                quoted,
                                depth + 1,
                            )?,
                            None => vec![],
                        },
                    }
                }
                Directive::For(d) => TemplatePart::For {
                    key_var: d.key_var.as_ref().map(|v| v.to_string()),
                    value_var: d.value_var.to_string(),
                    collection: Box::new(hcl_expr_to_expression(&d.collection_expr)?),
                    body: template_parts(
                        &d.template,
                        d.for_strip.strip_end(),
                        d.endfor_strip.strip_start(),
                        quoted,
                        depth + 1,
                    )?,
                },
            },
        });
    }
    Ok(parts)
}

/// Convert an hcl::Expression into our unified Expression type.
/// Constructs that cannot be represented are errors, never placeholder values.
pub fn hcl_expr_to_expression(expr: &hcl::Expression) -> Result<Expression> {
    Ok(match expr {
        hcl::Expression::Null => Expression::Literal(Value::Null),
        hcl::Expression::Bool(b) => Expression::Literal(Value::Bool(*b)),
        hcl::Expression::Number(n) => Expression::Literal(number_to_value(n)?),
        // A plain string is literal; templates arrive as TemplateExpr (HCL and tf.json)
        hcl::Expression::String(s) => Expression::Literal(Value::String(s.clone())),
        hcl::Expression::Array(_) | hcl::Expression::Object(_) => {
            Expression::Literal(expr_to_value(expr)?)
        }
        hcl::Expression::TemplateExpr(template) => match &**template {
            hcl::expr::TemplateExpr::QuotedString(s) => parse_template(s)?,
            hcl::expr::TemplateExpr::Heredoc(h) => parse_template_text(&h.template)?,
        },
        hcl::Expression::Variable(var) => Expression::Reference(vec![var.to_string()]),
        hcl::Expression::Traversal(traversal) => traversal_to_expression(traversal)?,
        hcl::Expression::FuncCall(func_call) => {
            let args = func_call
                .args
                .iter()
                .map(hcl_expr_to_expression)
                .collect::<Result<Vec<_>>>()?;
            Expression::FunctionCall {
                name: func_call.name.to_string(),
                args,
                expand_last: func_call.expand_final,
            }
        }
        hcl::Expression::Conditional(cond) => Expression::Conditional {
            condition: Box::new(hcl_expr_to_expression(&cond.cond_expr)?),
            true_val: Box::new(hcl_expr_to_expression(&cond.true_expr)?),
            false_val: Box::new(hcl_expr_to_expression(&cond.false_expr)?),
        },
        hcl::Expression::Operation(op) => match op.as_ref() {
            hcl::expr::Operation::Unary(unary) => {
                let oxid_op = match unary.operator {
                    hcl::expr::UnaryOperator::Neg => UnaryOp::Neg,
                    hcl::expr::UnaryOperator::Not => UnaryOp::Not,
                };
                Expression::UnaryOp {
                    op: oxid_op,
                    operand: Box::new(hcl_expr_to_expression(&unary.expr)?),
                }
            }
            hcl::expr::Operation::Binary(binary) => {
                let oxid_op = match binary.operator {
                    hcl::expr::BinaryOperator::Eq => BinOp::Eq,
                    hcl::expr::BinaryOperator::NotEq => BinOp::NotEq,
                    hcl::expr::BinaryOperator::Less => BinOp::Lt,
                    hcl::expr::BinaryOperator::LessEq => BinOp::Lte,
                    hcl::expr::BinaryOperator::Greater => BinOp::Gt,
                    hcl::expr::BinaryOperator::GreaterEq => BinOp::Gte,
                    hcl::expr::BinaryOperator::Plus => BinOp::Add,
                    hcl::expr::BinaryOperator::Minus => BinOp::Sub,
                    hcl::expr::BinaryOperator::Mul => BinOp::Mul,
                    hcl::expr::BinaryOperator::Div => BinOp::Div,
                    hcl::expr::BinaryOperator::Mod => BinOp::Mod,
                    hcl::expr::BinaryOperator::And => BinOp::And,
                    hcl::expr::BinaryOperator::Or => BinOp::Or,
                };
                Expression::BinaryOp {
                    op: oxid_op,
                    left: Box::new(hcl_expr_to_expression(&binary.lhs_expr)?),
                    right: Box::new(hcl_expr_to_expression(&binary.rhs_expr)?),
                }
            }
        },
        hcl::Expression::ForExpr(for_expr) => Expression::ForExpr {
            collection: Box::new(hcl_expr_to_expression(&for_expr.collection_expr)?),
            key_var: for_expr.key_var.as_ref().map(|v| v.to_string()),
            val_var: for_expr.value_var.to_string(),
            key_expr: match &for_expr.key_expr {
                Some(e) => Some(Box::new(hcl_expr_to_expression(e)?)),
                None => None,
            },
            value_expr: Box::new(hcl_expr_to_expression(&for_expr.value_expr)?),
            condition: match &for_expr.cond_expr {
                Some(e) => Some(Box::new(hcl_expr_to_expression(e)?)),
                None => None,
            },
            grouping: for_expr.grouping,
        },
        hcl::Expression::Parenthesis(inner) => hcl_expr_to_expression(inner)?,
        other => bail!("unsupported HCL expression `{}`", other),
    })
}

/// Parse HCL source into a body (`hcl::from_str`, with [`exact_literals`]).
pub(crate) fn parse_body(content: &str) -> Result<hcl::Body> {
    let (mut body, _) = parse_repeated_keys::<hcl::edit::structure::Body>(content)?;
    hcl::edit::visit_mut::VisitMut::visit_body_mut(&mut FlushHeredocs, &mut body);
    Ok(exact_literals(body, |v, b| v.visit_body(b))?.into())
}

/// Parses `src` (and returns the text parsed) where an object constructor repeats a key
/// (`{ a = 1, a = 2 }`): hcl-edit refuses that, while hclsyntax evaluates every item in order
/// and keeps the last value. Each repeat is respelled as the same key in a form hcl-edit has
/// not seen in that object (`a` as `"a"`, any other key in parentheses), so both items stay.
/// shortcut: a later syntax error in the same text quotes the respelled line (lines are
/// unchanged, columns may shift); map positions back if that ever confuses anyone.
fn parse_repeated_keys<T>(src: &str) -> Result<(T, String)>
where
    T: std::str::FromStr<Err = hcl::edit::parser::Error> + 'static,
{
    let template = std::any::TypeId::of::<T>() == std::any::TypeId::of::<hcl::Template>();
    check_operand_nesting(src, template)?;
    let mut src = src.to_string();
    loop {
        let e = match src.parse::<T>() {
            Ok(t) => return Ok((t, src)),
            Err(e) => e,
        };
        let at = e.location().offset();
        let respelled = (e.message().contains("redefined object key"))
            .then(|| respell_key(&src[at..]))
            .flatten();
        let Some((len, key)) = respelled else {
            return Err(e.into());
        };
        src.replace_range(at..at + len, &key);
    }
}

/// The deepest nesting parsed inside the operands of binary operators: brackets, strings and
/// heredocs opened after an operator at their level (`a % {`, `a + f(`, `a * "${`), one within
/// another. hcl-edit 0.10 parses an operand that fails (an unclosed bracket, a string broken
/// by a line end) twice, so the time doubles with each level: 360 bytes took minutes.
// shortcut: a bound on hcl-edit's backtracking, not a fix; drop it (and the budget) once
// hcl-edit parses a failed operand once.
const MAX_OPERAND_NESTING: usize = 16;

/// The parse work allowed: each byte costs 2^d at operand nesting depth d, as hcl-edit may
/// parse it that many times. A 5 MB file nested 4 levels deep fits.
const OPERAND_BUDGET: u64 = 5 << 24;

/// Refuses `src` (a body, or a template when `template`) nesting deeper than
/// [`MAX_OPERAND_NESTING`] inside operators, or holding more text in such operands than
/// [`OPERAND_BUDGET`] allows, before hcl-edit parses it. The strings, heredocs and templates
/// are read as hcl-edit reads them.
#[doc(hidden)] // public for the tests
pub fn check_operand_nesting(src: &str, template: bool) -> Result<()> {
    use hcl_primitives::ident::{is_id_continue, is_id_start};
    enum Frame<'a> {
        /// `op`: an operator came since the last separator; `lines`: a line end separates (a
        /// body or an object; not inside parentheses, brackets or an interpolation).
        Code {
            op: bool,
            lines: bool,
        },
        Str,
        Heredoc(&'a str),
    }
    let b = src.as_bytes();
    let root = match template {
        true => Frame::Heredoc(""),
        false => Frame::Code {
            op: false,
            lines: true,
        },
    };
    // Each open frame, and whether it opened inside an operand.
    let mut stack = vec![(root, false)];
    let (mut depth, mut cost, mut i) = (0, 0u64, 0);
    let refuse = |i: usize, what: &str| {
        let line = b[..i].iter().filter(|c| **c == b'\n').count() + 1;
        anyhow::anyhow!(
            "line {line} nests {what} inside operators, which oxid does not parse (each level \
             doubles the parse time)"
        )
    };
    while i < b.len() {
        let (c, next) = (b[i], b.get(i + 1).copied());
        let top = stack.len() - 1;
        let (mut open, mut close, mut step) = (None, false, 1);
        match &mut stack[top].0 {
            Frame::Str | Frame::Heredoc(_)
                if (c == b'$' || c == b'%') && next == Some(c) && b.get(i + 2) == Some(&b'{') =>
            {
                step = 3
            }
            Frame::Str | Frame::Heredoc(_) if (c == b'$' || c == b'%') && next == Some(b'{') => {
                (open, step) = (
                    Some(Frame::Code {
                        op: false,
                        lines: false,
                    }),
                    2,
                )
            }
            // A quoted string may hold a line end, as hcl-edit reads it.
            Frame::Str => match c {
                b'\\' => step = 2,
                b'"' => close = true,
                _ => {}
            },
            Frame::Heredoc(end) if !end.is_empty() && b[i - 1] == b'\n' => {
                let indent = b[i..]
                    .iter()
                    .take_while(|c| matches!(c, b' ' | b'\t'))
                    .count();
                let rest = &src[i + indent..];
                if rest.starts_with(*end)
                    && !rest[end.len()..].chars().next().is_some_and(is_id_continue)
                {
                    (close, step) = (true, indent + end.len());
                }
            }
            Frame::Heredoc(_) => {}
            Frame::Code { op, lines } => match (c, next) {
                (b'#', _) | (b'/', Some(b'/')) => {
                    step = b[i..]
                        .iter()
                        .position(|c| *c == b'\n')
                        .unwrap_or(b.len() - i)
                }
                (b'/', Some(b'*')) => {
                    step = (b[i + 2..].windows(2).position(|w| w == b"*/"))
                        .map_or(b.len() - i, |p| p + 4)
                }
                (b'"', _) => open = Some(Frame::Str),
                (b'<', Some(b'<')) => {
                    let start = i + 2 + usize::from(b.get(i + 2) == Some(&b'-'));
                    let mut chars = src[start..].char_indices();
                    let len = match chars.next() {
                        Some((_, ch)) if is_id_start(ch) => chars
                            .find(|(_, ch)| !is_id_continue(*ch))
                            .map_or(src.len() - start, |(at, _)| at),
                        _ => 0,
                    };
                    let after = &b[start + len..];
                    let nl = match (after.first(), after.get(1)) {
                        (Some(b'\n'), _) => 1,
                        (Some(b'\r'), Some(b'\n')) => 2,
                        _ => 0,
                    };
                    match len > 0 && nl > 0 {
                        true => {
                            open = Some(Frame::Heredoc(&src[start..start + len]));
                            step = start + len + nl - i;
                        }
                        false => *op = true,
                    }
                }
                (b'{' | b'[' | b'(', _) => {
                    open = Some(Frame::Code {
                        op: false,
                        lines: c == b'{',
                    })
                }
                (b'}' | b']' | b')', _) => close = top > 0,
                (b'=', Some(b'=')) => (*op, step) = (true, 2),
                (b'=', Some(b'>')) => (*op, step) = (false, 2),
                // `!=`, `<=` and `>=` are operators; a lone `=` separates.
                (b'=', _) => *op &= i > 0 && matches!(b[i - 1], b'!' | b'<' | b'>'),
                (b',' | b':' | b'?', _) => *op = false,
                (b'\n', _) if *lines => *op = false,
                (b'+' | b'-' | b'*' | b'/' | b'%' | b'<' | b'>' | b'&' | b'|' | b'!', _) => {
                    *op = true
                }
                _ => {}
            },
        }
        let step = step.max(1);
        cost += (step as u64) << depth;
        if cost > OPERAND_BUDGET {
            return Err(refuse(i, "too much text too deep"));
        }
        if close {
            depth -= usize::from(stack.pop().is_some_and(|(_, inside)| inside));
        }
        if let Some(frame) = open {
            let inside = matches!(stack[top].0, Frame::Code { op: true, .. });
            depth += usize::from(inside);
            if depth > MAX_OPERAND_NESTING {
                let levels = format!(
                    "brackets, strings or templates more than {MAX_OPERAND_NESTING} levels deep"
                );
                return Err(refuse(i, &levels));
            }
            stack.push((frame, inside));
        }
        i += step;
    }
    Ok(())
}

/// The object key at the start of `rest` (the shortest text before a lone `=` or `:` that is
/// a key, with any comments after it) and its respelling: an identifier quoted, anything else
/// parenthesized.
fn respell_key(rest: &str) -> Option<(usize, String)> {
    use hcl::edit::expr::{Expression, ObjectKey};
    let b = rest.as_bytes();
    (0..b.len())
        .filter(|&i| match b[i] {
            // Not `::` (a provider function's namespace).
            b':' => b.get(i + 1) != Some(&b':') && (i == 0 || b[i - 1] != b':'),
            b'=' => {
                !matches!(b.get(i + 1), Some(b'=' | b'>'))
                    && !matches!(
                        i.checked_sub(1).map(|j| b[j]),
                        Some(b'=' | b'!' | b'<' | b'>')
                    )
            }
            _ => false,
        })
        .find_map(|i| {
            let key = &rest[..i];
            let Expression::Object(o) =
                hcl::edit::parser::parse_expr(&format!("{{{key}=0}}")).ok()?
            else {
                return None;
            };
            let respelled = match o.iter().next()?.0 {
                ObjectKey::Ident(id) => format!("\"{}\"{}", id.as_str(), &key[id.as_str().len()..]),
                // A line comment's newline stays inside the parentheses.
                ObjectKey::Expression(_) => format!("({key})"),
            };
            Some((i, respelled))
        })
}

/// Refuses a whole number literal an f64 does not hold exactly. hcl-edit reads one past `u64`
/// (or past `i64` when negated) as an f64, so `99999999999999999999` becomes 1e20, and the
/// conversion to `hcl::Body` drops the literal's text; OpenTofu keeps every digit.
fn exact_literals<T>(node: T, visit: impl FnOnce(&mut InexactInt, &T)) -> Result<T> {
    let mut v = InexactInt(None);
    visit(&mut v, &node);
    match v.0 {
        Some(lit) => {
            bail!(
                "the number literal {lit} has more digits than oxid holds exactly (not supported)"
            )
        }
        None => Ok(node),
    }
}

struct InexactInt(Option<String>);

impl Visit for InexactInt {
    fn visit_number(&mut self, n: &hcl::edit::Formatted<hcl::Number>) {
        let (Some(f), Some(repr)) = (
            n.value().as_f64().filter(|_| n.value().is_f64()),
            n.as_repr(),
        ) else {
            return;
        };
        // The text is `5`, `-5` or `-` with whitespace or a comment before `5`.
        let lit = repr
            .rsplit([' ', '\t', '\r', '\n', '/'])
            .next()
            .unwrap_or("");
        let digits = lit.trim_start_matches('-');
        if !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && digits.trim_start_matches('0') != format!("{:.0}", f.abs())
        {
            self.0.get_or_insert_with(|| lit.to_string());
        }
    }
}

fn number_to_value(n: &hcl::Number) -> Result<Value> {
    // A whole literal that fit no 64-bit integer (`-9223372036854775809`) arrives as an f64
    // that keeps 15-17 of its digits; OpenTofu keeps them all, so it is refused. (A fractional
    // literal with more digits than f64 keeps, such as `0.1000000000000000000001`, cannot be
    // told apart: hcl-rs gives no source text.)
    if let Some(f) = n.as_f64().filter(|_| n.is_f64()) {
        let digits = format!("{}", f.abs())
            .trim_end_matches('0')
            .trim_start_matches(['0', '.'])
            .replace('.', "")
            .len();
        if f.fract() == 0.0 && f.abs() >= 9_007_199_254_740_992.0 && digits > 15 {
            bail!("the number literal {n} has more digits than oxid holds exactly (not supported)");
        }
    }
    if let Some(i) = n
        .as_i64()
        .map(i128::from)
        .or_else(|| n.as_u64().map(i128::from))
    {
        Ok(Value::Int(i))
    } else if let Some(f) = n.as_f64() {
        Ok(Value::Float(f))
    } else {
        bail!("unsupported number literal {}", n)
    }
}

/// The most steps (`.a`, `[0]`, `[*]`) one traversal may have.
pub const MAX_TRAVERSAL_STEPS: usize = 1024;

/// Convert a traversal. Traversals rooted at a variable (`aws_vpc.main.id`,
/// `var.list[count.index]`, `aws_instance.web[*].id`) become `Reference` parts, with
/// index operators rendered as `[<hcl expr>]` and splats as `[*]`. Traversals rooted at
/// any other expression become nested `Index` / `GetAttr` expressions.
fn traversal_to_expression(traversal: &hcl::expr::Traversal) -> Result<Expression> {
    use hcl::expr::TraversalOperator as Op;
    // Each step's references list every shorter traversal (as OpenTofu's plan JSON does):
    // quadratic in the steps, so a long chain is refused here, as no configuration needs one.
    if traversal.operators.len() > MAX_TRAVERSAL_STEPS {
        bail!(
            "a traversal of more than {MAX_TRAVERSAL_STEPS} attribute or index steps is not \
             supported"
        );
    }
    let mut rest = traversal.operators.as_slice();
    let current = match &traversal.expr {
        hcl::Expression::Variable(var) => {
            let mut parts = vec![var.to_string()];
            // After `.*` (an attribute-only splat) only attribute steps (and legacy `.0`
            // indexes) apply to each element;
            // an index applies to the resulting list (`l.*.a[0]` is `(l[*].a)[0]`).
            let mut attr_splat = false;
            while let Some((operator, after)) = rest.split_first() {
                match operator {
                    Op::GetAttr(ident) => parts.push(ident.to_string()),
                    // `l.*.a.0` too: the legacy index is an attribute-style step.
                    Op::LegacyIndex(n) => parts.push(format!("[{}]", n)),
                    _ if attr_splat => break,
                    Op::Index(idx) => parts.push(format!("[{}]", idx)),
                    Op::AttrSplat | Op::FullSplat => {
                        attr_splat = matches!(operator, Op::AttrSplat);
                        parts.push("[*]".to_string())
                    }
                }
                rest = after;
            }
            Expression::Reference(parts)
        }
        other => hcl_expr_to_expression(other)?,
    };
    apply_operators(current, rest)
}

/// `operators` applied to `current`. A splat (`[*]`, or `.*` with the attribute steps after
/// it) is an [`Expression::Splat`] whose `each` applies the steps it covers to the element,
/// bound to [`crate::executor::eval::SPLAT_ITEM`].
fn apply_operators(
    mut current: Expression,
    operators: &[hcl::expr::TraversalOperator],
) -> Result<Expression> {
    use hcl::expr::TraversalOperator as Op;
    let mut i = 0;
    while let Some(operator) = operators.get(i) {
        i += 1;
        current = match operator {
            Op::GetAttr(ident) => Expression::GetAttr {
                object: Box::new(current),
                name: ident.to_string(),
            },
            Op::Index(idx) => Expression::Index {
                collection: Box::new(current),
                key: Box::new(hcl_expr_to_expression(idx)?),
            },
            Op::LegacyIndex(n) => Expression::Index {
                collection: Box::new(current),
                key: Box::new(Expression::Literal(Value::Int(*n as i128))),
            },
            Op::AttrSplat | Op::FullSplat => {
                let attr_only = matches!(operator, Op::AttrSplat);
                let start = i;
                while operators
                    .get(i)
                    .is_some_and(|o| !attr_only || matches!(o, Op::GetAttr(_) | Op::LegacyIndex(_)))
                {
                    i += 1;
                }
                let item =
                    Expression::Reference(vec![crate::executor::eval::SPLAT_ITEM.to_string()]);
                Expression::Splat {
                    source: Box::new(current),
                    each: Box::new(apply_operators(item, &operators[start..i])?),
                }
            }
        };
    }
    Ok(current)
}

/// Convert a nested block (e.g. `ingress { ... }`) to a map value.
fn parse_nested_block_as_value(block: &hcl::Block) -> Result<Value> {
    let mut entries: Vec<(String, Value)> = Vec::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let value = expr_to_value(&attr.expr)
                    .with_context(|| format!("in `{}.{}`", block.identifier(), attr.key))?;
                entries.push((attr.key.to_string(), value));
            }
            hcl::Structure::Block(inner) => {
                let (ident, nested) = nested_block(inner)?;
                if block.body().attributes().any(|a| a.key() == ident) {
                    bail!("`{ident}` is set both as an argument and as a block");
                }
                // Repeated nested blocks collect into a list
                let existing = entries
                    .iter()
                    .position(|(k, _)| *k == ident)
                    .map(|pos| entries.remove(pos).1);
                entries.push((ident, push_block(existing, nested)));
            }
        }
    }

    Ok(Value::Map(entries))
}

// ─── Helper Functions ────────────────────────────────────────────────────────

fn expr_to_string(expr: &hcl::Expression) -> String {
    match expr {
        hcl::Expression::String(s) => s.clone(),
        hcl::Expression::Variable(v) => v.to_string(),
        hcl::Expression::Number(n) => n.to_string(),
        hcl::Expression::Bool(b) => b.to_string(),
        hcl::Expression::Null => "null".to_string(),
        hcl::Expression::Traversal(t) => {
            // The base is usually a name, but a provider called `null` (or `true`) parses as
            // that literal: `provider = null.west`.
            let mut out = expr_to_string(&t.expr);
            for op in &t.operators {
                match op {
                    hcl::expr::TraversalOperator::GetAttr(ident) => {
                        out.push('.');
                        out.push_str(ident);
                    }
                    // Instance keys as in addresses: `a.b[0]`, `a.b["k"]` (`"` and `\` escaped)
                    hcl::expr::TraversalOperator::Index(hcl::Expression::String(k)) => {
                        out.push_str(&format!("[{}]", serde_json::Value::from(k.as_str())));
                    }
                    hcl::expr::TraversalOperator::Index(idx) => {
                        out.push_str(&format!("[{}]", expr_to_string(idx)));
                    }
                    // A legacy `a.0` index is `a[0]`, as in OpenTofu.
                    hcl::expr::TraversalOperator::LegacyIndex(n) => {
                        out.push_str(&format!("[{n}]"));
                    }
                    _ => {}
                }
            }
            out
        }
        hcl::Expression::TemplateExpr(template) => template.to_string(),
        other => other.to_string(),
    }
}

fn object_key_to_string(key: &hcl::expr::ObjectKey) -> Result<String> {
    Ok(match key {
        hcl::expr::ObjectKey::Identifier(id) => id.to_string(),
        hcl::expr::ObjectKey::Expression(hcl::Expression::String(s)) => escape_template(s),
        hcl::expr::ObjectKey::Expression(hcl::Expression::TemplateExpr(t)) => t.to_string(),
        // Bare identifiers are literal keys in HCL (`{ foo = 1 }`)
        hcl::expr::ObjectKey::Expression(hcl::Expression::Variable(v)) => v.to_string(),
        // `{ local.k = 1 }`: HCL refuses a reference as a key unless it is parenthesized.
        hcl::expr::ObjectKey::Expression(hcl::Expression::Traversal(t)) => bail!(
            "Ambiguous attribute key: if `{}` is intended to be a reference, wrap it in \
             parentheses; for a literal key, use quotes",
            hcl::Expression::Traversal(t.clone())
        ),
        // Any other key expression is evaluated later as an interpolation
        hcl::expr::ObjectKey::Expression(e) => format!("${{{}}}", e),
        _ => bail!("unsupported object key"),
    })
}

/// Refuses what OpenTofu does not allow where it evaluates without a context (`sensitive`,
/// input variable values): references ("Variables not allowed"), but to the variables of an
/// enclosing `for`, and function calls ("Function calls not allowed").
pub(crate) fn check_constant(e: &Expression) -> Result<()> {
    let mut bound = HashSet::new();
    e.walk(&mut |x| {
        if let Expression::ForExpr {
            key_var, val_var, ..
        } = x
        {
            bound.extend(key_var.clone());
            bound.insert(val_var.clone());
        }
    });
    let (mut why, mut nested) = (None, Vec::new());
    e.walk(&mut |x| match x {
        Expression::Reference(p) if !bound.contains(&p[0]) => {
            why = why.or(Some("Variables not allowed"))
        }
        Expression::Reference(p) => {
            nested.extend(reference_indexes(p).filter_map(|i| parse_expression_str(i).ok()))
        }
        Expression::FunctionCall { .. } => why = why.or(Some("Function calls not allowed")),
        Expression::Literal(v) => {
            let mut keys = Vec::new();
            crate::config::loader::template_keys(v, &mut keys);
            nested.extend(keys.iter().filter_map(|k| parse_template(k).ok()));
        }
        _ => {}
    });
    if let Some(why) = why {
        bail!("{why}: the value must be a constant");
    }
    nested.iter().try_for_each(check_constant)
}

/// `sensitive = ...` (or `ephemeral`, the argument `arg`): as in OpenTofu, an expression
/// without references or function calls (`"true"`, `!false`, `1 == 1`), converted to bool the
/// cty way.
fn constant_bool(expr: &hcl::Expression, block: &str, arg: &str) -> Result<bool> {
    use crate::executor::engine::{eval_expression, EvalContext};
    let e = hcl_expr_to_expression(expr)?;
    check_constant(&e).with_context(|| format!("\"{block}\": `{arg}`"))?;
    let v = eval_expression(&e, &EvalContext::plan_only(HashMap::new()))
        .with_context(|| format!("\"{block}\": `{arg}`"))?;
    match v {
        serde_json::Value::Bool(b) => Ok(b),
        serde_json::Value::String(s) if s == "true" || s == "1" => Ok(true),
        serde_json::Value::String(s) if s == "false" || s == "0" => Ok(false),
        _ => bail!("\"{block}\": `{arg}`: Unsuitable value type: a bool is required"),
    }
}

/// `deprecated = "message"` of a variable or output: a constant string (a number or bool
/// converts, as cty converts it).
fn deprecation(expr: &hcl::Expression, kind: &str, name: &str) -> Result<String> {
    use crate::executor::engine::{eval_expression, EvalContext};
    let what = || format!("{kind} \"{name}\": `deprecated`");
    let e = hcl_expr_to_expression(expr).with_context(what)?;
    check_constant(&e).with_context(what)?;
    match eval_expression(&e, &EvalContext::plan_only(HashMap::new())).with_context(what)? {
        serde_json::Value::String(s) if s.is_empty() => bail!(
            "{}: Invalid `deprecated` value: the message must not be empty",
            what()
        ),
        serde_json::Value::String(s) => Ok(s),
        v @ (serde_json::Value::Number(_) | serde_json::Value::Bool(_)) => Ok(v.to_string()),
        _ => bail!("{}: Unsuitable value type: a string is required", what()),
    }
}

fn expr_to_string_list(expr: &hcl::Expression) -> Result<Vec<String>> {
    match expr {
        hcl::Expression::Array(arr) => Ok(arr.iter().map(expr_to_string).collect()),
        other => bail!("expected a list, got `{}`", other),
    }
}

/// Map keys are stored as template source, so a literal `${` / `%{`
/// (written `$${` / `%%{` in HCL) must be re-escaped.
pub(crate) fn escape_template(s: &str) -> String {
    s.replace("${", "$${").replace("%{", "%%{")
}

/// Convert an expression nested inside a list/object literal to a `Value`.
/// Non-literal parts are kept as `Value::Expr` for the evaluator.
fn expr_to_value(expr: &hcl::Expression) -> Result<Value> {
    Ok(match expr {
        hcl::Expression::Null => Value::Null,
        hcl::Expression::Bool(b) => Value::Bool(*b),
        hcl::Expression::Number(n) => number_to_value(n)?,
        hcl::Expression::String(s) => Value::String(s.clone()),
        hcl::Expression::Array(arr) => {
            Value::List(arr.iter().map(expr_to_value).collect::<Result<_>>()?)
        }
        hcl::Expression::Object(obj) => Value::Map(
            obj.iter()
                .map(|(k, v)| Ok((object_key_to_string(k)?, expr_to_value(v)?)))
                .collect::<Result<_>>()?,
        ),
        hcl::Expression::Parenthesis(inner) => expr_to_value(inner)?,
        other => Value::Expr(Box::new(hcl_expr_to_expression(other)?)),
    })
}
