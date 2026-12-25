//! Resource and module instance addresses, as Terraform state writes them: a module instance
//! path (`""`, `module.net`, `module.net[0].module.sg`, `module.net["a"]`) and an object's
//! address, the path plus `[data.]type.name[key]`.
//!
//! String keys are written between quotes without escapes, as every address oxid builds is
//! (`format!("{base}[\"{key}\"]")`), so a key is read up to the first `"]`.

use std::fmt;

use anyhow::{bail, Context, Result};

/// An instance key: `[0]` (count) or `["k"]` (for_each).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Key {
    Int(u64),
    Str(String),
}

impl Key {
    /// The key as the `index_key` column stores it (unquoted).
    pub fn stored(&self) -> String {
        match self {
            Key::Int(i) => i.to_string(),
            Key::Str(s) => s.clone(),
        }
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Key::Int(i) => write!(f, "[{i}]"),
            Key::Str(s) => write!(f, "[\"{s}\"]"),
        }
    }
}

/// A managed resource or a data source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    Managed,
    Data,
}

impl Mode {
    /// As the `resource_mode` column and Terraform state write it.
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Managed => "managed",
            Mode::Data => "data",
        }
    }
}

/// A module instance path: the calls from the root, each with its instance key. Empty is the
/// root module.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct ModuleInstance(pub Vec<(String, Option<Key>)>);

impl ModuleInstance {
    /// `""` (the root), `module.a`, `module.a[0].module.b`, `module.a["k"]`.
    pub fn parse(s: &str) -> Result<Self> {
        let (module, rest) = parse_module(s).with_context(|| invalid(s))?;
        if !rest.is_empty() {
            bail!("{}", invalid(s));
        }
        Ok(module)
    }

    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether this instance is `other` or a module inside it.
    pub fn is_within(&self, other: &ModuleInstance) -> bool {
        self.0.starts_with(&other.0)
    }
}

impl fmt::Display for ModuleInstance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, (name, key)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            write!(f, "module.{name}")?;
            if let Some(key) = key {
                write!(f, "{key}")?;
            }
        }
        Ok(())
    }
}

/// A resource or data source instance: `module.a[0].data.aws_ami.x["k"]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Address {
    /// The module instance path as Terraform state's `module` writes it (`""` at the root).
    pub module: String,
    pub mode: Mode,
    pub type_: String,
    pub name: String,
    pub key: Option<Key>,
}

impl Address {
    pub fn parse(s: &str) -> Result<Self> {
        let parsed = || -> Option<Self> {
            let (module, rest) = parse_module(s)?;
            let (mode, rest) = match rest.strip_prefix("data.") {
                Some(rest) => (Mode::Data, rest),
                None => (Mode::Managed, rest),
            };
            let (type_, rest) = ident(rest)?;
            let (name, rest) = ident(rest.strip_prefix('.')?)?;
            let (key, rest) = key(rest)?;
            rest.is_empty().then(|| Self {
                module: module.to_string(),
                mode,
                type_: type_.to_string(),
                name: name.to_string(),
                key,
            })
        };
        parsed().with_context(|| invalid(s))
    }

    pub fn module_instance(&self) -> ModuleInstance {
        // The module was parsed from the same text, so it parses again.
        ModuleInstance::parse(&self.module).unwrap_or_default()
    }

    /// The address without its key: `module.a.aws_s3_bucket.b`.
    pub fn base(&self) -> String {
        Address {
            key: None,
            ..self.clone()
        }
        .to_string()
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.module.is_empty() {
            write!(f, "{}.", self.module)?;
        }
        if self.mode == Mode::Data {
            f.write_str("data.")?;
        }
        write!(f, "{}.{}", self.type_, self.name)?;
        if let Some(key) = &self.key {
            write!(f, "{key}")?;
        }
        Ok(())
    }
}

/// The module instance path of an object address (`""` at the root, and for an address that
/// does not parse, as every address was before modules).
pub fn module_of(address: &str) -> String {
    Address::parse(address)
        .map(|a| a.module)
        .unwrap_or_default()
}

/// An ephemeral resource instance's address (`module.a.ephemeral.t.n[0]`) as the data source
/// of the same module, type, name and key is written (`module.a.data.t.n[0]`); else none.
pub fn ephemeral_as_data(s: &str) -> Option<String> {
    let (_, rest) = parse_module(s)?;
    let module = &s[..s.len() - rest.len()];
    Some(format!("{module}data.{}", rest.strip_prefix("ephemeral.")?))
}

fn invalid(s: &str) -> String {
    format!("invalid address `{s}`")
}

/// The leading `module.x[key].` steps of `s`, and the rest after the last step's dot (empty
/// when `s` is only a module path).
fn parse_module(s: &str) -> Option<(ModuleInstance, &str)> {
    let mut steps = Vec::new();
    let mut rest = s;
    while let Some(after) = rest.strip_prefix("module.") {
        let (name, after) = ident(after)?;
        let (key, after) = key(after)?;
        steps.push((name.to_string(), key));
        if after.is_empty() {
            return Some((ModuleInstance(steps), ""));
        }
        rest = after.strip_prefix('.')?;
    }
    if rest.is_empty() && !s.is_empty() {
        return None; // a trailing dot
    }
    Some((ModuleInstance(steps), rest))
}

/// An identifier (a letter or `_`, then letters, digits, `_` and `-`) and the rest.
fn ident(s: &str) -> Option<(&str, &str)> {
    let first = s.chars().next()?;
    if !(first.is_alphabetic() || first == '_') {
        return None;
    }
    let end = s
        .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '-'))
        .unwrap_or(s.len());
    Some(s.split_at(end))
}

/// An optional `[0]` or `["k"]` and the rest.
fn key(s: &str) -> Option<(Option<Key>, &str)> {
    let Some(inner) = s.strip_prefix('[') else {
        return Some((None, s));
    };
    if let Some(quoted) = inner.strip_prefix('"') {
        let end = quoted.find("\"]")?;
        return Some((
            Some(Key::Str(quoted[..end].to_string())),
            &quoted[end + 2..],
        ));
    }
    let end = inner.find(']')?;
    let digits = &inner[..end];
    // Canonical only (no `[007]`), so an address prints back as it was written.
    let canonical = digits == "0" || !digits.starts_with('0');
    if digits.is_empty() || !canonical || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((Some(Key::Int(digits.parse().ok()?)), &inner[end + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_round_trip() {
        for s in [
            "aws_s3_bucket.b",
            "aws_s3_bucket.b[0]",
            "aws_s3_bucket.b[\"k\"]",
            "data.aws_ami.x",
            "module.a.aws_s3_bucket.b",
            "module.a[0].data.aws_ami.x[\"k\"]",
            "module.a[\"k\"].module.b.null_resource.x[3]",
            "module.a.module.b-c_1.null_resource.x",
        ] {
            assert_eq!(Address::parse(s).unwrap().to_string(), s);
        }
        let a = Address::parse("module.a[\"k\"].module.b.data.t.n[2]").unwrap();
        assert_eq!(a.module, "module.a[\"k\"].module.b");
        assert_eq!(
            (a.mode, a.type_.as_str(), a.name.as_str()),
            (Mode::Data, "t", "n")
        );
        assert_eq!(a.key, Some(Key::Int(2)));
        assert_eq!(a.base(), "module.a[\"k\"].module.b.data.t.n");
        assert_eq!(module_of("module.a[0].x.y"), "module.a[0]");
        assert_eq!(module_of("x.y"), "");
    }

    #[test]
    fn module_instances_round_trip() {
        for s in ["", "module.a", "module.a[0].module.b", "module.a[\"k\"]"] {
            assert_eq!(ModuleInstance::parse(s).unwrap().to_string(), s);
        }
        let a = ModuleInstance::parse("module.a").unwrap();
        let a0 = ModuleInstance::parse("module.a[0]").unwrap();
        let ab = ModuleInstance::parse("module.a.module.b").unwrap();
        assert!(ab.is_within(&a) && a.is_within(&a));
        assert!(!a0.is_within(&a) && !a.is_within(&ab));
    }

    #[test]
    fn invalid_addresses_are_refused() {
        for s in [
            "",
            "x",
            "x.",
            ".x.y",
            "x.y.z",
            "x.y[",
            "x.y[-1]",
            "x.y[a]",
            "x.y[007]",
            "x.y[\"a]",
            "x.y[0]z",
            "module.a",
            "module.a.",
            "module.a.x",
            "module..x.y",
            "1x.y",
            "data.x",
        ] {
            assert!(Address::parse(s).is_err(), "{s}");
        }
        for s in ["x.y", "module.a.", "module.a.x.y", "module", "module.a[x]"] {
            assert!(ModuleInstance::parse(s).is_err(), "{s}");
        }
    }
}
