//! Paths into values, and the text form of saved marks (`attr["key"][0]`).

/// The top-level attribute of a saved mark and the `["key"]` / `[0]` steps into it (`None`
/// steps: not a path this version writes; it then counts as the whole attribute).
pub fn path_steps(mark: &str) -> (&str, Option<Vec<serde_json::Value>>) {
    let (top, mut rest) = mark.split_at(mark.find('[').unwrap_or(mark.len()));
    let mut steps = Vec::new();
    while let Some(r) = rest.strip_prefix('[') {
        let mut it = serde_json::Deserializer::from_str(r).into_iter::<serde_json::Value>();
        let Some(Ok(step)) = it.next() else {
            return (top, None);
        };
        let Some(r) = r[it.byte_offset()..].strip_prefix(']') else {
            return (top, None);
        };
        steps.push(step);
        rest = r;
    }
    (top, Some(steps))
}

/// The value a saved mark points to in `state`, or its whole top-level attribute when the
/// path is not found there.
pub fn marked_value<'v>(state: &'v serde_json::Value, mark: &str) -> Option<&'v serde_json::Value> {
    let (top, steps) = path_steps(mark);
    let attr = state.get(top)?;
    let mut v = attr;
    for s in steps.iter().flatten() {
        let next = match s {
            serde_json::Value::String(k) => v.get(k.as_str()),
            n => n.as_u64().and_then(|i| v.get(i as usize)),
        };
        match next {
            Some(n) => v = n,
            None => return Some(attr),
        }
    }
    Some(v)
}

/// Replaces what each saved mark points to in `state` by `with` (its whole top-level
/// attribute when the path is not found there, e.g. an old history row whose key was
/// renamed since).
pub fn mask(state: &mut serde_json::Value, marks: &[String], with: &serde_json::Value) {
    mask_paths(state, marks, with, false)
}

/// [`mask`] for a plan's states, which share marks: nothing is masked where the path names
/// no element of a list or object that is there (a block another state has more of), or
/// meets a value not yet known or null, since nothing shows there.
pub fn mask_leaves(state: &mut serde_json::Value, marks: &[String], with: &serde_json::Value) {
    mask_paths(state, marks, with, true)
}

fn mask_paths(
    state: &mut serde_json::Value,
    marks: &[String],
    with: &serde_json::Value,
    leaves: bool,
) {
    use super::json::UNKNOWN_SENTINEL;
    for mark in marks {
        let (top, steps) = path_steps(mark);
        let Some(attr) = state.get_mut(top) else {
            continue;
        };
        let found = steps.is_some_and(|steps| {
            let mut v = &mut *attr;
            for s in &steps {
                if leaves && v.as_str() == Some(UNKNOWN_SENTINEL) {
                    return true;
                }
                // Right kind of container, but no such element: nothing to mask.
                let absent = match s {
                    serde_json::Value::String(k) => {
                        v.as_object().is_some_and(|o| !o.contains_key(k))
                    }
                    n => v
                        .as_array()
                        .is_some_and(|a| n.as_u64().is_some_and(|i| i as usize >= a.len())),
                };
                if leaves && absent {
                    return true;
                }
                let next = match s {
                    serde_json::Value::String(k) => v.get_mut(k.as_str()),
                    n => n.as_u64().and_then(|i| v.get_mut(i as usize)),
                };
                match next {
                    Some(n) => v = n,
                    None => return false,
                }
            }
            // A null shows nothing, as OpenTofu leaves a block's unset sensitive attribute out.
            if !(leaves && v.is_null()) {
                *v = with.clone();
            }
            true
        });
        if !found {
            *attr = with.clone();
        }
    }
}

// ─── Typed paths ────────────────────────────────────────────────────────────

/// One step into a value: an object attribute, a map key, or a list or tuple position.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Step {
    Attr(String),
    Key(String),
    Index(u64),
}

/// A path into a value (cty's `Path`), from the value itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Path(pub Vec<Step>);

impl Path {
    /// The saved-mark text form, `attr["key"][0]`: the top-level attribute, then a step per
    /// key or position (an attribute below the top is written as a key). `None` for a path
    /// that does not start at an attribute.
    pub fn to_mark_text(&self) -> Option<String> {
        let (Step::Attr(top) | Step::Key(top), rest) = self.0.split_first()? else {
            return None;
        };
        let mut out = top.clone();
        for s in rest {
            match s {
                Step::Attr(k) | Step::Key(k) => {
                    out.push_str(&format!("[{}]", serde_json::Value::from(k.as_str())))
                }
                Step::Index(i) => out.push_str(&format!("[{i}]")),
            }
        }
        Some(out)
    }

    /// A path read from its saved-mark text: keys as [`Step::Key`], which marks a map key or
    /// an object attribute alike. Steps that do not read stand for the whole attribute, as
    /// [`path_steps`] says.
    pub fn from_mark_text(mark: &str) -> Path {
        let (top, steps) = path_steps(mark);
        let top = Step::Attr(top.to_string());
        let steps = steps.unwrap_or_default().into_iter().map(|s| match s {
            serde_json::Value::String(k) => Some(Step::Key(k)),
            n => n.as_u64().map(Step::Index),
        });
        match steps.collect::<Option<Vec<_>>>() {
            Some(rest) => Path([vec![top], rest].concat()),
            None => Path(vec![top]),
        }
    }
}

/// As OpenTofu prints a path in messages (`tfdiags.FormatCtyPath`): `.attr`, `["key"]`, `[0]`.
impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for s in &self.0 {
            match s {
                Step::Attr(a) => write!(f, ".{a}")?,
                Step::Key(k) => write!(f, "[{}]", super::set::go_quote(k))?,
                Step::Index(i) => write!(f, "[{i}]")?,
            }
        }
        Ok(())
    }
}
