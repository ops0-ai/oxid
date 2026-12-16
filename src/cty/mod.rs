//! cty's value model, as OpenTofu evaluates with it (go-cty v1.17.0): types, values with their
//! type, unknowns and marks, numbers with their precision, set order, conversion and
//! unification, type constraints, and the JSON and msgpack codecs.
//!
//! The evaluator, the provider codec and the state layer all use it, so it depends on none of
//! them.

pub mod convert;
pub mod json;
pub mod msgpack;
pub mod number;
pub mod path;
pub mod set;
pub mod typeexpr;
pub mod types;
pub(crate) mod unicode15;
pub mod value;

// The binary compiles this module too and uses only part of it.
#[allow(unused_imports)]
pub use convert::{convert, unify, ConvertError};
pub use number::Number;
pub use path::{Path, Step};
#[allow(unused_imports)]
pub use types::{ObjectType, Type};
#[allow(unused_imports)]
pub use value::{Marks, Refinement, Value};

/// How deeply the decoders nest values: deeper input is refused rather than risking the stack
/// of a 2 MiB thread in a debug build, where about 250 levels through decoding, equality and
/// the codecs overflow it (`tests/cty_test.rs` runs the limit on such a thread). Go has no
/// such limit; real configurations and provider values stay far below it.
pub(crate) const MAX_DEPTH: usize = 100;

/// A feature oxid does not evaluate yet, where OpenTofu would give a value. `try` and `can`
/// re-raise it: falling back would silently give a different value than OpenTofu.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Unsupported(pub String);
