//! A client-side deadline on every PostgreSQL read (design 0009, 9.2).

use super::backend::StateBackend;

/// Wrap a PostgreSQL backend so its reads are bounded.
// shortcut: returns the backend unchanged (interface commit); track S adds the `Bounded` wrapper.
pub fn wrap(backend: Box<dyn StateBackend>) -> Box<dyn StateBackend> {
    backend
}
