//! The commands of design 0010 (0.11.4): `oxid migration` and `oxid state pending inspect |
//! reconcile`, with the hooks other commands call (`guard`). Binary-only: they use `main.rs`'s
//! helpers through `crate::`; their pure logic lives in the library (`migration`, `recovery`).

pub mod assess;
pub mod bulk;
pub mod bundle;
pub mod cutover;
pub mod guard;
pub mod handback;
pub mod migration;
pub mod pending;
pub mod status;
pub mod verify;

/// The refusal (`unsupported`) of a command this oxid does not have yet.
pub fn not_built(command: &str) -> anyhow::Error {
    crate::state::error::Refused::error(
        "unsupported",
        format!("`{command}` is not built yet: this oxid cannot run it."),
    )
}
