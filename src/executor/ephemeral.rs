//! The ephemeral resource instances a walk has open (design 0008, 3.6): opened when needed,
//! renewed and closed. Track C builds it.

/// Every open ephemeral handle of one walk. Empty: nothing opens one yet.
#[derive(Debug, Default)]
pub struct EphemeralHandles {}
