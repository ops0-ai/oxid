//! Recovering from runs that died mid-operation (design 0010, 10): journal rows whose outcome
//! is unknown are quarantined until a person reconciles them (`oxid state pending`).

pub mod quarantine;
