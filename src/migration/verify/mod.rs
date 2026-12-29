//! `oxid migration verify` (design 0010, 8): OpenTofu's and oxid's plans of one state copy,
//! normalized and compared. Filled in by track V; the runner is the binary's `cmd::verify`.

pub mod diff;
pub mod normalize;
pub mod reference;
pub mod report;
