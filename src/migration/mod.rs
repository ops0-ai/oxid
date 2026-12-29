//! Moving a workspace from Terraform or OpenTofu to oxid (design 0010): the migration record's
//! states (`record`), `oxid migration assess`'s report (`report`), the fidelity report of an
//! import or sync (`fidelity`) and `oxid migration verify`'s comparison (`verify`). Pure logic,
//! tested from `tests/`; the commands live in the binary's `cmd` module.

pub mod fidelity;
pub mod record;
pub mod report;
pub mod verify;
