//! SQLite's integrity check after a run ended uncleanly (design 0010, 10.6): `PRAGMA
//! integrity_check`, once per crashed run, refused `state_corrupt` on any answer but `ok`.
//! Filled in by track S3; `StateBackend::integrity_check` reports nothing until then.
