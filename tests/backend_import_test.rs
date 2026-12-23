//! State import from Terraform backends (design 0008, 5.1):
//! one module per backend, each against a local server or stub, plus the workspace rule, the
//! one-state rule and sync's mirror.

mod common;

#[path = "backend_import/harness.rs"]
mod harness;

#[path = "backend_import/azurerm.rs"]
mod azurerm;
#[path = "backend_import/gcs.rs"]
mod gcs;
#[path = "backend_import/http.rs"]
mod http;
#[path = "backend_import/local.rs"]
mod local;
#[path = "backend_import/pg.rs"]
mod pg;
#[path = "backend_import/remote.rs"]
mod remote;
#[path = "backend_import/s3.rs"]
mod s3;
#[path = "backend_import/sync.rs"]
mod sync;
