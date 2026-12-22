//! State import from Terraform backends (design 0008, 5.1): one module per backend, each its
//! track's own file under `tests/backend_import/`.

#[path = "backend_import/azurerm.rs"]
mod azurerm;
#[path = "backend_import/gcs.rs"]
mod gcs;
#[path = "backend_import/http.rs"]
mod http;
#[path = "backend_import/pg.rs"]
mod pg;
#[path = "backend_import/remote.rs"]
mod remote;
#[path = "backend_import/s3.rs"]
mod s3;
