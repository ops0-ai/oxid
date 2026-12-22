//! Cloud credentials for the backend readers and the KMS key providers (design 0008, 5.1 and
//! 6), on `reqwest` without the clouds' SDKs (decision D13). AWS stays on `aws-config`.

pub mod azure;
pub mod gcp;
