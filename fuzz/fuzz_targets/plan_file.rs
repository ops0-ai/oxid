//! A saved plan file: its encryption envelope (`OXID_PLAN_*`), then the plan it holds. The
//! integrity check before the decode is a SHA-256 the fuzzer cannot forge, so the decode is
//! fed directly.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::state::crypto::{open_file, FileKind};

fuzz_target!(|data: &[u8]| {
    let _ = open_file(FileKind::Plan, data.to_vec());
    let _ = serde_json::from_slice::<oxid::executor::engine::PlanSummary>(data);
});
