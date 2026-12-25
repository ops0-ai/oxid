//! The small files oxid reads beside a configuration: the first byte picks the provider lock
//! file, the CLI configuration (`.terraformrc`) or an `encryption` block (`TF_ENCRYPTION`).
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((first, rest)) = data.split_first() else {
        return;
    };
    let Ok(text) = std::str::from_utf8(rest) else {
        return;
    };
    match first % 3 {
        0 => drop(oxid::provider::lockfile::LockFile::parse(text)),
        1 => drop(oxid::svchost::parse_cli_config_hcl(text)),
        _ => drop(oxid::state::tofu_encryption::parse(text)),
    }
});
