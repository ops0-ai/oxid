//! A `.tf` file, as `oxid plan` and `validate` read one.
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = oxid::hcl::parser::parse_hcl(text, std::path::Path::new("fuzz.tf"));
    }
});
