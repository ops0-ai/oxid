//! A `.tf.json` file.
#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = oxid::hcl::json_parser::parse_tf_json(text, std::path::Path::new("fuzz.tf.json"));
    }
});
