//! A Terraform or OpenTofu state file, plain or in OpenTofu's encrypted envelope, as `init`,
//! `import tfstate` and `terraform_remote_state` read one.
#![no_main]
use libfuzzer_sys::fuzz_target;
use oxid::state::tofu_encryption;
use std::sync::OnceLock;

// The configuration of tests/fixtures/encryption/sha256.tfstate.
const ENCRYPTION: &str = r#"
key_provider "pbkdf2" "main" {
  passphrase               = "another-long-passphrase"
  hash_function            = "sha256"
  iterations               = 200000
  key_length               = 16
  encrypted_metadata_alias = "custom"
}
method "aes_gcm" "main" {
  keys = key_provider.pbkdf2.main
  aad  = [1, 2, 3]
}
state {
  method = method.aes_gcm.main
}
"#;

fuzz_target!(|data: &[u8]| {
    static CFG: OnceLock<oxid::config::types::EncryptionConfig> = OnceLock::new();
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let _ = oxid::state::models::TfState::parse(text);
    if tofu_encryption::is_encrypted(text) {
        let cfg = CFG.get_or_init(|| tofu_encryption::parse(ENCRYPTION).unwrap());
        if let Ok(plain) =
            tofu_encryption::decrypt(text, cfg, tofu_encryption::Target::State, &|_| Ok(None))
        {
            let _ = oxid::state::models::TfState::parse(&plain);
        }
    }
});
