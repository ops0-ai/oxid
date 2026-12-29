//! Design 0010 (12.4), owned by track K: saved plan format `oxid-plan-v2` and its keyed commitments.

use oxid::state::commit_key::hkdf_sha256;

/// RFC 5869, test case 1: the first 32 bytes of its output (one block).
#[test]
fn test_hkdf_sha256_rfc5869_case_1() {
    let salt: Vec<u8> = (0x00..=0x0c).collect();
    let info: Vec<u8> = (0xf0..=0xf9).collect();
    assert_eq!(
        hex::encode(hkdf_sha256(&[0x0b; 22], &salt, &info)),
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
    );
}
