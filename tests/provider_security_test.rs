//! Provider supply-chain checks: checksums, SHA256SUMS, OpenPGP signatures, lock file, zip-slip.
//! No network except the #[ignore]d test at the bottom.

use std::collections::HashMap;
use std::io::Write;

use oxid::provider::cache::{ProviderCache, VERIFIED_MARKER};
use oxid::provider::lockfile::LockFile;
use oxid::provider::registry::{
    extract_provider_archive, h1_hash, parse_sha256sums, select_version, sha256_hex,
    verify_archive_checksum, verify_detached_signature,
};

// ── checksums ──────────────────────────────────────────────────────────────

#[test]
fn checksum_mismatch_is_refused() {
    let zip = b"pretend this is a provider zip";
    let good = sha256_hex(zip);
    let name = "terraform-provider-x_1.0.0_linux_amd64.zip".to_string();
    let sums: HashMap<String, String> = [(name.clone(), good.clone())].into();

    assert_eq!(
        verify_archive_checksum(zip, &good, &sums, &name).unwrap(),
        good
    );
    // Registry shasum is compared case-insensitively.
    assert!(verify_archive_checksum(zip, &good.to_uppercase(), &sums, &name).is_ok());

    // Tampered archive / wrong registry shasum.
    assert!(verify_archive_checksum(b"evil", &good, &sums, &name).is_err());
    let wrong = "0".repeat(64);
    assert!(verify_archive_checksum(zip, &wrong, &sums, &name).is_err());

    // SHA256SUMS disagrees with registry.
    let bad_sums: HashMap<String, String> = [(name.clone(), wrong)].into();
    assert!(verify_archive_checksum(zip, &good, &bad_sums, &name).is_err());

    // Not listed in SHA256SUMS.
    assert!(verify_archive_checksum(zip, &good, &sums, "other.zip").is_err());
}

#[test]
fn sha256sums_parsing() {
    let a = "a".repeat(64);
    let b = "B".repeat(64);
    let text = format!("{a}  terraform-provider-x_1.0.0_linux_amd64.zip\n{b} *terraform-provider-x_1.0.0_darwin_arm64.zip\n\n");
    let sums = parse_sha256sums(&text).unwrap();
    assert_eq!(sums.len(), 2);
    assert_eq!(sums["terraform-provider-x_1.0.0_linux_amd64.zip"], a);
    assert_eq!(
        sums["terraform-provider-x_1.0.0_darwin_arm64.zip"],
        "b".repeat(64)
    );

    assert!(parse_sha256sums("nothex  file.zip").is_err());
    assert!(parse_sha256sums(&format!("{}  ", "a".repeat(64))).is_err());
    assert!(parse_sha256sums(&format!("{}x  file.zip", "a".repeat(63))).is_err());
}

// ── lock file ──────────────────────────────────────────────────────────────

const TF_LOCK: &str = r#"# This file is maintained automatically by "terraform init".
# Manual edits may be lost in future updates.

provider "registry.terraform.io/hashicorp/aws" {
  version     = "5.70.0"
  constraints = "~> 5.0"
  hashes = [
    "h1:abc=",
    "zh:1111111111111111111111111111111111111111111111111111111111111111",
  ]
}

provider "registry.terraform.io/hashicorp/random" {
  version = "3.6.0"
  hashes = [
    "zh:2222222222222222222222222222222222222222222222222222222222222222",
  ]
}
"#;

#[test]
fn lock_file_round_trip_preserves_other_providers() {
    let mut lock = LockFile::parse(TF_LOCK).unwrap();
    assert_eq!(lock.providers.len(), 2);
    let aws = &lock.providers["registry.terraform.io/hashicorp/aws"];
    assert_eq!(aws.version, "5.70.0");
    assert_eq!(aws.constraints.as_deref(), Some("~> 5.0"));
    assert_eq!(aws.hashes.len(), 2);

    // Same version: hashes are merged, existing h1: kept.
    let rnd = "registry.terraform.io/hashicorp/random";
    lock.record(rnd, "3.6.0", vec![format!("zh:{}", "3".repeat(64))]);
    assert_eq!(lock.providers[rnd].hashes.len(), 2);
    // New version: old hashes dropped.
    lock.record(rnd, "3.7.0", vec![format!("zh:{}", "4".repeat(64))]);
    assert_eq!(lock.providers[rnd].version, "3.7.0");
    assert_eq!(
        lock.providers[rnd].hashes,
        vec![format!("zh:{}", "4".repeat(64))]
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(".terraform.lock.hcl");
    lock.save(&path).unwrap();
    let reparsed = LockFile::load(&path).unwrap();
    assert_eq!(reparsed, lock);
    assert_eq!(
        reparsed.providers["registry.terraform.io/hashicorp/aws"],
        LockFile::parse(TF_LOCK).unwrap().providers["registry.terraform.io/hashicorp/aws"]
    );

    // Missing file is an empty lock.
    assert!(LockFile::load(&dir.path().join("nope.hcl"))
        .unwrap()
        .providers
        .is_empty());
}

#[test]
fn lock_file_verify() {
    let lock = LockFile::parse(TF_LOCK).unwrap();
    let aws = "registry.terraform.io/hashicorp/aws";
    let good = format!("zh:{}", "1".repeat(64));
    let bad = format!("zh:{}", "9".repeat(64));
    assert!(lock.verify(aws, "5.70.0", &[good]).is_ok());
    assert!(lock
        .verify(aws, "5.70.0", std::slice::from_ref(&bad))
        .is_err());
    // Unlocked provider or a different (upgraded) version is not a hash mismatch.
    assert!(lock
        .verify(
            "registry.terraform.io/x/y",
            "1.0.0",
            std::slice::from_ref(&bad)
        )
        .is_ok());
    assert!(lock.verify(aws, "5.71.0", &[bad]).is_ok());
}

#[test]
fn lock_file_rejects_malformed() {
    assert!(LockFile::parse("provider \"a/b/c\" {\n  hashes = []\n}\n").is_err());
    assert!(LockFile::parse("provider \"a/b/c\" {\n  version = 1\n}\n").is_err());
    assert!(LockFile::parse("provider {\n  version = \"1\"\n}\n").is_err());
}

// ── OpenPGP signatures ─────────────────────────────────────────────────────

mod gpg {
    use pgp::composed::{
        ArmorOptions, DetachedSignature, KeyType, SecretKeyParamsBuilder, SignedPublicKey,
        SignedSecretKey,
    };
    use pgp::crypto::hash::HashAlgorithm;
    use pgp::types::Password;

    pub fn keypair(uid: &str) -> (SignedSecretKey, String) {
        let mut params = SecretKeyParamsBuilder::default();
        params
            .key_type(KeyType::Ed25519Legacy)
            .can_certify(true)
            .can_sign(true)
            .primary_user_id(uid.into());
        let secret = params
            .build()
            .unwrap()
            .generate(rand::thread_rng())
            .unwrap();
        let public = SignedPublicKey::from(secret.clone())
            .to_armored_string(ArmorOptions::default())
            .unwrap();
        (secret, public)
    }

    pub fn sign(key: &SignedSecretKey, data: &[u8]) -> DetachedSignature {
        DetachedSignature::sign_binary_data(
            rand::thread_rng(),
            &key.primary_key,
            &Password::empty(),
            HashAlgorithm::Sha256,
            data,
        )
        .unwrap()
    }
}

#[test]
fn signature_verification() {
    use pgp::composed::ArmorOptions;
    use pgp::ser::Serialize;

    let sums = b"aaaa  terraform-provider-x_1.0.0_linux_amd64.zip\n";
    let (secret, public) = gpg::keypair("Signer <s@example.com>");
    let (_, other_public) = gpg::keypair("Other <o@example.com>");
    let sig = gpg::sign(&secret, sums);
    let sig_bin = sig.to_bytes().unwrap();
    let sig_armor = sig.to_armored_bytes(ArmorOptions::default()).unwrap();

    // Binary (what registries serve) and armored signatures both verify.
    verify_detached_signature(sums, &sig_bin, std::slice::from_ref(&public)).unwrap();
    verify_detached_signature(sums, &sig_armor, std::slice::from_ref(&public)).unwrap();
    // Any one of several keys may match.
    verify_detached_signature(sums, &sig_bin, &[other_public.clone(), public.clone()]).unwrap();

    // Tampered content, wrong key, no keys, garbage signature: all refused.
    assert!(
        verify_detached_signature(b"tampered", &sig_bin, std::slice::from_ref(&public)).is_err()
    );
    assert!(verify_detached_signature(sums, &sig_bin, &[other_public]).is_err());
    assert!(verify_detached_signature(sums, &sig_bin, &[]).is_err());
    assert!(verify_detached_signature(sums, b"not a signature", &[public]).is_err());
}

// ── zip extraction ─────────────────────────────────────────────────────────

fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = zip::ZipWriter::new(&mut buf);
        for (name, data) in entries {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(data).unwrap();
        }
        zip.finish().unwrap();
    }
    buf.into_inner()
}

#[test]
fn extraction_blocks_zip_slip() {
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dest");
    std::fs::create_dir(&dest).unwrap();

    let ok = make_zip(&[
        ("terraform-provider-x_v1.0.0", b"bin"),
        ("../LICENSE", b"ignored, never written"),
    ]);
    let bin = extract_provider_archive(&ok, &dest).unwrap();
    assert_eq!(bin, dest.join("terraform-provider-x_v1.0.0"));
    assert!(!dir.path().join("LICENSE").exists());

    let evil = make_zip(&[("terraform-provider-x/../../evil", b"pwned")]);
    assert!(extract_provider_archive(&evil, &dest).is_err());
    assert!(!dir.path().join("evil").exists());

    assert!(extract_provider_archive(b"not a zip", &dest).is_err());
}

// ── cache metadata ─────────────────────────────────────────────────────────

#[test]
fn cache_requires_verification_record_and_matching_lock() {
    let dir = tempfile::tempdir().unwrap();
    let lock_path = dir.path().join(".terraform.lock.hcl");
    let cache = ProviderCache::new(dir.path().join("providers")).with_lock_file(lock_path.clone());
    let vdir = cache.version_dir("hashicorp", "random", "3.6.0");
    std::fs::create_dir_all(&vdir).unwrap();
    std::fs::write(vdir.join("terraform-provider-random_v3.6.0_x5"), b"bin").unwrap();

    // Binary without a verification record is not trusted.
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    assert!(cache
        .find("hashicorp", "random", ">= 1.0")
        .unwrap()
        .is_none());

    // Recorded hash, no lock file: trusted.
    let zh = format!("zh:{}", "2".repeat(64));
    std::fs::write(vdir.join(VERIFIED_MARKER), format!("{zh}\n")).unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_some());
    assert!(cache
        .find("hashicorp", "random", ">= 1.0")
        .unwrap()
        .is_some());

    // Lock file agrees (TF_LOCK pins random 3.6.0 to zh:222...).
    std::fs::write(&lock_path, TF_LOCK).unwrap();
    assert!(cache
        .find("hashicorp", "random", "~> 3.0")
        .unwrap()
        .is_some());
    // Constraint moved past the locked version: not served from cache.
    assert!(cache
        .find("hashicorp", "random", "~> 4.0")
        .unwrap()
        .is_none());

    // Lock file disagrees: refuse.
    std::fs::write(
        &lock_path,
        TF_LOCK.replace(&"2".repeat(64), &"5".repeat(64)),
    )
    .unwrap();
    assert!(cache.find_exact("hashicorp", "random", "3.6.0").is_err());
}

// ── h1 hash + version pinning ──────────────────────────────────────────────

#[test]
fn h1_hash_is_order_independent_and_content_sensitive() {
    // The algorithm was checked manually: it reproduces the h1: that `terraform providers lock`
    // writes for hashicorp/random 3.9.1 darwin_arm64 (PlW+UZ4E...).
    let a = make_zip(&[("terraform-provider-x_v1", b"bin"), ("LICENSE", b"MIT")]);
    let b = make_zip(&[("LICENSE", b"MIT"), ("terraform-provider-x_v1", b"bin")]);
    let c = make_zip(&[("LICENSE", b"MIT"), ("terraform-provider-x_v1", b"BIN")]);
    let ha = h1_hash(&a).unwrap();
    assert!(ha.starts_with("h1:"));
    assert_eq!(ha, h1_hash(&b).unwrap());
    assert_ne!(ha, h1_hash(&c).unwrap());

    // A lock file holding only h1: hashes (mirror installs) accepts the matching package.
    let lock = LockFile::parse(&format!(
        "provider \"registry.terraform.io/x/y\" {{\n  version = \"1.0.0\"\n  hashes = [\"{ha}\"]\n}}\n"
    ))
    .unwrap();
    let zh = format!("zh:{}", sha256_hex(&a));
    assert!(lock
        .verify("registry.terraform.io/x/y", "1.0.0", &[zh.clone(), ha])
        .is_ok());
    assert!(lock
        .verify("registry.terraform.io/x/y", "1.0.0", &[zh])
        .is_err());
}

#[test]
fn locked_version_wins_when_it_satisfies_constraint() {
    let versions: Vec<String> = ["3.7.0", "3.6.0", "2.0.0"].map(String::from).to_vec();
    assert_eq!(select_version(&versions, "~> 3.0", None).unwrap(), "3.7.0");
    assert_eq!(
        select_version(&versions, "~> 3.0", Some("3.6.0")).unwrap(),
        "3.6.0"
    );
    assert_eq!(
        select_version(&versions, ">= 0.0.0", Some("3.6.0")).unwrap(),
        "3.6.0"
    );
    // Lock no longer satisfies the constraint: newest match wins (lock entry gets re-recorded).
    assert_eq!(
        select_version(&versions, "~> 3.0", Some("2.0.0")).unwrap(),
        "3.7.0"
    );
    // Exact constraint always wins.
    assert_eq!(
        select_version(&versions, "2.0.0", Some("3.6.0")).unwrap(),
        "2.0.0"
    );
    assert!(select_version(&versions, "9.9.9", None).is_err());
    // Used to panic (empty version after "~>").
    assert!(select_version(&versions, "~>", None).is_err());
}

// ── network ────────────────────────────────────────────────────────────────

#[tokio::test]
#[ignore = "network: downloads hashicorp/random from registry.terraform.io"]
async fn real_provider_download_is_verified() {
    use oxid::provider::registry::RegistryClient;

    let dir = tempfile::tempdir().unwrap();
    let lock_path = dir.path().join(".terraform.lock.hcl");
    let client = RegistryClient::new().with_lock_file(lock_path.clone());
    let info = client
        .get_download_info("hashicorp", "random", "3.6.0")
        .await
        .unwrap();
    let bin = client
        .download_provider(&info, &dir.path().join("random"))
        .await
        .unwrap();
    assert!(bin.exists());
    let lock = LockFile::load(&lock_path).unwrap();
    assert!(lock.providers["registry.terraform.io/hashicorp/random"]
        .hashes
        .contains(&format!("zh:{}", info.shasum)));
}
