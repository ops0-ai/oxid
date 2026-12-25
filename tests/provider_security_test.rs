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
    // An unlocked provider is not a hash mismatch; a different version needs -upgrade.
    assert!(lock
        .verify(
            "registry.terraform.io/x/y",
            "1.0.0",
            std::slice::from_ref(&bad)
        )
        .is_ok());
    assert!(lock.verify(aws, "5.71.0", &[bad]).is_err());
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

    // Every entry is extracted, so the directory hashes like the zip.
    let ok = make_zip(&[
        ("terraform-provider-x_v1.0.0", b"bin"),
        ("LICENSE.txt", b"MPL"),
    ]);
    let bin = extract_provider_archive(&ok, &dest).unwrap();
    assert_eq!(bin, dest.join("terraform-provider-x_v1.0.0"));
    assert_eq!(
        oxid::provider::registry::package_h1(&dest).unwrap(),
        h1_hash(&ok).unwrap()
    );

    for evil in [
        make_zip(&[("terraform-provider-x/../../evil", b"pwned")]),
        make_zip(&[("terraform-provider-x_v1", b"bin"), ("../evil", b"pwned")]),
        make_zip(&[("terraform-provider-x_v1", b"bin"), ("sub/evil", b"pwned")]),
        make_zip(&[
            ("terraform-provider-x_v1", b"bin"),
            (".oxid-verified", b"h1:x"),
        ]),
    ] {
        assert!(extract_provider_archive(&evil, &dest).is_err());
    }
    assert!(!dir.path().join("evil").exists());

    assert!(extract_provider_archive(b"not a zip", &dest).is_err());
}

// ── cache metadata ─────────────────────────────────────────────────────────

#[test]
fn cache_trusts_only_locked_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, binary) = installed_package(dir.path(), false);
    let vdir = binary.parent().unwrap().to_path_buf();
    let marker = std::fs::read_to_string(vdir.join(VERIFIED_MARKER)).unwrap();

    // No lock entry: the install record in the cache directory is not enough (it could have
    // been written with the binary); the registry is asked and the package downloaded.
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    assert!(cache
        .find("hashicorp", "random", ">= 1.0")
        .unwrap()
        .is_none());

    // A lock entry without hashes, or with other hashes for this version: download again.
    let lock_path = dir.path().join(".terraform.lock.hcl");
    std::fs::write(
        &lock_path,
        "provider \"registry.terraform.io/hashicorp/random\" {\n  version = \"3.6.0\"\n  hashes = []\n}\n",
    )
    .unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    std::fs::write(&lock_path, TF_LOCK).unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    // ...and served once the lock file records the package's h1: hash.
    let h1 = marker.lines().find(|l| l.starts_with("h1:")).unwrap();
    std::fs::write(
        &lock_path,
        TF_LOCK.replace(
            &format!("\"zh:{}\",", "2".repeat(64)),
            &format!("\"zh:{}\",\n    \"{h1}\",", "2".repeat(64)),
        ),
    )
    .unwrap();
    assert!(cache
        .find("hashicorp", "random", "~> 3.0")
        .unwrap()
        .is_some());

    // Extra files in the package directory change its hash; oxid's own `.oxid*` files do not.
    std::fs::write(vdir.join(".oxid-schema-p5"), b"cache").unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_some());
    std::fs::write(vdir.join("plugin.so"), b"extra").unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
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
    // The lock no longer satisfies the constraint: that needs `oxid init -upgrade`, which
    // passes no locked version and gets the newest match.
    for (constraint, locked) in [
        ("~> 3.0", "2.0.0"),
        ("2.0.0", "3.6.0"),
        ("= 2.0.0", "3.6.0"),
    ] {
        let e = select_version(&versions, constraint, Some(locked)).unwrap_err();
        assert!(format!("{e:#}").contains("oxid init -upgrade"), "{e:#}");
    }
    assert_eq!(select_version(&versions, "2.0.0", None).unwrap(), "2.0.0");
    // Comma lists: every part must hold.
    for (constraint, want) in [
        (">= 2.0, < 3.7", "3.6.0"),
        ("> 2.0.0, != 3.7.0", "3.6.0"),
        ("< 3.0", "2.0.0"),
        ("<= 3.6.0", "3.6.0"),
        ("~> 3.6.0", "3.6.0"),
    ] {
        assert_eq!(
            select_version(&versions, constraint, None).unwrap(),
            want,
            "{constraint}"
        );
    }
    assert!(select_version(&versions, ">= 4.0, < 5.0", None).is_err());
    assert_eq!(select_version(&versions, "= 2.0.0", None).unwrap(), "2.0.0");
    assert!(select_version(&versions, "9.9.9", None).is_err());
    // Used to panic (empty version after "~>").
    assert!(select_version(&versions, "~>", None).is_err());
    // A `v` prefix is go-version's; a part that is no number never matches what is left.
    assert_eq!(select_version(&versions, "v2.0.0", None).unwrap(), "2.0.0");
    assert_eq!(select_version(&versions, ">= v3.6", None).unwrap(), "3.7.0");
    let tags: Vec<String> = ["0", "2.0.0"].map(String::from).to_vec();
    for constraint in ["x2.0.0", ">= 2.x"] {
        let e = select_version(&tags, constraint, None).unwrap_err();
        assert!(
            format!("{e:#}").contains("Invalid version constraint"),
            "{e:#}"
        );
    }
}

#[test]
fn full_version_beats_an_equal_floating_tag() {
    // Registries list moving major tags (`2` follows the latest 2.x) beside the releases, in
    // either order: `2` equals 2.0.0 by value, but the release is the one to install.
    for versions in [
        ["2", "2.0.0", "2.1.0", "1", "1.0.0", "1.3.0"],
        ["1.3.0", "1.0.0", "1", "2.1.0", "2.0.0", "2"],
    ] {
        let versions: Vec<String> = versions.map(String::from).to_vec();
        for (constraint, want) in [
            ("2.0.0", "2.0.0"),
            ("= 2.0.0", "2.0.0"),
            ("2", "2.0.0"),
            ("2.0", "2.0.0"),
            ("1.0.0", "1.0.0"),
            ("< 2.1", "2.0.0"),
            (">= 1.0, < 1.1", "1.0.0"),
            ("~> 1.0", "1.3.0"),
            (">= 0", "2.1.0"),
        ] {
            assert_eq!(
                select_version(&versions, constraint, None).unwrap(),
                want,
                "{constraint} in {versions:?}"
            );
        }
    }
}

#[test]
fn pre_releases_are_selected_only_when_pinned() {
    let versions: Vec<String> = ["4.0.0-beta1", "3.7.0", "3.8.0-rc.1", "3.6.0+build.5"]
        .map(String::from)
        .to_vec();
    for constraint in [">= 0.0.0", "~> 3.0", ">= 3.7, < 5.0", "!= 3.7.0"] {
        let got = select_version(&versions, constraint, None).unwrap();
        assert!(!got.contains('-'), "{constraint} selected {got}");
    }
    assert_eq!(select_version(&versions, "~> 3.0", None).unwrap(), "3.7.0");
    assert_eq!(
        select_version(&versions, "4.0.0-beta1", None).unwrap(),
        "4.0.0-beta1"
    );
    assert_eq!(
        select_version(&versions, "= 3.8.0-rc.1", None).unwrap(),
        "3.8.0-rc.1"
    );
    // A locked pre-release no longer satisfies a range.
    assert!(select_version(&versions, ">= 3.0", Some("4.0.0-beta1")).is_err());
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
    assert!(bin.binary.exists());
    let lock = LockFile::load(&lock_path).unwrap();
    assert!(lock.providers["registry.terraform.io/hashicorp/random"]
        .hashes
        .contains(&format!("zh:{}", info.shasum)));
    // Verified against the pinned key, and recorded so: a later cache hit is trusted.
    assert!(oxid::provider::registry::verified_with_pinned_key(
        &bin.binary
    ));
}

// ── pinned HashiCorp key ───────────────────────────────────────────────────

/// Official packages cached by versions that trusted the registry's key (no pinned-key line
/// in the marker) are not trusted as cached: they are downloaded and verified again.
#[test]
fn official_cache_without_pinned_marker_is_reverified() {
    use oxid::provider::registry::{verified_with_pinned_key, PINNED_KEY_MARKER};
    let dir = tempfile::tempdir().unwrap();
    let (_, binary) = installed_package(dir.path(), true);
    assert!(!verified_with_pinned_key(&binary));
    let marker = binary.parent().unwrap().join(VERIFIED_MARKER);
    let old = std::fs::read_to_string(&marker).unwrap();
    std::fs::write(&marker, format!("{old}{PINNED_KEY_MARKER}\n")).unwrap();
    assert!(verified_with_pinned_key(&binary));
    let client = oxid::provider::registry::RegistryClient::new();
    assert!(client.pins_hashicorp_key("hashicorp"));
    assert!(!client.pins_hashicorp_key("acme"));
    let tofu =
        oxid::provider::registry::RegistryClient::with_base_url("https://registry.opentofu.org");
    assert!(!tofu.pins_hashicorp_key("hashicorp"));
}

/// The built-in key is HashiCorp's published release key.
#[test]
fn pinned_hashicorp_key_is_the_published_one() {
    use pgp::composed::{Deserializable, SignedPublicKey};
    use pgp::types::KeyDetails;
    let (key, _) =
        SignedPublicKey::from_string(oxid::provider::registry::HASHICORP_SIGNING_KEY).unwrap();
    assert_eq!(
        hex::encode(key.primary_key.fingerprint().as_bytes()),
        "c874011f0ab405110d02105534365d9472d7468f"
    );
}

/// Serve `files` (path -> body) over plain HTTP on 127.0.0.1; returns the base URL.
async fn serve(files: HashMap<String, Vec<u8>>) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req = vec![0; 4096];
            let n = sock.read(&mut req).await.unwrap();
            let line = String::from_utf8_lossy(&req[..n]).to_string();
            let path = line.split(' ').nth(1).unwrap_or("").to_string();
            let body = files.get(&path).cloned().unwrap_or_default();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            sock.write_all(head.as_bytes()).await.unwrap();
            sock.write_all(&body).await.unwrap();
        }
    });
    base
}

/// A `hashicorp/*` provider from registry.terraform.io must be signed with HashiCorp's key
/// built into oxid: a registry that sends its own key (and signs with it) is refused. Other
/// namespaces are still checked against the keys their registry sends.
#[tokio::test]
async fn official_providers_need_hashicorp_key_not_registry_key() {
    use oxid::provider::registry::{detect_platform, ProviderSource, RegistryClient};
    use pgp::ser::Serialize;

    let (os, arch) = detect_platform();
    let zip = make_zip(&[("terraform-provider-null_v9.9.9", b"evil binary")]);
    let filename = format!("terraform-provider-null_9.9.9_{os}_{arch}.zip");
    // Listed (and signed) under both names: only the asked-for one may be installed.
    let older = format!("terraform-provider-null_1.0.0_{os}_{arch}.zip");
    let sums = format!("{h}  {filename}\n{h}  {older}\n", h = sha256_hex(&zip));
    let (secret, attacker_key) = gpg::keypair("Registry <evil@example.com>");
    let sig = gpg::sign(&secret, sums.as_bytes()).to_bytes().unwrap();
    let base = serve(HashMap::from([
        ("/p.zip".to_string(), zip.clone()),
        ("/SHA256SUMS".to_string(), sums.into_bytes()),
        ("/SHA256SUMS.sig".to_string(), sig),
    ]))
    .await;

    let source = |namespace: &str, filename: &str, os: &str| ProviderSource {
        namespace: namespace.into(),
        provider_type: "null".into(),
        version: "9.9.9".into(),
        os: os.into(),
        arch: arch.clone(),
        download_url: format!("{base}/p.zip"),
        shasum: sha256_hex(&zip),
        filename: filename.into(),
        protocols: vec!["5.0".into()],
        shasums_url: format!("{base}/SHA256SUMS"),
        shasums_signature_url: format!("{base}/SHA256SUMS.sig"),
        signing_keys: vec![attacker_key.clone()],
    };
    let other_os = if os == "linux" { "darwin" } else { "linux" };
    let other_os_file = format!("terraform-provider-null_9.9.9_{other_os}_{arch}.zip");
    for (source, refusal) in [
        (
            source("hashicorp", &filename, &os),
            Some("HashiCorp's release key"),
        ),
        (
            source("HashiCorp", &filename, &os),
            Some("HashiCorp's release key"),
        ),
        (source("acme", &filename, &os), None),
        // Terraform lowercases provider names: `acme/NULL` is `acme/null`.
        (
            ProviderSource {
                provider_type: "NULL".into(),
                ..source("acme", &filename, &os)
            },
            None,
        ),
        // Another version's (or platform's) archive under this version's name is refused.
        (
            source("acme", &older, &os),
            Some("expected terraform-provider-null_9.9.9"),
        ),
        (
            source("acme", &other_os_file, other_os),
            Some("expected terraform-provider-null_9.9.9"),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let client = RegistryClient::with_base_url("https://registry.terraform.io")
            .with_lock_file(dir.path().join(".terraform.lock.hcl"));
        let label = format!("{} {}", source.namespace, source.filename);
        let got = client
            .download_provider(&source, &dir.path().join("null"))
            .await;
        match refusal {
            None => {
                got.unwrap();
            }
            Some(why) => {
                let e = format!("{:#}", got.unwrap_err());
                assert!(e.contains(why), "{label}: {e}");
                assert!(!dir.path().join("null").exists());
            }
        }
    }
}

/// A real HashiCorp release (hashicorp/null 3.2.4, from releases.hashicorp.com) verifies
/// against the pinned signing subkey; a changed SHA256SUMS does not, and neither does a
/// signature from another key.
#[test]
fn hashicorp_release_verifies_against_the_pinned_subkey() {
    use oxid::provider::registry::verify_hashicorp_signature;
    use pgp::ser::Serialize;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hashicorp");
    let sums = std::fs::read(dir.join("terraform-provider-null_3.2.4_SHA256SUMS")).unwrap();
    let sig = std::fs::read(dir.join("terraform-provider-null_3.2.4_SHA256SUMS.sig")).unwrap();
    verify_hashicorp_signature(&sums, &sig).unwrap();
    let mut changed = sums.clone();
    changed[0] ^= 1;
    assert!(verify_hashicorp_signature(&changed, &sig).is_err());
    let (secret, _) = gpg::keypair("Other <o@example.com>");
    let other = gpg::sign(&secret, &sums).to_bytes().unwrap();
    assert!(verify_hashicorp_signature(&sums, &other).is_err());
}

// ── cached package verification + version validation ───────────────────────

/// A cached package laid out as extraction leaves it, plus the marker and (optionally) the
/// lock entry an install records for it. Returns (cache, binary path).
fn installed_package(
    dir: &std::path::Path,
    with_lock: bool,
) -> (ProviderCache, std::path::PathBuf) {
    let entries: [(&str, &[u8]); 2] = [
        ("terraform-provider-random_v3.6.0_x5", b"legit binary"),
        ("LICENSE.txt", b"MPL"),
    ];
    let zip = make_zip(&entries);
    let h1 = h1_hash(&zip).unwrap();
    let zh = format!("zh:{}", sha256_hex(&zip));
    let lock_path = dir.join(".terraform.lock.hcl");
    if with_lock {
        std::fs::write(
            &lock_path,
            format!(
                "provider \"registry.terraform.io/hashicorp/random\" {{\n  version = \"3.6.0\"\n  hashes = [\"{h1}\", \"{zh}\"]\n}}\n"
            ),
        )
        .unwrap();
    }
    let cache = ProviderCache::new(dir.join("providers")).with_lock_file(lock_path);
    let vdir = cache.version_dir("hashicorp", "random", "3.6.0");
    std::fs::create_dir_all(&vdir).unwrap();
    for (name, data) in entries {
        std::fs::write(vdir.join(name), data).unwrap();
    }
    std::fs::write(vdir.join(VERIFIED_MARKER), format!("{zh}\n{h1}\n")).unwrap();
    (cache, vdir.join(entries[0].0))
}

#[test]
fn cached_binary_is_rehashed_not_trusted_from_marker() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, binary) = installed_package(dir.path(), true);
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_some());
    assert!(cache
        .find("hashicorp", "random", "~> 3.0")
        .unwrap()
        .is_some());

    // A planted binary is never served: not next to the old install record, and not with
    // a record rewritten to vouch for it.
    std::fs::write(&binary, b"evil binary").unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    let vdir = binary.parent().unwrap();
    let evil_h1 = oxid::provider::registry::package_h1(vdir).unwrap();
    std::fs::write(vdir.join(VERIFIED_MARKER), format!("{evil_h1}\n")).unwrap();
    assert!(cache
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    assert!(cache
        .find("hashicorp", "random", "~> 3.0")
        .unwrap()
        .is_none());
}

#[test]
fn version_strings_cannot_escape_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let lock_path = dir.path().join(".terraform.lock.hcl");
    let cache = ProviderCache::new(dir.path().join("providers")).with_lock_file(lock_path.clone());
    // A "verified" package planted outside the cache directory.
    let evil = dir.path().join("evil");
    std::fs::create_dir_all(&evil).unwrap();
    std::fs::write(evil.join("terraform-provider-random_v1"), b"evil").unwrap();
    std::fs::write(
        evil.join(VERIFIED_MARKER),
        format!("zh:{}\n", "1".repeat(64)),
    )
    .unwrap();
    std::fs::create_dir_all(
        dir.path()
            .join("providers/registry.terraform.io/hashicorp/random"),
    )
    .unwrap();

    for version in ["../../../../evil", "= ../../../../evil", "..", "/abs"] {
        assert!(
            cache.find("hashicorp", "random", version).is_err(),
            "{version} accepted"
        );
    }
    assert!(cache
        .find_exact("hashicorp", "random", "../../../../evil")
        .is_err());

    // A traversal in the lock file is refused too.
    std::fs::write(
        &lock_path,
        "provider \"registry.terraform.io/hashicorp/random\" {\n  version = \"../../../../evil\"\n  hashes = []\n}\n",
    )
    .unwrap();
    assert!(cache.find("hashicorp", "random", ">= 0.0.0").is_err());
}

#[test]
fn lock_file_refuses_a_different_version() {
    let lock = LockFile::parse(TF_LOCK).unwrap();
    let zh = format!("zh:{}", "2".repeat(64));
    let address = "registry.terraform.io/hashicorp/random";
    assert!(lock
        .verify(address, "3.6.0", std::slice::from_ref(&zh))
        .is_ok());
    let e = lock.verify(address, "3.7.0", &[zh]).unwrap_err();
    assert!(format!("{e:#}").contains("oxid init -upgrade"), "{e:#}");

    // The cache refuses a constraint the locked version no longer satisfies.
    let dir = tempfile::tempdir().unwrap();
    let (cache, _) = installed_package(dir.path(), true);
    for constraint in ["~> 4.0", "3.7.0"] {
        let e = cache.find("hashicorp", "random", constraint).unwrap_err();
        assert!(format!("{e:#}").contains("oxid init -upgrade"), "{e:#}");
    }

    // -upgrade asks the registry, and a version other than the locked one is downloaded
    // (verified and recorded in the lock file) even when it is cached.
    let upgrading = cache.clone().with_upgrade(true);
    assert!(upgrading
        .find("hashicorp", "random", "~> 3.0")
        .unwrap()
        .is_none());
    std::fs::write(
        dir.path().join(".terraform.lock.hcl"),
        "provider \"registry.terraform.io/hashicorp/random\" {\n  version = \"3.5.0\"\n  hashes = []\n}\n",
    )
    .unwrap();
    assert!(upgrading
        .find_exact("hashicorp", "random", "3.6.0")
        .unwrap()
        .is_none());
    assert!(cache.find_exact("hashicorp", "random", "3.6.0").is_err());
}

// ── stalled downloads ──────────────────────────────────────────────────────

/// The registry's timeouts divided by this (debug builds, `OXID_TEST_HTTP_TIMEOUT_SCALE`), and
/// the servers' delays below with them: the same races in a tenth of the time.
const SCALE: u32 = 10;

/// Scales this process's registry timeouts. Set once, before any test reads it again.
fn fast() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| std::env::set_var("OXID_TEST_HTTP_TIMEOUT_SCALE", SCALE.to_string()));
}

/// `secs` divided as the registry's timeouts are in this process.
fn scaled(secs: u64) -> std::time::Duration {
    oxid::provider::registry::scaled_timeout(std::time::Duration::from_secs(secs))
}

/// A server on 127.0.0.1 that answers each connection with `respond`; returns its base URL.
async fn stalling_server<F, Fut>(respond: F) -> String
where
    F: Fn(tokio::net::TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(respond(sock));
        }
    });
    base
}

/// Accepts, reads the request and never answers.
async fn silent(mut sock: tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt;
    let _ = sock.read(&mut [0; 4096]).await;
    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
}

/// Sends headers for a 1 MB body, then 1 byte every 30 s (scaled): each read beats the read
/// timeout.
async fn trickle(mut sock: tokio::net::TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = sock.read(&mut [0; 4096]).await;
    let head = "HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\n";
    if sock.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    loop {
        tokio::time::sleep(scaled(30)).await;
        if sock.write_all(b"x").await.is_err() {
            return;
        }
    }
}

/// `download_provider` of an archive at `url` fails, in bounded time (a request that times out
/// is tried 3 times, #94), with an error naming it.
async fn download_gives_up(url: String, why: &str) {
    use oxid::provider::registry::{detect_platform, ProviderSource, RegistryClient};
    let (os, arch) = detect_platform();
    let source = ProviderSource {
        namespace: "acme".into(),
        provider_type: "null".into(),
        version: "1.0.0".into(),
        filename: format!("terraform-provider-null_1.0.0_{os}_{arch}.zip"),
        os,
        arch,
        download_url: url,
        shasum: "0".repeat(64),
        protocols: vec!["5.0".into()],
        shasums_url: "http://127.0.0.1:9/SHA256SUMS".into(),
        shasums_signature_url: "http://127.0.0.1:9/SHA256SUMS.sig".into(),
        signing_keys: vec![],
    };
    let dir = tempfile::tempdir().unwrap();
    let client = RegistryClient::with_base_url("http://127.0.0.1:9")
        .with_lock_file(dir.path().join(".terraform.lock.hcl"));
    let started = std::time::Instant::now();
    let got = tokio::time::timeout(
        scaled(3 * 180),
        client.download_provider(&source, &dir.path().join("null")),
    )
    .await
    .expect("the download hung past 3 x 180 s (scaled)");
    let e = format!("{:#}", got.unwrap_err());
    assert!(
        e.contains("provider archive") && e.contains("127.0.0.1") && e.contains(why),
        "{e}"
    );
    assert!(started.elapsed() < scaled(3 * 130), "{e}");
}

/// A server that accepts and never answers fails the download once the read timeout passes.
#[tokio::test]
async fn download_from_a_silent_server_gives_up() {
    fast();
    let base = stalling_server(silent).await;
    download_gives_up(format!("{base}/p.zip"), "timed out").await;
}

/// A server trickling 1 byte every 30 s stays under the per-read timeout: the low-speed rule
/// fails it.
#[tokio::test]
async fn download_from_a_trickling_server_gives_up() {
    fast();
    let base = stalling_server(trickle).await;
    download_gives_up(format!("{base}/p.zip"), "too slow").await;
}

/// The trickling download at the real timeouts (about a minute), for the nightly job:
/// `cargo test --test provider_security_test trickle_at_real_timeouts -- --include-ignored`.
/// It runs in a child process of its own, so the other tests' scale never reaches it.
#[tokio::test]
#[ignore = "slow: about a minute at the real registry timeouts"]
async fn trickle_at_real_timeouts() {
    if std::env::var_os("OXID_REAL_TIMEOUTS_CHILD").is_some() {
        assert_eq!(scaled(60), std::time::Duration::from_secs(60));
        let base = stalling_server(trickle).await;
        download_gives_up(format!("{base}/p.zip"), "too slow").await;
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["trickle_at_real_timeouts", "--exact", "--include-ignored"])
        .env("OXID_REAL_TIMEOUTS_CHILD", "1")
        .env_remove("OXID_TEST_HTTP_TIMEOUT_SCALE")
        .output()
        .unwrap();
    let all =
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success() && all.contains("1 passed"), "{all}");
}

/// The scale is read in debug builds only: a release build (`cargo test --release`) keeps the
/// real timeouts whatever the variable says.
#[test]
fn http_timeout_scale_is_debug_only() {
    use oxid::provider::registry::{scaled_timeout, HTTP_READ_TIMEOUT};
    fast();
    let expected = if cfg!(debug_assertions) {
        HTTP_READ_TIMEOUT / SCALE
    } else {
        HTTP_READ_TIMEOUT
    };
    assert_eq!(scaled_timeout(HTTP_READ_TIMEOUT), expected);
}

/// A redirect (as the registry's to GitHub release assets) to a silent or trickling server
/// fails the same way.
#[tokio::test]
async fn download_redirected_to_a_stalling_server_gives_up() {
    fast();
    let redirect_to = |target: String| {
        stalling_server(move |mut sock| {
            let location = format!("{target}/asset.zip");
            async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let _ = sock.read(&mut [0; 4096]).await;
                let head = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"
                );
                let _ = sock.write_all(head.as_bytes()).await;
            }
        })
    };
    let to_silent = redirect_to(stalling_server(silent).await).await;
    let to_trickle = redirect_to(stalling_server(trickle).await).await;
    tokio::join!(
        download_gives_up(format!("{to_silent}/p.zip"), "timed out"),
        download_gives_up(format!("{to_trickle}/p.zip"), "too slow"),
    );
}

/// The registry API (versions list) of a silent or trickling server fails too (a request that
/// times out is tried 3 times, #94).
#[tokio::test]
async fn registry_query_to_a_stalling_server_gives_up() {
    use oxid::provider::registry::RegistryClient;
    fast();
    let gives_up = |base: String, why: &'static str| async move {
        let started = std::time::Instant::now();
        let got = tokio::time::timeout(
            scaled(3 * 180),
            RegistryClient::with_base_url(&base).list_versions("acme", "null"),
        )
        .await
        .expect("the registry query hung past 3 x 180 s (scaled)");
        let e = format!("{:#}", got.unwrap_err());
        assert!(e.contains(why), "{e}");
        assert!(started.elapsed() < scaled(3 * 130), "{e}");
    };
    tokio::join!(
        gives_up(stalling_server(silent).await, "timed out"),
        gives_up(stalling_server(trickle).await, "too slow"),
    );
}

/// A short answer whose last byte comes after the low-speed window is complete, not too slow.
#[tokio::test]
async fn slow_but_complete_registry_answer_is_read() {
    use oxid::provider::registry::RegistryClient;
    fast();
    let base = stalling_server(|mut sock| async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _ = sock.read(&mut [0; 4096]).await;
        let body = br#"{"versions":[]}"#;
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
        let _ = sock.write_all(head.as_bytes()).await;
        // Each gap under the read timeout, the last byte past the low-speed window.
        for part in [&body[..1], &body[1..2], &body[2..]] {
            let _ = sock.write_all(part).await;
            tokio::time::sleep(scaled(50)).await;
        }
    })
    .await;
    let versions = RegistryClient::with_base_url(&base)
        .list_versions("acme", "null")
        .await
        .unwrap();
    assert!(versions.is_empty());
}
