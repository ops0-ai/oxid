//! The reference OpenTofu binary: pinned releases and their archive checksums (design 0010,
//! 8.1, step 1).

use serde::Serialize;

/// The releases `-reference-version` downloads (D6).
pub const PINNED_VERSIONS: [&str; 2] = ["1.11.5", "1.12.16"];

/// The SHA-256 of each pinned release archive (`tofu_<version>_<os>_<arch>.zip`), from the
/// release's `tofu_<version>_SHA256SUMS`: (version, target, sha256).
pub const PINS: [(&str, &str, &str); 10] = [
    (
        "1.11.5",
        "linux_amd64",
        "901121681e751574d739de5208cad059eddf9bd739b575745cf9e3c961b28a13",
    ),
    (
        "1.11.5",
        "linux_arm64",
        "1b79f8fe3cbf7ac0540507bb6bd0ecab1675c78393bbf492867eaabb79840eec",
    ),
    (
        "1.11.5",
        "darwin_amd64",
        "511d2b9953971b686eea76e86b316e80b7187ad467edfc7e08f7ab05c225b075",
    ),
    (
        "1.11.5",
        "darwin_arm64",
        "ce81702643dcdea497259b4de4639d9ee73746560683b9d2b778aae8f7d62827",
    ),
    (
        "1.11.5",
        "windows_amd64",
        "74a99d9681a7d55e72e14a57621d857190e2b642fd552b5c914c609b79e27d05",
    ),
    (
        "1.12.16",
        "linux_amd64",
        "42b8f50d538493989b4cb1742de69499e1f2b3dd92ac6c062f5fee8800ac0c43",
    ),
    (
        "1.12.16",
        "linux_arm64",
        "b823160f6b9927c078385f611bce1fc42a2c49d25bd67098bfdba73768bc33d6",
    ),
    (
        "1.12.16",
        "darwin_amd64",
        "4275d010d3fc304046e67447e4237d37ff28cef6606fa3b88ff07a59c710f588",
    ),
    (
        "1.12.16",
        "darwin_arm64",
        "8c202cfc0115928558d48b26278429e686bc243bc7ebb2f8c50ade879e1d0814",
    ),
    (
        "1.12.16",
        "windows_amd64",
        "69388bcda9f15edf1029faa8460bedab0cb656c94007aebe61fd628c3d0eee60",
    ),
];

/// This machine's release target (`darwin_arm64`), as OpenTofu names its archives.
pub fn target() -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    format!("{os}_{arch}")
}

/// The pinned SHA-256 of `version`'s archive for `target`, if there is one.
pub fn pin(version: &str, target: &str) -> Option<&'static str> {
    PINS.iter()
        .find(|(v, t, _)| *v == version && *t == target)
        .map(|(_, _, sha)| *sha)
}

/// The archive's download URL on OpenTofu's GitHub releases.
pub fn archive_url(version: &str, target: &str) -> String {
    format!(
        "https://github.com/opentofu/opentofu/releases/download/v{version}/tofu_{version}_{target}.zip"
    )
}

/// The reference a verify ran against, as its report names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Reference {
    /// Always `opentofu` (ADR 0003.1).
    pub engine: String,
    pub version: String,
    /// The normalizer profile: the minor, `1.11` or `1.12`.
    pub profile: String,
    /// The binary's SHA-256.
    pub sha256: String,
}

/// The engine, version and profile in `tofu version`'s text (`OpenTofu v1.11.5`): refused,
/// with the reason, unless it is OpenTofu 1.11 or 1.12. `version -json` names its field
/// `terraform_version` for both engines, so only the text tells them apart.
pub fn parse_version_text(text: &str) -> Result<(String, String), String> {
    let first = text.lines().next().unwrap_or_default().trim();
    let Some(version) = first.strip_prefix("OpenTofu v") else {
        let shown: String = first.chars().take(80).collect();
        return Err(match first.starts_with("Terraform v") {
            true => format!(
                "the reference is Terraform ({shown}); verify compares with OpenTofu 1.11 or 1.12 \
                 only"
            ),
            false => format!(
                "the reference's `version` printed {shown:?}, not an OpenTofu version: it must \
                 be OpenTofu 1.11 or 1.12"
            ),
        });
    };
    let version = version.split_whitespace().next().unwrap_or_default();
    let profile = profile(version).ok_or_else(|| {
        format!(
            "the reference is OpenTofu {version}; verify has profiles for OpenTofu 1.11 and 1.12 \
             only (pinned: {})",
            PINNED_VERSIONS.join(", ")
        )
    })?;
    Ok((version.to_string(), profile.to_string()))
}

/// The normalizer profile of `version`: its minor, when it is 1.11 or 1.12 (a release, not a
/// pre-release).
pub fn profile(version: &str) -> Option<&'static str> {
    let mut parts = version.split('.');
    let (major, minor, patch) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some()
        || major != "1"
        || patch.is_empty()
        || !patch.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    match minor {
        "11" => Some("1.11"),
        "12" => Some("1.12"),
        _ => None,
    }
}
