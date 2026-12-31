# Verifying a release

From 0.10.0, every release is signed keyless with [Sigstore](https://www.sigstore.dev) by the
release workflow (`.github/workflows/release.yml` in `ops0-ai/oxid`), carries GitHub build
provenance, and has an SBOM. No key is published: a signature is valid when its certificate names
that workflow, at that release's tag, and GitHub's OIDC issuer.

In the commands below, set the release first:

```bash
VERSION=v0.11.3
IDENTITY="https://github.com/ops0-ai/oxid/.github/workflows/release.yml@refs/tags/$VERSION"
ISSUER="https://token.actions.githubusercontent.com"
```

## A binary tarball

Each tarball (`oxid-linux-amd64.tar.gz`, `oxid-linux-arm64.tar.gz`, `oxid-linux-musl-amd64.tar.gz`,
`oxid-linux-musl-arm64.tar.gz`, `oxid-darwin-amd64.tar.gz`, `oxid-darwin-arm64.tar.gz`), and from
0.11.1 the Windows zip (`oxid-windows-amd64.zip`, checked the same way), has, on the release page:

| File | What it is |
|---|---|
| `<tarball>.sha256` | its SHA-256 (what `install.sh` checks) |
| `<tarball>.sigstore.json` | its cosign signature bundle |
| `<artifact>.cdx.json` | a CycloneDX SBOM of the crates built for that target (`oxid-linux-amd64.cdx.json`) |

```bash
f=oxid-linux-amd64.tar.gz
base="https://github.com/ops0-ai/oxid/releases/download/$VERSION"
curl -fsSLO "$base/$f" -O "$base/$f.sha256" -O "$base/$f.sigstore.json"

shasum -a 256 -c "$f.sha256"
cosign verify-blob --bundle "$f.sigstore.json" \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER" "$f"
gh attestation verify "$f" --repo ops0-ai/oxid \
  --signer-workflow ops0-ai/oxid/.github/workflows/release.yml --source-ref "refs/tags/$VERSION"
```

`gh attestation verify` checks the build provenance (in a script, exit code 0 means verified).
`--signer-workflow` and `--source-ref` matter: without them, an attestation made by any workflow
of the repository, at any ref, would pass. The SBOM is attested to the same tarball (add
`--predicate-type https://cyclonedx.org/bom` to check that attestation).

`install.sh` and `install.ps1` run the `gh` check (or, for `install.sh`, the `cosign` one) when
`gh` or `cosign` is installed, and say when only the checksum was checked;
`OXID_REQUIRE_SIGNATURE=1` makes a missing verifier an error. The GitHub Action and the Atlantis
image always check the signature or provenance of 0.10.0 and later releases.

Releases before 0.10.0 have only the `.sha256` files.

## How a release is approved

- `main` requires a pull request whose most recent push was approved by someone other than its
  author ("require approval of the most recent push"), so a commit pushed after the review
  needs a new approval.
- A release tag must be on `main`, and the release waits for a green CI run of that commit (the
  jobs `release.yml` lists: tests on Linux, macOS, Windows and Linux arm64, PostgreSQL 14 and
  17, the upgrade and mixed-version tests, the build and the security audit).
- The release needs one approval, in the `release` environment, before its draft is made;
  signing, publishing and the Homebrew update run in an environment only `v*` tags can use.

## Rebuilding a release

From 0.11.3 the release archives are reproducible: the compiler is the one in
`rust-toolchain.toml`, dependencies come from `Cargo.lock` (`--locked`), no build cache is
restored, the checkout and `CARGO_HOME` are mapped to `/oxid` and `/cargo` and the Rust library
sources to `/rustc/<commit>` (the path the standard library was built with), and the tarball is
written sorted, with the tag commit's time and owner 0. Each release builds the
`linux-musl-amd64` tarball a second time, on another runner in another directory, and stops when
the two differ. (The 0.11.2 archives still name build paths, so they cannot be rebuilt byte for
byte.) To rebuild the `linux-musl-amd64` tarball on a Linux x86_64 machine with Docker and
rustup, and compare it with the published checksum:

```bash
git clone https://github.com/ops0-ai/oxid && cd oxid && git checkout "$VERSION"
rustup toolchain install && rustup target add x86_64-unknown-linux-musl
cargo install cross --locked --git https://github.com/cross-rs/cross --rev 17db83221de3a263e30ffadd82f8f87ba80fd25b
export RUSTFLAGS="--remap-path-prefix=$PWD=/oxid --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
RUSTFLAGS="$RUSTFLAGS --remap-path-prefix=$(rustc --print sysroot)/lib/rustlib/src/rust=/rustc/$(rustc -vV | sed -n 's/^commit-hash: //p')"
cross build --locked --release --target x86_64-unknown-linux-musl
tar --format=gnu --sort=name --mtime="@$(git log -1 --format=%ct)" --owner=0 --group=0 --numeric-owner \
  --mode='u=rwx,go=rx' -C target/x86_64-unknown-linux-musl/release -cf - oxid | gzip -9n > oxid-linux-musl-amd64.tar.gz
sha256sum oxid-linux-musl-amd64.tar.gz
curl -fsSL "https://github.com/ops0-ai/oxid/releases/download/$VERSION/oxid-linux-musl-amd64.tar.gz.sha256"
```

The commands are the release workflow's (`.github/workflows/release.yml`, jobs `build` and
`reproduce-musl`). A different checksum is worth a report through the private advisory flow in
[SECURITY.md](../SECURITY.md).
