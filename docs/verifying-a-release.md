# Verifying a release

From 0.10.0, every release is signed keyless with [Sigstore](https://www.sigstore.dev) by the
release workflow (`.github/workflows/release.yml` in `ops0-ai/oxid`), carries GitHub build
provenance, and has an SBOM. No key is published: a signature is valid when its certificate names
that workflow, at that release's tag, and GitHub's OIDC issuer.

In the commands below, set the release first:

```bash
VERSION=v0.11.0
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
gh attestation verify "$f" --repo ops0-ai/oxid
```

`gh attestation verify` checks the build provenance (in a script, exit code 0 means verified); the SBOM is attested to the same tarball
(add `--predicate-type https://cyclonedx.org/bom` to check that attestation).

Releases before 0.10.0 have only the `.sha256` files.
