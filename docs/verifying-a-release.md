# Verifying a release

From 0.10.0, every release is signed keyless with [Sigstore](https://www.sigstore.dev) by the
release workflow (`.github/workflows/release.yml` in `ops0-ai/oxid`), carries GitHub build
provenance, and has an SBOM. No key is published: a signature is valid when its certificate names
that workflow, at that release's tag, and GitHub's OIDC issuer.

In the commands below, set the release first:

```bash
VERSION=v0.10.0
IDENTITY="https://github.com/ops0-ai/oxid/.github/workflows/release.yml@refs/tags/$VERSION"
ISSUER="https://token.actions.githubusercontent.com"
```

## A binary tarball

Each tarball (`oxid-linux-amd64.tar.gz`, `oxid-linux-arm64.tar.gz`, `oxid-linux-musl-amd64.tar.gz`,
`oxid-linux-musl-arm64.tar.gz`, `oxid-darwin-amd64.tar.gz`, `oxid-darwin-arm64.tar.gz`) has, on the
release page:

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

`gh attestation verify` checks the build provenance; the SBOM is attested to the same tarball
(add `--predicate-type https://cyclonedx.org/bom` to check that attestation).

## The container image

`ghcr.io/ops0-ai/oxid:<version>` (`linux/amd64` and `linux/arm64`; `:latest` is the newest stable
release, never a release candidate) is signed by digest and carries build provenance and
BuildKit's SBOM of its alpine packages:

```bash
cosign verify "ghcr.io/ops0-ai/oxid:$VERSION" \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
gh attestation verify "oci://ghcr.io/ops0-ai/oxid:$VERSION" --repo ops0-ai/oxid
```

Pin the digest that `cosign verify` printed (`ghcr.io/ops0-ai/oxid@sha256:...`) in your own
Dockerfiles and CI, rather than the tag.

Releases before 0.10.0 have only the `.sha256` files.
