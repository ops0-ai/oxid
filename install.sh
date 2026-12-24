#!/bin/bash
# Install oxid: curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
# Checks the archive's SHA-256 and, with gh (signed in) or cosign on PATH, its signature.
# Env: OXID_VERSION, INSTALL_DIR, OXID_REQUIRE_SIGNATURE=1 (fail when no signature can be checked).
set -euo pipefail

REPO="ops0-ai/oxid"
# INSTALL_DIR chooses where; otherwise /usr/local/bin when writable, else ~/.local/bin (no
# sudo, so it works in sandboxes and agent shells).
CHOSEN_DIR=${INSTALL_DIR:-}
if [ -z "${INSTALL_DIR:-}" ]; then
  if [ -w /usr/local/bin ]; then
    INSTALL_DIR="/usr/local/bin"
  else
    INSTALL_DIR="${HOME}/.local/bin"
  fi
fi
# Created if missing (as this user; one it cannot create is left to sudo below).
mkdir -p "$INSTALL_DIR" 2>/dev/null || true

# Detect OS
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$OS" in
  linux)  OS="linux" ;;
  darwin) OS="darwin" ;;
  *) echo "Error: Unsupported OS: $OS" >&2; exit 1 ;;
esac

# Detect architecture
ARCH=$(uname -m)
case "$ARCH" in
  x86_64|amd64)  ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *) echo "Error: Unsupported architecture: $ARCH" >&2; exit 1 ;;
esac

# Detect musl (Alpine, Void, etc.) vs glibc
LIBC=""
if [ "$OS" = "linux" ]; then
  # musl's ldd exits 1 for --version: read its output, not its status (pipefail).
  if { ldd --version 2>&1 || true; } | grep -qi musl || [ -f /etc/alpine-release ]; then
    LIBC="-musl"
  fi
fi

ARTIFACT="oxid-${OS}${LIBC}-${ARCH}"

# Every curl: HTTPS only (redirects too), TLS 1.2 or later, retried, never hanging on connect.
dl() { curl --proto '=https' --tlsv1.2 -fSL --retry 3 --connect-timeout 30 "$@"; }
# [[ =~ ]], not grep: grep would accept a value with a newline if any one line matched.
valid_version() { [[ $1 =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; }

# OXID_VERSION picks a release (such as v0.7.1-rc.1); otherwise the latest stable one
if [ -n "${OXID_VERSION:-}" ]; then
  VERSION="v${OXID_VERSION#v}"
  if ! valid_version "$VERSION"; then
    echo "Error: OXID_VERSION must look like v0.7.1 or v0.7.1-rc.1, got: ${OXID_VERSION}" >&2
    exit 1
  fi
else
  echo "Fetching latest oxid release..."
  # The releases/latest page redirects to .../releases/tag/<tag>, without the API's rate limit.
  LATEST=$(dl -sI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" || true)
  VERSION=${LATEST##*/}
  if ! valid_version "$VERSION" && [ -n "${GITHUB_TOKEN:-}" ]; then
    VERSION=$(dl -s -H "Authorization: Bearer ${GITHUB_TOKEN}" "https://api.github.com/repos/${REPO}/releases/latest" \
      | grep '"tag_name"' | cut -d'"' -f4 || true)
  fi
  if ! valid_version "$VERSION"; then
    echo "Error: could not determine the latest version (got: ${VERSION:-nothing}); set OXID_VERSION, or GITHUB_TOKEN to ask the API" >&2
    exit 1
  fi
fi

echo "Installing oxid ${VERSION} (${OS}/${ARCH})..."

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

if command -v sha256sum >/dev/null 2>&1; then
  SHA_CHECK="sha256sum -c"
elif command -v shasum >/dev/null 2>&1; then
  SHA_CHECK="shasum -a 256 -c"
else
  echo "Error: neither sha256sum nor shasum found; cannot verify download" >&2
  exit 1
fi

VERIFY_DOC="https://github.com/${REPO}/blob/main/docs/verifying-a-release.md"
# unsigned <why> [hint]: fatal under OXID_REQUIRE_SIGNATURE=1, otherwise one notice.
unsigned() {
  if [ "${OXID_REQUIRE_SIGNATURE:-}" = 1 ]; then
    echo "Error: $1, and OXID_REQUIRE_SIGNATURE=1 is set; aborting install" >&2
    exit 1
  fi
  echo "Notice: $1; only the checksum was checked.${2:+ $2}"
}

# verify <archive path> <archive url>: the keyless signature that release.yml made at this tag.
verify() {
  local file=$1 url=$2 out
  case "$VERSION" in
    v0.[0-9].* | v0.10.0-rc.1) unsigned "${VERSION} predates signed releases (0.10.0)"; return ;;
  esac
  if command -v gh >/dev/null 2>&1 && gh auth status --hostname github.com >/dev/null 2>&1 \
    && gh attestation --help >/dev/null 2>&1; then
    if ! gh attestation verify "$file" --repo "$REPO" \
      --signer-workflow "${REPO}/.github/workflows/release.yml" --source-ref "refs/tags/${VERSION}" >/dev/null; then
      echo "Error: signature verification FAILED for ${file##*/} (gh attestation verify); aborting install" >&2
      exit 1
    fi
    echo "Signature verified (GitHub attestation by release.yml at ${VERSION})."
  elif command -v cosign >/dev/null 2>&1; then
    dl -s "${url}.sigstore.json" -o "${file}.sigstore.json" ||
      { echo "Error: no signature bundle for ${file##*/}; aborting install" >&2; exit 1; }
    if ! out=$(cosign verify-blob --bundle "${file}.sigstore.json" \
      --certificate-identity "https://github.com/${REPO}/.github/workflows/release.yml@refs/tags/${VERSION}" \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com "$file" 2>&1); then
      echo "$out" >&2
      echo "Error: signature verification FAILED for ${file##*/} (cosign verify-blob); aborting install" >&2
      exit 1
    fi
    echo "Signature verified (cosign bundle by release.yml at ${VERSION})."
  else
    unsigned "neither gh (signed in) nor cosign is on PATH" "To verify the signature by hand: ${VERIFY_DOC}"
  fi
}

# Download $1, verify its checksum and signature, then extract it into $TMPDIR
fetch() {
  local artifact=$1 size bar=-s
  local url="https://github.com/${REPO}/releases/download/${VERSION}/${artifact}.tar.gz"
  size=$(dl -sI "$url" | tr -d '\r' | awk 'tolower($1) == "content-length:" { n = $2 } END { if (n > 0) printf "%.1f MB", n / 1000000 }' || true)
  echo "Downloading ${artifact}.tar.gz${size:+ (${size})}..."
  [ -t 2 ] && bar=--progress-bar
  dl "$bar" "$url" -o "${TMPDIR}/${artifact}.tar.gz"
  dl -s "${url}.sha256" -o "${TMPDIR}/${artifact}.tar.gz.sha256"

  # The checksum file must cover exactly our archive (an empty file must not "pass").
  if ! grep -Eq "^[0-9a-fA-F]{64} [ *]${artifact}\.tar\.gz$" "${TMPDIR}/${artifact}.tar.gz.sha256" \
    || [ "$(wc -l < "${TMPDIR}/${artifact}.tar.gz.sha256" | tr -d ' ')" != "1" ]; then
    echo "Error: malformed checksum file for ${artifact}.tar.gz; aborting install" >&2
    exit 1
  fi

  if ! (cd "$TMPDIR" && $SHA_CHECK "${artifact}.tar.gz.sha256" >/dev/null); then
    echo "Error: checksum verification FAILED for ${artifact}.tar.gz; aborting install" >&2
    exit 1
  fi
  echo "Checksum verified."
  verify "${TMPDIR}/${artifact}.tar.gz" "$url"

  tar xzf "${TMPDIR}/${artifact}.tar.gz" -C "$TMPDIR"
}

fetch "$ARTIFACT"
# A glibc older than the build's cannot run it: use the static musl build instead.
if [ "$OS" = "linux" ] && [ -z "$LIBC" ] && ! "${TMPDIR}/oxid" --version >/dev/null 2>&1; then
  echo "This system's glibc is too old for ${ARTIFACT}; installing the static musl build."
  fetch "oxid-linux-musl-${ARCH}"
fi

# Install (sudo only for an INSTALL_DIR this user cannot write)
chmod +x "${TMPDIR}/oxid"
if [ -w "$INSTALL_DIR" ]; then
  mv "${TMPDIR}/oxid" "${INSTALL_DIR}/oxid"
elif [ -n "$CHOSEN_DIR" ]; then
  echo "Installing to ${INSTALL_DIR} (requires sudo)..."
  sudo mkdir -p "$INSTALL_DIR"
  sudo mv "${TMPDIR}/oxid" "${INSTALL_DIR}/oxid"
else
  echo "Error: cannot write ${INSTALL_DIR}; set INSTALL_DIR to a directory you can write" >&2
  exit 1
fi

echo ""
echo "oxid ${VERSION} installed to ${INSTALL_DIR}/oxid"
FOUND=$(command -v oxid 2>/dev/null || true)
if [ -n "$FOUND" ] && [ "$FOUND" != "${INSTALL_DIR}/oxid" ]; then
  echo "Warning: 'oxid' on your PATH is ${FOUND}, not this one: remove it or put ${INSTALL_DIR} first in PATH" >&2
fi
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) echo "Run 'oxid --version' to verify." ;;
  *) echo "${INSTALL_DIR} is not on your PATH: add it, e.g. export PATH=\"${INSTALL_DIR}:\$PATH\"" ;;
esac
