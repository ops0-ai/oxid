#!/bin/bash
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
  if ldd --version 2>&1 | grep -qi musl || [ -f /etc/alpine-release ]; then
    LIBC="-musl"
  fi
fi

ARTIFACT="oxid-${OS}${LIBC}-${ARCH}"

# OXID_VERSION picks a release (such as v0.7.1-rc.1); otherwise the latest stable one
if [ -n "${OXID_VERSION:-}" ]; then
  VERSION="v${OXID_VERSION#v}"
  if ! printf '%s' "$VERSION" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'; then
    echo "Error: OXID_VERSION must look like v0.7.1 or v0.7.1-rc.1, got: ${OXID_VERSION}" >&2
    exit 1
  fi
else
  echo "Fetching latest oxid release..."
  VERSION=$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" | grep '"tag_name"' | cut -d'"' -f4)
fi

if [ -z "$VERSION" ]; then
  echo "Error: Could not determine latest version" >&2
  exit 1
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

# Download $1, verify it against the published .sha256, then extract it into $TMPDIR
fetch() {
  local artifact=$1
  local url="https://github.com/${REPO}/releases/download/${VERSION}/${artifact}.tar.gz"
  curl -fsSL "$url" -o "${TMPDIR}/${artifact}.tar.gz"
  curl -fsSL "${url}.sha256" -o "${TMPDIR}/${artifact}.tar.gz.sha256"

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
