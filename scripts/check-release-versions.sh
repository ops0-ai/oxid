#!/usr/bin/env bash
# Checks that the version strings users copy (examples, the Atlantis image, the verification
# docs, the supported-versions table) name the release being made, and that the tag matches
# Cargo.toml. Run by release.yml before any build, and by CI on release-* branches.
#
# Usage: scripts/check-release-versions.sh [TAG]   (TAG such as v0.11.2 or v0.11.2-rc.1;
#        default: v<Cargo.toml version>, without the tag check)
# A prerelease tag may leave the files at the last stable version (the one users can install).
set -euo pipefail
cd "$(dirname "$0")/.."

cargo_version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
tag=${1:-v$cargo_version}
version=${tag#v}
fail=0
err() { echo "error: $*" >&2; fail=1; }

if ! printf '%s' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$'; then
  echo "error: $tag is not a release tag (v0.11.2 or v0.11.2-rc.1)" >&2
  exit 1
fi
[ "$version" = "$cargo_version" ] || err "tag $tag does not match Cargo.toml version $cargo_version"

# The versions the files may name: this release, or for a prerelease the last stable tag too.
allowed=("$version")
case "$version" in
  *-*)
    stable=$(git -c versionsort.suffix=- tag --list 'v[0-9]*' --sort=-version:refname --merged HEAD 2>/dev/null \
      | grep -v -- - | head -n 1 || true)
    [ -n "$stable" ] && allowed+=("${stable#v}")
    ;;
esac

# check FILE REGEX: every match of REGEX (an ERE whose last group is the version) must name an
# allowed version, and there must be at least one.
check() {
  local file=$1 re=$2 found=0 v ok a
  [ -f "$file" ] || { err "$file is missing"; return; }
  while IFS= read -r v; do
    found=1
    ok=0
    for a in "${allowed[@]}"; do [ "$v" = "$a" ] && ok=1; done
    [ "$ok" = 1 ] || err "$file names $v, want ${allowed[*]}"
  done < <(grep -Eo "$re" "$file" | sed -E "s/$re/\\1/")
  [ "$found" = 1 ] || err "$file: no version found (pattern $re)"
}

check integrations/github-actions/examples/oxid-plan.yml '^ +version: v?([0-9][0-9A-Za-z.-]*)'
check integrations/github-actions/examples/oxid-apply.yml '^ +OXID_VERSION: v?([0-9][0-9A-Za-z.-]*)'
check integrations/atlantis/Dockerfile 'OXID_VERSION=v([0-9][0-9A-Za-z.-]*)'
check integrations/atlantis/README.md 'OXID_VERSION=v([0-9][0-9A-Za-z.-]*)'
check docs/verifying-a-release.md '^VERSION=v([0-9][0-9A-Za-z.-]*)'

# SECURITY.md: the supported-versions table names this minor line (or, for a prerelease, the
# last stable one's) as current.
minor_ok=0
for a in "${allowed[@]}"; do
  m=$(printf '%s' "$a" | cut -d. -f1,2)
  grep -Eq "^\| ${m//./\\.}\.x \(current stable\) \| Yes" SECURITY.md && minor_ok=1
done
[ "$minor_ok" = 1 ] ||
  err "SECURITY.md: the supported versions table does not list $(printf '%s' "$version" | cut -d. -f1,2).x as current stable"

if [ "$fail" != 0 ]; then
  echo "Update the files above to ${version}." >&2
  exit 1
fi
echo "release versions: ok (${tag}; files name ${allowed[*]})"
