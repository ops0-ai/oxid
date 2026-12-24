#!/bin/sh
# Smoke test of a built release binary before it is published: it starts, reports the expected
# version, and runs init, apply, a no-change plan and state export on a provider-free
# configuration (terraform_data only, so no download). POSIX sh: it also runs in Alpine.
#
# Usage: scripts/release-smoke.sh <path to oxid> <version, such as 0.11.2 or v0.11.2-rc.1>
set -eu

bin=$1
want=${2#v}
case "$bin" in /*) ;; *) bin="$PWD/$bin" ;; esac

out=$("$bin" version)
echo "$out"
first=$(printf '%s\n' "$out" | head -n 1)
[ "$first" = "oxid v$want" ] || { echo "smoke: expected 'oxid v$want', got '$first'" >&2; exit 1; }

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cat > "$dir/main.tf" <<'HCL'
resource "terraform_data" "smoke" {
  input = "release smoke"
}

output "smoke" {
  value = terraform_data.smoke.output
}
HCL
cd "$dir"
export NO_COLOR=1 TF_INPUT=false
"$bin" init -input=false
"$bin" apply -input=false -auto-approve
code=0
"$bin" plan -input=false -detailed-exitcode || code=$?
[ "$code" = 0 ] || { echo "smoke: plan after apply exited $code, want 0 (no changes)" >&2; exit 1; }
"$bin" state export > state.json
grep -q '"terraform_data"' state.json || { echo "smoke: state export has no terraform_data resource" >&2; exit 1; }
echo "smoke: ok ($want)"
