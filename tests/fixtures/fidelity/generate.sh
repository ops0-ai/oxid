#!/bin/sh
# Writes <engine>-<version>/terraform.tfstate from main.tf with the binary given ($1: tofu or
# terraform on PATH, or a path). Needs the registry for hashicorp/null.
set -eu
bin=${1:-tofu}
here=$(cd "$(dirname "$0")" && pwd)
version=$("$bin" version | head -1 | sed 's/^[A-Za-z]* v//')
case $("$bin" version | head -1) in OpenTofu*) engine=opentofu ;; *) engine=terraform ;; esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$here/main.tf" "$work/"
cd "$work"
"$bin" init -input=false >/dev/null
"$bin" apply -auto-approve -input=false >/dev/null
"$bin" apply -auto-approve -input=false -var gen=2 >/dev/null
"$bin" taint terraform_data.t >/dev/null
mkdir -p "$here/$engine-$version"
cp terraform.tfstate "$here/$engine-$version/terraform.tfstate"
echo "$here/$engine-$version/terraform.tfstate"
