#!/bin/sh
# Regenerates the encrypted state fixtures of tests/tofu_encryption_test.rs with OpenTofu
# (1.11.5 wrote the committed ones). Each <name>.tfstate is the file `tofu apply` wrote with
# the encryption in TF_ENCRYPTION; <name>.plain.json is `tofu state pull` of it (decrypted).
# The passphrases are test-only and committed on purpose.
set -eu
out=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

cp "$out/main.tf" "$work/main.tf"
cd "$work"
tofu init -input=false >/dev/null

gen() {
  name=$1
  export TF_ENCRYPTION="$2"
  rm -f terraform.tfstate terraform.tfstate.backup
  tofu apply -auto-approve -input=false >/dev/null
  cp terraform.tfstate "$out/$name.tfstate"
  tofu state pull >"$out/$name.plain.json"
  unset TF_ENCRYPTION
}

# pbkdf2 with its defaults (sha512, 600000 iterations, 32-byte key: AES-256).
gen sha512 '
key_provider "pbkdf2" "main" {
  passphrase = "correct-horse-battery-staple"
}
method "aes_gcm" "main" {
  keys = key_provider.pbkdf2.main
}
state {
  method = method.aes_gcm.main
}
'

# sha256, the minimum iterations, a 16-byte key (AES-128), a metadata alias and aad.
gen sha256 '
key_provider "pbkdf2" "main" {
  passphrase               = "another-long-passphrase"
  hash_function            = "sha256"
  iterations               = 200000
  key_length               = 16
  encrypted_metadata_alias = "custom"
}
method "aes_gcm" "main" {
  keys = key_provider.pbkdf2.main
  aad  = [1, 2, 3]
}
state {
  method = method.aes_gcm.main
}
'

# How OpenTofu merges TF_ENCRYPTION with the configuration's block: the environment's
# passphrase replaces the block's (wrong) one for the same key provider, the block's other
# settings stay. tofu must read sha512.tfstate with this; the test checks oxid does too.
cp "$out/sha512.tfstate" terraform.tfstate
cat >enc.tf <<'EOF'
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = "a-wrong-passphrase-here"
    }
    method "aes_gcm" "main" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method = method.aes_gcm.main
    }
  }
}
EOF
TF_ENCRYPTION='key_provider "pbkdf2" "main" { passphrase = "correct-horse-battery-staple" }' \
  tofu state pull >/dev/null
if tofu state pull >/dev/null 2>&1; then
  echo "expected tofu to refuse the wrong passphrase" >&2
  exit 1
fi
echo "generated in $out"
