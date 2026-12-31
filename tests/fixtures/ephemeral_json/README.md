Recorded with OpenTofu v1.11.5 (darwin_arm64), `CHECKPOINT_DISABLE=1`, each in a new empty
directory, then `jq -c 'del(."@timestamp")'` on every line.

`apply-random.jsonl` (hashicorp/random 3.7.2; configurations condensed here to one line each):

    ephemeral "random_password" "p" { length = 12, special = false }
    resource "terraform_data" "w" { provisioner "local-exec" { command = "true", environment = { P = ephemeral.random_password.p.result } } }

    tofu init -input=false -no-color
    tofu apply -json -auto-approve -input=false

`plan-open-error-tls.jsonl` (hashicorp/tls 4.1.0; the open fails: `rsa: key too small`):

    ephemeral "tls_private_key" "k" { algorithm = "RSA", rsa_bits = 16 }

    tofu init -input=false -no-color
    tofu plan -json -input=false

The configurations are the ones in `tests/ephemeral_resource_test.rs`
(`json_ephemeral_messages_match_tofu`), with the `required_providers` block of that file.
