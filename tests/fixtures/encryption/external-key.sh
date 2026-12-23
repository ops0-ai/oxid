#!/bin/sh
# An OpenTofu external key provider (protocol version 1) for tests/tofu_encryption_kms_test.rs:
# a fixed test-only key, and metadata stored with the state. Run as `sh external-key.sh`.
set -e
echo '{"magic":"OpenTofu-External-Key-Provider","version":1}'
cat >/dev/null
cat <<'EOF'
{"keys":{"encryption_key":"b3hpZC10ZXN0LWV4dGVybmFsLWtleS0zMmJ5dGVzISE=","decryption_key":"b3hpZC10ZXN0LWV4dGVybmFsLWtleS0zMmJ5dGVzISE="},"meta":{"external_data":{"key_id":"test-1"}}}
EOF
