#!/bin/sh
# An OpenTofu external key provider (protocol version 1) for tests/tofu_encryption_kms_test.rs:
# a fixed test-only key, and metadata stored with the state. Run as `sh external-key.sh`.
# It checks its input as OpenTofu 1.11 sends it: `{"external_data":null}` for a new key (no
# decryption key then), the stored metadata to decrypt; anything else fails.
set -e
echo '{"magic":"OpenTofu-External-Key-Provider","version":1}'
INPUT=$(cat)
KEY='"encryption_key":"b3hpZC10ZXN0LWV4dGVybmFsLWtleS0zMmJ5dGVzISE="'
META='"meta":{"external_data":{"key_id":"test-1"}}'
case "$INPUT" in
  '{"external_data":null}')
    echo "{\"keys\":{$KEY},$META}" ;;
  *'"key_id":"test-1"'*)
    echo "{\"keys\":{$KEY,\"decryption_key\":\"b3hpZC10ZXN0LWV4dGVybmFsLWtleS0zMmJ5dGVzISE=\"},$META}" ;;
  *)
    echo "unexpected input: $INPUT" >&2
    exit 1 ;;
esac
