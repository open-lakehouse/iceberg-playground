#!/bin/sh
# Starts Unity Catalog with UC_SERVER_CREDENTIAL_ENCRYPTION_KEY set. The key
# encrypts the secret key of the RustFS storage credential in Postgres, and
# Unity Catalog refuses to store that credential without one. When .env leaves
# it blank, the key rustfs-init generated into etc/conf (the uc_conf volume) is
# used, so it stays the same across `just down` / `just up` until `just clean`.
set -eu

if [ -z "${UC_SERVER_CREDENTIAL_ENCRYPTION_KEY:-}" ]; then
  key_file=etc/conf/credential-encryption.key
  if [ ! -s "$key_file" ]; then
    echo "[start-server] $key_file is missing; rustfs-init writes it, so start the stack with 'just up'" >&2
    exit 1
  fi
  UC_SERVER_CREDENTIAL_ENCRYPTION_KEY="$(cat "$key_file")"
  export UC_SERVER_CREDENTIAL_ENCRYPTION_KEY
fi

exec ./bin/start-uc-server "$@"
