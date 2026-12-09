#!/bin/sh
# Bootstraps the RustFS object store that backs the local Unity Catalog, and
# renders Unity Catalog's configuration.
#
#   1. wait for the RustFS S3 API to answer
#   2. create the UC storage bucket if it does not exist
#   3. render etc/conf into the shared `uc_conf` volume, setting the bucket and
#      the server.authorization mode in server.properties
#   4. generate the credential encryption key, once (kept until `just clean`)
#
# No storage credentials are configured here. Since 0.8, Unity Catalog reaches
# S3-compatible storage through an s3_compatible_access_key storage credential
# and an external location with an endpoint, which storage-init registers once
# the server is up (etc/unitycatalog/storage-init.sh). The server then calls
# AssumeRole on RustFS for every vend, so nothing set up here expires.
set -eu

ENDPOINT="${RUSTFS_ENDPOINT:-http://rustfs:9000}"
BUCKET="${UC_STORAGE_BUCKET:-uc-warehouse}"
REGION="${S3_REGION:-us-east-1}"
# server.authorization for UC (UC_AUTHORIZATION in .env).
AUTHORIZATION="${UC_AUTHORIZATION:-disable}"
# The server image's user and group (uid 100, gid 101).
UC_OWNER=100:101
KEY_FILE=/conf/credential-encryption.key

log() { echo "[rustfs-init] $*"; }

case "$AUTHORIZATION" in
  enable|disable) ;;
  *)
    log "ERROR: UC_AUTHORIZATION must be 'enable' or 'disable', got '${AUTHORIZATION}'" >&2
    exit 1
    ;;
esac

export AWS_ACCESS_KEY_ID="${RUSTFS_ACCESS_KEY:-rustfsadmin}"
export AWS_SECRET_ACCESS_KEY="${RUSTFS_SECRET_KEY:-rustfsadmin}"
export AWS_DEFAULT_REGION="$REGION"

log "waiting for RustFS at ${ENDPOINT} ..."
i=0
until aws --endpoint-url "$ENDPOINT" s3api list-buckets >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 60 ]; then
    log "ERROR: RustFS did not become ready in time" >&2
    exit 1
  fi
  sleep 2
done
log "RustFS is up."

if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1; then
  log "bucket s3://${BUCKET} already exists."
else
  log "creating bucket s3://${BUCKET} ..."
  aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket "$BUCKET" >/dev/null
fi

log "rendering UC config into /conf ..."
# Each file is written beside its final name and renamed into place, so a
# server started alongside this never reads a half-written file. hibernate and
# log4j2 are copied as-is; server.properties gets the bucket and the auth mode.
rm -f /conf/.*.properties.tmp
for f in /templates/*.properties; do
  bn="$(basename "$f")"
  if [ "$bn" = "server.properties" ]; then
    sed \
      -e "s|@S3_BUCKET@|${BUCKET}|g" \
      -e "s|@S3_REGION@|${REGION}|g" \
      -e "s|^server\.authorization=.*|server.authorization=${AUTHORIZATION}|" \
      "$f" > "/conf/.$bn.tmp"
  else
    cp -f "$f" "/conf/.$bn.tmp"
  fi
done

# Identity provider for UC_AUTHORIZATION=enable (`just login`). Unset: none;
# admin tokens (`just token`) still work. UC_OAUTH_CLIENT_ID alone means
# Google; the other variables override its endpoints for another provider.
if [ -n "${UC_OAUTH_CLIENT_ID:-}" ]; then
  log "identity provider: client ${UC_OAUTH_CLIENT_ID}, issuer ${UC_OAUTH_ISSUER:-https://accounts.google.com}"
  {
    printf '\n# --- injected at runtime by etc/rustfs/bootstrap.sh (identity provider) ---\n'
    printf 'server.client-id=%s\n' "$UC_OAUTH_CLIENT_ID"
    printf 'server.audiences=%s\n' "$UC_OAUTH_CLIENT_ID"
    printf 'server.authorization-url=%s\n' "${UC_OAUTH_AUTHORIZATION_URL:-https://accounts.google.com/o/oauth2/v2/auth}"
    printf 'server.token-url=%s\n' "${UC_OAUTH_TOKEN_URL:-https://oauth2.googleapis.com/token}"
    printf 'server.allowed-issuers=%s\n' "${UC_OAUTH_ISSUER:-https://accounts.google.com}"
    printf 'server.allowed-jwks-uris=%s\n' "${UC_OAUTH_JWKS_URI:-https://www.googleapis.com/oauth2/v3/certs}"
  } >> /conf/.server.properties.tmp
fi

for f in /templates/*.properties; do
  bn="$(basename "$f")"
  mv -f "/conf/.$bn.tmp" "/conf/$bn"
done

# The key that encrypts the RustFS storage credential's secret in Postgres,
# used when .env leaves UC_SERVER_CREDENTIAL_ENCRYPTION_KEY blank
# (etc/unitycatalog/start-server.sh). Generated once: secrets stored with a key
# can't be read after it changes. Written beside its name and renamed, so an
# interrupted run can't leave a partial key that this check would then keep.
if [ ! -s "$KEY_FILE" ]; then
  log "generating the credential encryption key ..."
  (umask 077 && head -c 32 /dev/urandom | base64 > "$KEY_FILE.tmp")
  mv -f "$KEY_FILE.tmp" "$KEY_FILE"
fi
chmod 600 "$KEY_FILE"

# This container runs as root; the server runs as uid 100 and writes its token
# signing keys here, so the volume must be its own.
chown -R "$UC_OWNER" /conf
chmod u+rwx /conf

log "done. UC storage-root -> s3://${BUCKET}, server.authorization=${AUTHORIZATION}"
