#!/bin/sh
# Bootstraps the RustFS object store that backs the local Unity Catalog.
#
#   1. wait for the RustFS S3 API to answer
#   2. create the UC storage bucket if it does not exist
#   3. mint a short-lived STS credential (AssumeRole) from RustFS
#   4. render etc/conf into the shared `uc_conf` volume, injecting the bucket /
#      region / server.authorization mode into server.properties and appending
#      the freshly-minted creds
#
# Why STS instead of the static root key: UC's credential vendor
# (AwsCredentialVendor) only returns static credentials verbatim to clients when a
# *session token* is present; otherwise it falls back to AWS STS AssumeRole,
# which cannot reach RustFS (the server has no custom STS endpoint setting).
# RustFS — like MinIO — rejects a session token it did
# not issue, so the token must be a real RustFS STS token. We mint one here and
# hand it to UC, which vends it to Iceberg clients (iceberg-rust, iceberg-go,
# Spark) in each LoadTable response. Clients read/write s3://<bucket>/…
# against the client-side S3 endpoint they are configured with (S3_ENDPOINT_URL).
#
# The STS credential expires (default 12h). Re-mint + reload it with:
#   just rotate-creds
set -eu

ENDPOINT="${RUSTFS_ENDPOINT:-http://rustfs:9000}"
BUCKET="${UC_STORAGE_BUCKET:-uc-warehouse}"
REGION="${S3_REGION:-us-east-1}"
DURATION="${STS_DURATION_SECONDS:-43200}"
# server.authorization for UC (UC_AUTHORIZATION in .env).
AUTHORIZATION="${UC_AUTHORIZATION:-disable}"

log() { echo "[rustfs-init] $*"; }

case "$AUTHORIZATION" in
  enable|disable) ;;
  *)
    log "ERROR: UC_AUTHORIZATION must be 'enable' or 'disable', got '${AUTHORIZATION}'" >&2
    exit 1
    ;;
esac

# Sign S3/STS calls to RustFS with the long-term root key (required to call
# AssumeRole — temporary creds and service accounts cannot).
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

log "minting STS credentials (duration ${DURATION}s) ..."
creds="$(aws --endpoint-url "$ENDPOINT" sts assume-role \
  --role-arn "arn:aws:iam::000000000000:role/unity-catalog" \
  --role-session-name "unity-catalog-bootstrap" \
  --duration-seconds "$DURATION" \
  --query 'Credentials.[AccessKeyId,SecretAccessKey,SessionToken]' \
  --output text)"

ak="$(printf '%s\n' "$creds" | awk '{print $1}')"
sk="$(printf '%s\n' "$creds" | awk '{print $2}')"
st="$(printf '%s\n' "$creds" | awk '{print $3}')"

if [ -z "$ak" ] || [ -z "$sk" ] || [ -z "$st" ]; then
  log "ERROR: failed to obtain STS credentials from RustFS" >&2
  exit 1
fi

log "rendering UC config into /conf ..."
# Copy every shipped config file (hibernate + log4j2) as-is, then render
# server.properties. bucket/region are simple values so sed is safe; the
# base64-ish STS credentials are appended with printf (never passed through sed)
# so special characters can't break the substitution — Java Properties keeps the
# last definition of each key, so these override the blank lines in the template.
for f in /templates/*.properties; do
  bn="$(basename "$f")"
  [ "$bn" = "server.properties" ] && continue
  cp -f "$f" "/conf/$bn"
done

sed \
  -e "s|@S3_BUCKET@|${BUCKET}|g" \
  -e "s|@S3_REGION@|${REGION}|g" \
  -e "s|^server\.authorization=.*|server.authorization=${AUTHORIZATION}|" \
  /templates/server.properties > /conf/server.properties

{
  printf '\n# --- injected at runtime by etc/rustfs/bootstrap.sh (RustFS STS creds) ---\n'
  printf 's3.accessKey.0=%s\n' "$ak"
  printf 's3.secretKey.0=%s\n' "$sk"
  printf 's3.sessionToken.0=%s\n' "$st"
} >> /conf/server.properties

# Identity provider for UC_AUTHORIZATION=enable (`just login`). Unset: none;
# UC's own tokens (`just token`) still work. UC_OAUTH_CLIENT_ID alone means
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
  } >> /conf/server.properties
fi

log "done. UC storage-root -> s3://${BUCKET} (creds valid for ~${DURATION}s), server.authorization=${AUTHORIZATION}"
