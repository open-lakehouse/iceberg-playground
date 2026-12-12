# iceberg-playground — task runner
#
#   just              list every recipe
#   just up           start the local Unity Catalog (Iceberg REST) stack
#   just test         unit tests for every client (no stack needed)
#   just test-it      integration tests against the running stack
#   just ci           lint + unit + integration, starting the stack if needed
#   just on ecs X     run recipe X against .env.ecs (a remote UC) instead of .env
#
# Per-language recipes live in modules: `just rust::<recipe>` (rust/Justfile).
# iceberg-go and Java Iceberg will slot in alongside as `go::` and `java::`.
#
# Requires: docker (compose plugin), curl, jq, and the toolchain for each
# client (cargo for rust::). Recipes are bash 3.2-safe (stock macOS bash).

set dotenv-load
set shell := ["bash", "-euo", "pipefail", "-c"]

mod rust

# ---- Configuration (from .env, see .env.example) ---------------------------
# A key that is set but blank in .env (`UC_PORT=`) means "use the default",
# matching docker compose's `${UC_PORT:-8181}` and the Rust client.

uc_port := if env("UC_PORT", "") == "" { "8181" } else { env("UC_PORT") }
uc_url := if env("UC_URL", "") == "" { "http://localhost:" + uc_port } else { trim_end_match(env("UC_URL"), "/") }
uc_api := uc_url + "/api/2.1/unity-catalog"
iceberg_rest_uri := if env("ICEBERG_REST_URI", "") == "" { uc_api + "/iceberg" } else { env("ICEBERG_REST_URI") }
catalog := if env("UC_ICEBERG_CATALOG", "") == "" { "unity" } else { env("UC_ICEBERG_CATALOG") }
rustfs_api_port := if env("RUSTFS_API_PORT", "") == "" { "9100" } else { env("RUSTFS_API_PORT") }
rustfs_console_port := if env("RUSTFS_CONSOLE_PORT", "") == "" { "9101" } else { env("RUSTFS_CONSOLE_PORT") }
# Where `wire-log` forwards S3 requests: S3_ENDPOINT_URL, else (unset or blank)
# the local RustFS. The endpoint UC vends only resolves inside the compose network.
s3_endpoint := if env("S3_ENDPOINT_URL", "") == "" { "http://localhost:" + rustfs_api_port } else { env("S3_ENDPOINT_URL") }

compose := "docker compose"

# `local` (the compose stack) or a remote deployment's name, set by its env
# file (PLAYGROUND_TARGET=ecs in .env.ecs). Stack recipes only run locally.
target := if env("PLAYGROUND_TARGET", "") == "" { "local" } else { env("PLAYGROUND_TARGET") }

# How hints name a recipe: `just login`, or `just on ecs login` under `just on ecs`.
just_cmd := if env("PLAYGROUND_ENV_FILE", "") == "" { "just" } else { "just on " + trim_start_match(env("PLAYGROUND_ENV_FILE"), ".env.") }

# Recipes call just again through this, never a bare just_executable(). Under
# `just on <name>` it loads .env.<name> again: a nested just would otherwise
# search for .env, and since an env file only fills variables that are unset,
# it would add whatever .env.<name> leaves out.
env_file := trim(env("PLAYGROUND_ENV_FILE", ""))
just_self := quote(just_executable()) + if env_file == "" { "" } else { " --dotenv-path " + quote(absolute_path(env_file)) }

# Bearer token for every recipe, including rust:: lessons and tests, in order:
# UC_TOKEN if set; with UC_TOKEN_SOURCE=keychain, the token `just login` stored
# for UC_URL; with UC_AUTHORIZATION=enable, an admin token signed with the local
# server's key (bin/uc-admin-token). Empty if none is available yet.
export UC_TOKEN := if env("UC_TOKEN", "") != "" { env("UC_TOKEN") } else if env("UC_TOKEN_SOURCE", "") == "keychain" { `python3 -I scripts/uc-login.py token 2>/dev/null || true` } else if env("UC_AUTHORIZATION", "disable") == "enable" { `docker compose exec -T unitycatalog ./bin/uc-admin-token 2>/dev/null | tr -d '[:space:]' || true` } else { "" }

# ---- Meta -------------------------------------------------------------------

# List all recipes (default).
[group('meta')]
default:
    @{{just_self}} --list --list-submodules

# By the time this runs, just has loaded .env and set UC_TOKEN, and a variable
# you set looks the same as one .env filled in. So it re-runs just with exactly
# the environment you started it with (scripts/caller-env.py; Linux or macOS):
# your variables, UC_TOKEN=... included, still win, and .env.<target> fills
# in the rest. Nothing from .env reaches the run. Run it from a shell, not from
# inside another recipe, whose environment already holds .env.
# Run a recipe against .env.<target> instead of .env: `just on ecs test-it`.
[group('meta')]
[positional-arguments]
on env_name +recipe:
    #!/usr/bin/env bash
    set -euo pipefail
    name="$1"; shift
    case "$name" in
        "" | *[!A-Za-z0-9_.-]*) echo "'$name' is not an env file name: use letters, digits, '.', '_', '-'." >&2; exit 2 ;;
    esac
    if [ ! -f ".env.$name" ]; then
        template=".env.$name.example"; [ -f "$template" ] || template=".env.ecs.example"
        echo "No .env.$name. Start from a template: cp $template .env.$name" >&2
        exit 1
    fi
    # An absolute path: a relative one is resolved in each module's directory,
    # and in rust/ just finds no .env.<name> there and loads ../.env instead.
    exec python3 -I scripts/caller-env.py {{just_pid()}} PLAYGROUND_ENV_FILE=".env.$name" -- \
        {{quote(just_executable())}} --dotenv-path "$PWD/.env.$name" "$@"

# Create .env from .env.example if it doesn't exist yet (idempotent).
[group('meta')]
init:
    @test -f .env && echo ".env already exists; leaving it as is." \
        || { cp .env.example .env && echo "Created .env from .env.example."; }

# ---- Stack lifecycle --------------------------------------------------------

# Start the stack (detached), wait for UC and its storage, and create the warehouse catalog.
[group('stack')]
up: _local init
    {{compose}} up -d
    @{{just_self}} _wait-uc
    @{{just_self}} _wait-storage
    @# A fresh just process: in auth mode it can now read the server's token.
    @{{just_self}} catalog-create
    @{{just_self}} urls

# The default images are pinned, but a UC_IMAGE such as a -SNAPSHOT tag moves, and
# compose never re-pulls on its own.
# Pull the latest images (including a new UC snapshot); `just restart` to use them.
[group('stack')]
pull: _local
    {{compose}} pull

# Stop and remove containers. Volumes (catalog metadata + table data) survive.
[group('stack')]
down: _local
    {{compose}} down

alias stop := down

# Restart the stack. Also how a changed UC_AUTHORIZATION takes effect.
[group('stack')]
restart: down up

# Stop the stack AND delete its volumes: all catalogs, tables, and data.
[group('stack')]
clean: _local
    {{compose}} down --volumes

# Show running services.
[group('stack')]
ps: _local
    {{compose}} ps -a

# Follow logs for every service, or one: `just logs unitycatalog`.
[group('stack')]
logs *service: _local
    {{compose}} logs -f {{service}}

# Two proxies on 127.0.0.1 (scripts/wire-log.py) print and log, credentials
# redacted, every request a client makes to Unity Catalog and to RustFS, in
# wire-log/requests.jsonl. Given a recipe, they run it with UC_URL,
# ICEBERG_REST_URI and S3_ENDPOINT_URL pointing at them, and stop when it
# exits; with none, they serve until Ctrl-C. WIRE_LOG_REST_PORT and
# WIRE_LOG_S3_PORT move them from 18181 and 19100.
# Log a recipe's Iceberg REST and S3 requests: `just wire-log rust::lesson 03`.
[group('stack')]
[positional-arguments]
wire-log *recipe: _local
    #!/usr/bin/env bash
    set -euo pipefail
    proxy=(python3 -I scripts/wire-log.py --rest-uri {{quote(iceberg_rest_uri)}} --s3-endpoint {{quote(s3_endpoint)}}
        --rest-port "${WIRE_LOG_REST_PORT:-18181}" --s3-port "${WIRE_LOG_S3_PORT:-19100}")
    if [ "$#" -eq 0 ]; then exec "${proxy[@]}"; fi
    exec "${proxy[@]}" -- {{just_self}} "$@"

# Print the endpoints clients and humans use.
[group('stack')]
urls:
    @echo ""
    @echo "Unity Catalog           {{uc_url}}   (target: {{target}}, $(if [ "{{target}}" = local ]; then echo "auth: ${UC_AUTHORIZATION:-disable}"; else echo "token from: ${UC_TOKEN_SOURCE:-UC_TOKEN}"; fi))"
    @test "{{target}}" = local || exit 0; echo "  image                 $({{compose}} ps unitycatalog --format '{{{{.Image}}' 2>/dev/null) ($(docker inspect --format '{{{{.Image}}' "$({{compose}} ps -q unitycatalog)" 2>/dev/null | cut -c8-19))"
    @echo "Iceberg REST catalog    {{iceberg_rest_uri}}   (warehouse={{catalog}})"
    @test "{{target}}" = local || exit 0; echo "RustFS S3 API           http://localhost:{{rustfs_api_port}}"
    @test "{{target}}" = local || exit 0; echo "RustFS console          http://localhost:{{rustfs_console_port}}   (${RUSTFS_ACCESS_KEY:-rustfsadmin} / ${RUSTFS_SECRET_KEY:-rustfsadmin})"

# Open psql on UC's metadata database (handy for seeing how UC stores tables).
[group('stack')]
psql: _local
    {{compose}} exec postgres psql -U uc_default_user -d ucdb

# The token is metastore OWNER and never expires; it stays valid until the
# server's signing key changes (`just clean`). Since 0.8 the server keeps no
# token file: bin/uc-admin-token signs a new one with the server's key. The
# recipes and the Rust client already use one automatically when
# UC_AUTHORIZATION=enable.
# Print an admin token for the local UC.
[group('stack')]
token: _local
    @{{compose}} exec -T unitycatalog ./bin/uc-admin-token | tr -d '[:space:]'; echo

# Stack recipes manage the local compose project; refuse them for a remote target.
_local:
    @test "{{target}}" = local || { echo "This recipe manages the local stack; the current target is {{target}} (PLAYGROUND_TARGET)." >&2; exit 1; }

# Block until UC's REST API answers (200 with auth off, 401 with auth on).
_wait-uc:
    #!/usr/bin/env bash
    set -euo pipefail
    printf 'Waiting for Unity Catalog at %s ' "{{uc_url}}"
    for _ in $(seq 1 90); do
        code="$(curl -s -o /dev/null -m 2 -w '%{http_code}' "{{uc_api}}/catalogs" || true)"
        case "$code" in
            200|401) echo " ready."; exit 0 ;;
        esac
        printf '.'
        sleep 2
    done
    echo
    echo "Unity Catalog did not come up in time. Check: just logs unitycatalog" >&2
    exit 1

# Block until storage-init has registered RustFS with UC: the storage credential
# and external location every vend and every new table's metadata.json need.
_wait-storage:
    @{{compose}} wait storage-init >/dev/null \
        || { echo "storage-init could not register RustFS with Unity Catalog. Check: just logs storage-init" >&2; exit 1; }

# ---- Unity Catalog admin (UC REST API, not Iceberg REST) --------------------

# Iceberg REST only serves UC catalogs that already exist: an unknown
# `warehouse` 404s on GET /v1/config. Every client assumes this one exists.
# Create a UC catalog to use as an Iceberg warehouse (idempotent).
[group('catalog')]
catalog-create name=catalog:
    #!/usr/bin/env bash
    set -euo pipefail
    # The token reaches curl on stdin (-H @-), never on its command line.
    uc() { if [ -n "${UC_TOKEN:-}" ]; then printf 'Authorization: Bearer %s\n' "$UC_TOKEN" | curl -H @- "$@"; else curl "$@"; fi; }
    if [ -z "${UC_TOKEN:-}" ] && [ "${UC_TOKEN_SOURCE:-}" = keychain ]; then
        echo "warning: no stored token for {{uc_url}}; run \`{{just_cmd}} login\`" >&2
    elif [ -z "${UC_TOKEN:-}" ] && [ "${UC_AUTHORIZATION:-disable}" = enable ]; then
        echo "warning: UC_AUTHORIZATION=enable, but UC_TOKEN is empty and the admin token could not be read from the unitycatalog container" >&2
    fi
    code="$(uc -s -o /dev/null -w '%{http_code}' "{{uc_api}}/catalogs/{{name}}" || true)"
    case "$code" in
        200)
            echo "UC catalog '{{name}}' already exists."
            # Objects created while auth was disabled have no owner, and once auth
            # is on nobody (the admin included) may use them. Catalog grants don't
            # inherit to existing schemas/tables in UC OSS, so only fix the catalog.
            owner="$(uc -sf "{{uc_api}}/catalogs/{{name}}" | jq -r '.owner // empty')"
            if [ "${UC_AUTHORIZATION:-disable}" = enable ] && [ -z "$owner" ]; then
                if uc -sf -o /dev/null -X PATCH -H 'Content-Type: application/json' \
                    -d '{"changes":[{"principal":"admin","add":["USE CATALOG","CREATE SCHEMA"],"remove":[]}]}' \
                    "{{uc_api}}/permissions/catalog/{{name}}"; then
                    echo "  It was created with auth disabled and has no owner: granted admin USE CATALOG + CREATE SCHEMA." >&2
                else
                    echo "  It was created with auth disabled and has no owner, and granting admin access failed." >&2
                fi
                echo "  Schemas and tables created before auth was enabled stay unwritable; \`just clean && just up\` starts fresh." >&2
            fi ;;
        404)
            uc -fsS -X POST -H 'Content-Type: application/json' \
                -d '{"name": "{{name}}", "comment": "iceberg-playground warehouse"}' \
                "{{uc_api}}/catalogs" >/dev/null
            echo "Created UC catalog '{{name}}'." ;;
        401|403) echo "HTTP ${code} looking up catalog '{{name}}': UC_TOKEN is missing or lacks access." >&2; exit 1 ;;
        000) echo "Could not reach Unity Catalog at {{uc_url}}; is the stack up (just up)?" >&2; exit 1 ;;
        *) echo "Unexpected HTTP ${code} looking up catalog '{{name}}'." >&2; exit 1 ;;
    esac

#   just ls            catalogs
#   just ls unity      schemas (= Iceberg namespaces) in `unity`
#   just ls unity ns   tables in unity.ns
# List UC catalogs, or the schemas / tables under one (UC's view, not Iceberg's).
[group('catalog')]
ls catalog_name="" schema="":
    #!/usr/bin/env bash
    set -euo pipefail
    # The token reaches curl on stdin (-H @-), never on its command line.
    uc() { if [ -n "${UC_TOKEN:-}" ]; then printf 'Authorization: Bearer %s\n' "$UC_TOKEN" | curl -H @- "$@"; else curl "$@"; fi; }
    if [ -z "${UC_TOKEN:-}" ] && [ "${UC_TOKEN_SOURCE:-}" = keychain ]; then
        echo "warning: no stored token for {{uc_url}}; run \`{{just_cmd}} login\`" >&2
    elif [ -z "${UC_TOKEN:-}" ] && [ "${UC_AUTHORIZATION:-disable}" = enable ]; then
        echo "warning: UC_AUTHORIZATION=enable, but UC_TOKEN is empty and the admin token could not be read from the unitycatalog container" >&2
    fi
    if [ -z "{{catalog_name}}" ]; then
        uc -fsS "{{uc_api}}/catalogs" | jq -r '.catalogs[]?.name'
    elif [ -z "{{schema}}" ]; then
        uc -fsS "{{uc_api}}/schemas?catalog_name={{catalog_name}}" | jq -r '.schemas[]?.full_name'
    else
        uc -fsS "{{uc_api}}/tables?catalog_name={{catalog_name}}&schema_name={{schema}}" \
            | jq -r '.tables[]? | "\(.catalog_name).\(.schema_name).\(.name)\t\(.data_source_format)\t\(.storage_location)"'
    fi

# ---- Sign-in (UC with an OAuth identity provider) ---------------------------
# See scripts/uc-login.py. Tokens live in the macOS Keychain and are never
# printed; set UC_TOKEN_SOURCE=keychain (as .env.ecs.example does) to use them.

# Opens the browser; needs UC_OAUTH_CLIENT_ID and the client secret.
# Sign in through the identity provider and store a UC token for UC_URL.
[group('auth')]
login:
    @python3 -I scripts/uc-login.py login

# Store the OAuth client secret in the Keychain (prompted, not echoed).
[group('auth')]
login-secret:
    @python3 -I scripts/uc-login.py store-secret

# Show who the stored UC token is for and when it expires (never the token).
[group('auth')]
whoami:
    @python3 -I scripts/uc-login.py whoami

# Delete the stored UC token for UC_URL.
[group('auth')]
logout:
    @python3 -I scripts/uc-login.py logout

# ---- Tests (all clients) ----------------------------------------------------

# Unit tests for every client, plus test-scripts. No stack needed.
[group('test')]
test: test-scripts rust::test

# They use throwaway env files and fake docker/cargo/curl/Keychain: no stack,
# credentials, or network.
# Tests for scripts/ and for which env file and variables recipes run with.
[group('test')]
test-scripts:
    python3 -I -m unittest discover -s scripts/tests -p 'test_*.py'

# Integration tests for every client against the running stack (`just up`).
# Arguments filter and flag the test binary: `just test-it unity::concurrent`.
[group('test')]
test-it *args: _wait-uc
    @{{just_self}} rust::test-it {{args}}

# Format check + lints for every client.
[group('test')]
lint: rust::lint

# Everything CI runs: lint, unit and SQL tests, then integration tests on a live stack.
[group('test')]
ci: lint test rust::test-sql up
    @# A fresh just process, so an auth-enabled UC's token is picked up.
    @{{just_self}} test-it
