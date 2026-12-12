# iceberg-playground

A local environment for learning Apache Iceberg. It walks through how to use real clients 
using the actual Iceberg REST Catalog (IRC): 

Supports **iceberg-rust** today, with iceberg-go and Java Iceberg to follow.

- The catalog implementation here is [**Unity Catalog**](https://unitycatalog.io), which serves
  native Iceberg tables over the Iceberg REST protocol. The default image is the official
  `unitycatalog/unitycatalog` 0.8.0 release; `UC_IMAGE` in `.env` selects another 0.8+ build.
  Table data lives on **RustFS** (S3-compatible) and catalog metadata in **Postgres**, all via
  docker compose.
- The clients run on your host. For each table, UC asks RustFS for a short-lived
  session that only reaches the table's files and vends it, so clients only need
  to know where the catalog and the object store are.
- Tables are Iceberg format v3. Lesson 02 creates `rides` as v3 and every
  conformance case runs on v3 tables, so row lineage and column defaults are
  part of what they cover ([Known gaps](#known-gaps) lists what doesn't work
  yet). Experimental; v4 will follow as clients support it.

```
 iceberg-rust (host) ──Iceberg REST──▶ unitycatalog :8181 ──JDBC──▶ postgres
        │                                    │
        └──────S3 + vended creds─────────────┴─────────────────────▶ rustfs :9100
```

Host ports default to 8181 / 9100 / 9101 so this stack can run next to the
sibling unitycatalog-playground repo (8080 / 9000 / 9001). To run a second
checkout of *this* repo, give it its own `COMPOSE_PROJECT_NAME` and ports in its
`.env` (see `.env.example`).

## Quickstart

Requires docker (with compose), `just` ≥ 1.50 (the tested module/environment
behavior), `curl`, `jq`,
Python ≥ 3.10 (standard library only), and Rust installed through
[rustup](https://rustup.rs/).

The checkout selects **Rust 1.100.0** in `rust-toolchain.toml`, including clippy,
rustfmt, Rust sources, and rust-analyzer. With rustup, the first `cargo` or
`rustc` command installs that toolchain if needed. The crate's minimum supported
Rust version remains **1.95**, and its edition remains **2024**; neither is the
development toolchain pin.

```bash
rustc --version       # confirm the pinned Rust 1.100.0 toolchain
just up               # start UC + RustFS + Postgres, create the `unity` catalog
just rust::lesson 01  # connect and list namespaces
just rust::lessons    # run every lesson end to end, from a fresh table
just down             # stop (data survives); `just clean` wipes everything
```

`just` with no arguments lists every recipe.

## Lessons (`rust/examples/`)

Each lesson is a small, commented program. They build on one table,
`unity.iceberg_rust.rides`, so run them in order the first time.

| Lesson | Run | Covers |
|---|---|---|
| 01 connect | `just rust::lesson 01` | `RestCatalog`, the UC `warehouse` = catalog-name handshake, namespaces |
| 02 create table | `just rust::lesson 02 [--recreate]` | Schemas, field IDs, identifier fields, `TableCreation`, format v3 through the `format-version` property |
| 03 append | `just rust::lesson 03` | Arrow → Parquet writer stack, `fast_append` transactions, snapshots, v3 row IDs |
| 04 scan | `just rust::lesson 04` | Projections, predicates, file pruning with `plan_files` |
| 05 time travel | `just rust::lesson 05` | Snapshot history with each snapshot's row IDs, `inspect()` metadata tables, reading old snapshots |
| 06 SQL | `just rust::lesson 06` | DataFusion over the catalog: `SELECT`, `INSERT INTO`, quoted identifiers that preserve configured names (first build is slow) |

You can also run them directly: `cd rust && cargo run --example 03_append`. The
crate reads the repo-root `.env` itself, so `just` isn't required. To see every
request a lesson makes, run it under [`just wire-log`](#watching-the-wire-just-wire-log).

A `rides` table from before the move to v3 stays v2: lesson 02 says so, and
`--recreate` starts over as v3. To upgrade a table in place instead, commit
`tx.upgrade_table_version().set_format_version(FormatVersion::V3)`. The upgrade
is metadata-only, and the next append assigns row IDs to the existing rows too
(the `v2_tables_upgrade_to_v3` case).

Lesson 06 quotes the catalog, namespace, and table as separate SQL identifiers.
Mixed-case names, hyphens, keywords, and embedded double quotes therefore retain
their configured meaning; the default table is written as
`"unity"."iceberg_rust"."rides"`.

## Watching the wire (`just wire-log`)

Every lesson is a conversation with two servers: Iceberg REST calls to Unity
Catalog, and S3 calls to RustFS made with the credentials UC vends.
`just wire-log` puts a logging proxy in front of each (`scripts/wire-log.py`,
standard library only) and runs a recipe through them:

```bash
just wire-log rust::lesson 03    # one lesson, with every request it makes
just wire-log rust::lessons      # any recipe works: all the lessons, test-it, ...
just wire-log                    # no recipe: serve until Ctrl-C, for a client in another terminal
```

```
 iceberg-rust ──Iceberg REST──▶ wire-log :18181 ──▶ unitycatalog :8181
        │
        └──────S3──────────────▶ wire-log :19100 ──▶ rustfs :9100
```

The recipe runs with `UC_URL`, `ICEBERG_REST_URI`, and `S3_ENDPOINT_URL`
pointing at the proxies, and each request prints one line as its response comes
back, in order with the lesson's own output. Lesson 03, for example, writes the
Parquet file, the manifest, and the manifest list straight to RustFS, then
commits with one `POST` whose requirements and updates the line lists (paths
shortened here):

```
[rest] GET    200 /v1/catalogs/unity/namespaces/iceberg_rust/tables/rides  vended credentials, expire 00:28:18
Arrow schema derived from Iceberg (note the field IDs):
  …
[s3]   PUT    200 /uc-warehouse/__unitystorage/tables/fdc4c54c-…/data/lesson03-01a2676f-…-00000.parquet  2,756 B up

wrote 1 data file(s):
  s3://uc-warehouse/__unitystorage/tables/fdc4c54c-…/data/lesson03-01a2676f-…-00000.parquet (5 rows, 2756 bytes)
[rest] GET    200 /v1/catalogs/unity/namespaces/iceberg_rust/tables/rides  vended credentials, expire 00:28:18
[s3]   PUT    200 /uc-warehouse/__unitystorage/tables/fdc4c54c-…/metadata/01a2676f-…-m0.avro  3,981 B up
[s3]   PUT    200 /uc-warehouse/__unitystorage/tables/fdc4c54c-…/metadata/snap-4506652442444410843-0-01a2676f-….avro  1,633 B up
[rest] POST   200 /v1/catalogs/unity/namespaces/iceberg_rust/tables/rides  requires assert-table-uuid, assert-ref-snapshot-id; updates add-snapshot, set-snapshot-ref; vended credentials, expire 00:28:18

committed snapshot 4506652442444410843
```

Each request is also appended to `wire-log/requests.jsonl` (git-ignored) as one
JSON object, with the REST bodies in full: `jq 'select(.request.updates?) |
.request' wire-log/requests.jsonl` prints every commit. A failed request shows
the server's error type and message in both places.

What the proxies keep, and what they never keep:

- **Iceberg REST:** method, path, status, duration, the `User-Agent` and
  `X-Iceberg-Access-Delegation` headers, and JSON or form bodies with every
  credential value replaced by `<redacted>`: the vended session
  (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`), OAuth tokens
  and client secrets, and any other key named like a secret. The bearer token is
  forwarded, never logged.
- **S3:** method, path, status, duration, `Range`, byte counts, and an error's
  code and message. Never bodies or other headers, so no table data and no
  signatures.

Traffic passes through unchanged. In particular, the `Host` header is forwarded
as the client sent it, so SigV4 signatures, which cover the host, still verify.
The proxies speak plain HTTP on 127.0.0.1, for the local stack only.
`WIRE_LOG_REST_PORT` and `WIRE_LOG_S3_PORT` move them off 18181 and 19100.

## Tests

| Recipe | Needs the stack | Runs |
|---|---|---|
| `just test` | no | Python recipe-dispatch, OAuth callback, and wire-log proxy regressions, Rust unit tests, doctests, and the conformance suite on iceberg-rust's in-memory catalog; compiles lessons 01–05 (06 is compiled by `just lint`) |
| `just test-it` | yes | the conformance suite on the in-memory catalog **and** Unity Catalog, then a side-by-side matrix |
| `just rust::test-sql` | no | DataFusion SELECT/INSERT regressions for quoted catalog identifiers, including mixed case, punctuation, keywords, and embedded quotes |
| `just lint` | no | `cargo fmt --check` + clippy, all targets and features, `-D warnings` |
| `just ci` | starts it | lint → test → rust::test-sql → up → test-it |

### The conformance suite (`rust/tests/conformance/`)

Every case asserts what *should* happen (the Iceberg spec, or the contract of
the iceberg-rust API it uses) and runs once per backend:

- **memory**: iceberg-rust's in-memory catalog and storage. iceberg-rust on its
  own, no server: the reference column.
- **unity**: the same client through Unity Catalog's Iceberg REST catalog.

Every case works on format v3 tables unless it is about the format version
itself. Each backend gets the request it honours: the `format-version` property
for Unity Catalog, `TableCreation::format_version` for the in-memory catalog
(see the two `format_version_*` gaps below).

Each backend declares, per case, whether it is expected to work, has a
documented gap, or does not apply. A gap in both columns is an iceberg-rust gap;
a gap only under unity is in the REST client or in UC. Each gap names the
symptom its failure must show, so an unrelated breakage can't pass for the gap,
and a gap that stops reproducing fails the run as `FIXED?`. That is the signal
when `UC_IMAGE` points at a newer UC build or iceberg-rust is bumped:

```
  case                                 memory   unity
  committed_table_can_keep_writing     ok       gap
  readded_column_reads_as_null         gap      gap
  concurrent_appends_all_succeed       ok       ok      <- FAIL on UC 0.7.0
```

To compare UC builds (0.8.0 or later), set `UC_IMAGE`, then `just clean && just up && just test-it`.
`CONFORMANCE_VERBOSE=1` prints why each gap failed. Filter with
`just rust::test-it unity::concurrent` (one filter at a time). Each Unity Catalog
case runs in its own `it_<uuid>` namespace, which is dropped afterwards even on
failure; cleanup errors are printed, not hidden. The suite passes with UC auth
both disabled and enabled. Expectations and the README must agree: the
`meta::readme_documents_every_gap` check fails if a documented gap isn't named
below. Root recipes run every client's suite; per-language recipes live in
modules (`just rust::…`, later `go::…`).

## Configuration

`just up` creates `.env` from `.env.example`. Docker compose reads `.env` for
ports, bucket, and credentials, and the clients read the same file for
endpoints. Notable settings:

- `UC_PORT`, `RUSTFS_API_PORT`: host ports. Client endpoints follow them.
- `UC_ICEBERG_CATALOG`: the UC catalog used as the Iceberg `warehouse`.
- `UC_AUTHORIZATION=enable`: every request needs a bearer token. `just restart`
  applies it, but objects created while auth was off become unwritable (see
  [Known gaps](#known-gaps)), so prefer a fresh `just clean && just up`. If
  `UC_TOKEN` is blank, `just` recipes (lessons and tests included) use an admin
  token signed with the server's key (`just token`, which runs
  `bin/uc-admin-token`). Bare `cargo run` needs `UC_TOKEN`. With auth on, UC 0.8
  warns that signing with the key it generated in `etc/conf` is deprecated
  (`server.token-signing-private-key-file`); that is fine for this local stack.
- `UC_URL` / `ICEBERG_REST_URI` / `S3_ENDPOINT_URL`: point clients somewhere else.
  An empty `S3_ENDPOINT_URL=` means no override: the endpoint the catalog vends,
  else AWS S3.

### How the stack reaches storage

Unity Catalog 0.8 reaches S3-compatible storage through two catalog objects,
which `storage-init` registers on every `just up`
(`etc/unitycatalog/storage-init.sh`):

- the storage credential `rustfs` (`s3_compatible_access_key`): RustFS's keys,
  the secret encrypted in Postgres with `UC_SERVER_CREDENTIAL_ENCRYPTION_KEY`
  (generated into the stack's config volume unless `.env` sets it), plus a role
  ARN, which turns STS on;
- the external location `rustfs_warehouse`: `s3://uc-warehouse` on
  `http://rustfs:9000`, path-style.

For every `loadTable` and `createTable`, UC calls AssumeRole on RustFS and vends
a session that expires after an hour and only reaches that table's files, next
to the location's `s3.endpoint`, `s3.path-style-access` and `client.region`. The
vended endpoint only resolves inside the compose network, so the clients replace
it with `S3_ENDPOINT_URL` (`http://localhost:9100` by default). The server uses
the same credential for its own S3 IO, such as each new table's first
`metadata.json`. To see which keys a client gets (without their values):

```sh
curl -s localhost:8181/api/2.1/unity-catalog/iceberg/v1/catalogs/unity/namespaces/iceberg_rust/tables/rides | jq '.config | keys'
```

Since 0.8 the server no longer creates or migrates its Postgres schema itself:
`just up` runs `bin/start-uc-server --upgrade-schema` first (the
`upgrade-schema` service), which does nothing once the schema is current.

Published ports bind to 127.0.0.1 only. Auth is off by default and RustFS runs
with root dev credentials, so don't expose them.

Useful while learning: `just ls unity` / `just ls unity iceberg_rust` (UC's
view of the same objects), `just psql` (UC's metadata DB), and the RustFS
console at http://localhost:9101 to browse the actual Parquet and metadata
files. `just logs unitycatalog` shows the server log, but UC does not log its
Iceberg REST endpoint's 4xx/5xx responses, and iceberg-rust drops 500 response
bodies: to see why a request failed, run it under
[`just wire-log`](#watching-the-wire-just-wire-log), which shows each error
response, or replay it with `curl`.

## A remote Unity Catalog with sign-in (e.g. ECS)

`just on <name> <recipe>` runs any recipe against `.env.<name>` instead of
`.env`: lessons, `ls`, and the conformance suite (`just on ecs test-it` puts
the remote UC in the unity column). Caller-supplied environment variables take
precedence over the selected file, including `UC_TOKEN`. Local dotenv-derived
values are excluded from the target command and its child recipes. Stack recipes
(`up`, `down`, `clean`, ...) refuse to run for a remote target.

Run `just on` directly from your shell on **Linux or macOS**. The Python helper
restores the launching just process's startup environment before selecting the
target file; it does not print or save that environment. The initial just process
can still evaluate its local token lookup, but that derived token is not forwarded.
A shell or recipe that has already loaded `.env` has made those settings part of
the caller's environment, so they intentionally take precedence too. On other
platforms the helper returns an error rather than forward an unverified environment.

**Server (once, by a UC admin).** Enable auth with Google as the identity
provider, as in UC's `docs/server/auth.md`: `server.authorization=enable`,
`server.client-id` and `server.audiences` set to the OAuth client ID,
`server.allowed-issuers=https://accounts.google.com`, and
`server.allowed-jwks-uris=https://www.googleapis.com/oauth2/v3/certs`. Then
create your user (by email) and grant it `USE CATALOG` + `CREATE SCHEMA` on the
warehouse catalog; the conformance suite creates and drops an `it_<uuid>`
schema per case.

**The OAuth client's redirect URI.** Sign-in redirects the browser to
`http://localhost:$UC_OAUTH_REDIRECT_PORT` (8765 in `.env.ecs.example`). How
Google treats that depends on the client's type:

- **Web application** (likely, if the server's client also serves the UC UI):
  Google matches redirect URIs exactly, port included. Add
  `http://localhost:8765` (no trailing slash) under *Authorized redirect URIs*
  in Google Cloud Console → APIs & Services → Credentials. Otherwise Google
  answers `Error 400: redirect_uri_mismatch`. *Authorized JavaScript origins*
  don't count: that list is for in-page sign-in like the UC UI's (e.g.
  `http://localhost:3000`, which never redirects). Avoid port 3000 here, which
  the UI's dev server uses. Changes can take a few minutes to apply. `bin/uc auth login` has the same need: it uses a random port unless
  the server sets `server.redirect-port`.
- **Desktop app:** any loopback port works and nothing needs registering. To
  keep a Web client for the UI and use a Desktop client here, add the Desktop
  client's ID to `server.audiences` (comma-separated) and set it as
  `UC_OAUTH_CLIENT_ID`.

**Client.**

```bash
cp .env.ecs.example .env.ecs     # UC_URL, UC_OAUTH_CLIENT_ID, catalog, region
just on ecs login-secret         # once, in your own terminal: OAuth client secret -> Keychain
just on ecs login                # browser sign-in; UC token -> Keychain
just on ecs whoami               # who the token is for, and when it expires
just on ecs test-it              # memory vs the remote UC
```

`just login` runs `scripts/uc-login.py`. It does what `bin/uc auth login` does
(Google authorization code → `id_token` → UC token exchange at
`/api/1.0/unity-control/auth/tokens`, since UC only accepts tokens it issued),
with these properties:

- **The token is never printed.** It goes straight into the macOS Keychain,
  keyed by `UC_URL`; output shows only the identity, expiry, and a
  `sha256:` fingerprint. Recipes read it via `UC_TOKEN_SOURCE=keychain`, and
  `scripts/uc-login.py token` refuses to write it to a terminal.
- **It never sits in a command line, `.env`, or shell history.** It reaches curl
  on stdin (`-H @-`) and the Keychain through `security -i` (the prompted
  `security -w` path truncates values to 128 characters without an error).
- **The OAuth flow is hardened:** PKCE (S256), a checked `state` and `nonce`,
  and a callback listener bound to 127.0.0.1 only. The `id_token`'s audience,
  issuer, and expiry are checked before the exchange; UC verifies its signature.
  A callback with a missing or mismatched `state` gets HTTP 400 without ending
  the login attempt, so the valid provider redirect can still arrive.
- **The client secret** comes from `UC_SERVER_CLIENT_SECRET` (the variable
  `bin/uc` uses) or the Keychain (`just login-secret`, prompted, not echoed).

UC tokens expire (`server.access-token-timeout`, 24h by default): `just on ecs
login` again. `just on ecs logout` deletes the stored token.

The local stack can use a real identity provider too: set `UC_AUTHORIZATION=enable`,
`UC_OAUTH_CLIENT_ID` (Google by default), and `UC_TOKEN_SOURCE=keychain` in
`.env`, then `just clean && just up` and `just login`.

## Layout

```
docker-compose.yaml   Unity Catalog (UC_IMAGE) + upgrade-schema + storage-init, RustFS + rustfs-init, Postgres
etc/conf/             UC server config templates (rendered by rustfs-init)
etc/rustfs/           bootstrap: bucket, config render, credential encryption key
etc/unitycatalog/     server start (encryption key) and storage-init (credential + external location)
Justfile              stack lifecycle, UC admin, cross-language test entry points
scripts/              uc-login.py (`just login`), caller-env.py (`just on`), wire-log.py (`just wire-log`), tests/
rust/                 iceberg-rust crate: src/lib.rs (connection plumbing),
                      examples/ (lessons), tests/conformance/ (memory vs UC), Justfile (rust::)
```

## Known gaps

Found while building and reviewing the playground, against the default UC
image unless noted. Each row names its conformance case, so `just test-it`
shows whether it still holds; `memory` / `unity` say which backends it hits.

### Incorrect results

These return incorrect data without an error, so they matter most.

| Gap | Hits | What happens | Guard here | Case |
|---|---|---|---|---|
| The writer matches columns by position and ignores `required` | iceberg-rust (both) | Same-typed columns in a different order swap values; a null `long` reads back as `0`, a null `string` as `""` | `conform_batch` (used by `append_batches`) rejects both; lesson 03 builds its batch on the table's Arrow schema | `invalid_batches_are_rejected_before_anything_is_committed` |
| A stale handle commits into a recreated table | iceberg-rust (both) | `Transaction::commit` rebuilds `assert-table-uuid` from a reload by name, so after a drop + recreate the old handle's commit lands in the new table (on UC, pointing at files under the dropped table's location) | `iceberg_playground::commit` checks the UUID before commit, on the commit result, and on the final reloaded handle. Not atomic: a recreate racing the commit may already have received the write before the helper reports an error | `transaction_commit_rejects_a_stale_handle`, `playground_commit_rejects_a_stale_handle`, `playground_commit_rejects_a_recreate_before_its_reload` |
| Scans use the snapshot's schema, not the current one | iceberg-rust (both) | Schema-only changes are invisible until the next data commit; a dropped then re-added column shows the old column's values | None; avoid re-adding a dropped column name | `readded_column_reads_as_null` |
| Filters on a v3 `initial-default` column match nothing | iceberg-rust (both) | Old rows project the default, but `col = default` returns no rows | None | `v3_initial_default_column_is_filterable` |
| NaN comparisons depend on pruning | iceberg-rust (both) | `fare > 100` excludes a NaN row, `fare > 100 OR id > 3` includes it | None | `nan_comparisons_are_consistent` |

### Client and catalog gaps

| Gap | Hits | Symptom | Workaround | Case |
|---|---|---|---|---|
| Table returned by a commit has no vended S3 credentials | iceberg-rust REST client (unity) | The next data write fails: `failed to load signing credential` | `iceberg_playground::commit` reloads the table | `committed_table_can_keep_writing` |
| `TableCreation::format_version` is not sent | iceberg-rust REST client (unity) | Asking for v3 creates v2 without an error | Table property `format-version=3`, as lesson 02 does | `format_version_v3_is_honored` |
| …but that property is rejected by non-REST catalogs | iceberg-rust (memory) | `Table properties should not contain reserved properties` | `TableCreation::format_version` there; neither form works for both, so the suite picks one per backend | `format_version_property_creates_v3` |
| Partition spec without `spec-id` / field `field-id` | UC's Java parser (unity) | `create_table` → 400 `Cannot parse missing int: spec-id`; with auth on, also a 400 NPE on `partitionId()` | `.with_spec_id(0)` plus an `UnboundPartitionField` with `field_id(1000)` | `partition_spec_ids_are_optional` |
| Partitioned writes | the playground (both) | `append_batches` / lesson 03 use the unpartitioned writer, so writes to partitioned tables are rejected (`DataInvalid`) | A partitioning writer (`FanoutWriter`), not in this repo yet | `unpartitioned_writer_rejects_partitioned_tables` |
| `update_namespace` refused client-side | iceberg-rust REST client (unity) | `FeatureUnsupported`, without a request; UC does serve `POST /namespaces/{ns}/properties` | Call it over REST | `namespace_properties_can_be_updated` |
| `register_table` | UC + iceberg-rust (unity) | UC has no register route; iceberg-rust reports its 404 as `NamespaceNotFound` | Unsupported | `tables_can_be_registered` |
| Nested namespaces | UC (unity) | 400: namespaces map 1:1 to UC schemas | Single-level names | `nested_namespaces_are_supported` |
| Renaming into another namespace | UC (unity) | 501 | Rename within a namespace | `tables_can_move_between_namespaces` |
| v3 `time`, `timestamp_ns`, `timestamptz_ns` | UC (unity) | 400 `Iceberg type TIME is not supported by Unity Catalog`; `variant` is accepted but not round-tripped | Other v3 types work | `v3_time_and_nanosecond_types_round_trip` |
| No TLS for the catalog connection | iceberg-rust 0.11 (`iceberg`, `iceberg-catalog-rest`) | Every `https://` catalog URI fails: `invalid URL, scheme is not http`. Their reqwest 0.12 is built without TLS (OpenDAL's S3 client has its own) | Depend on `reqwest` 0.12 with a TLS feature; `rust/Cargo.toml` enables rustls with the OS trust store | — |
| Metadata tables ignore projection and filters | iceberg-datafusion | `SELECT operation, snapshot_id FROM "t$snapshots"` errors; `WHERE` uses the incorrect column | `table.inspect()` (lesson 05) | — |
| Vended credentials are never refreshed | iceberg-rust | Long-lived `Table` handles fail once the vended session expires (after an hour); iceberg-rust ignores the `client.refresh-credentials-endpoint` UC returns | Reload tables | — |

### Unity Catalog server behaviour

| Behaviour | Builds | Effect |
|---|---|---|
| Racing commits get 500 `ServiceFailureException` (a Hibernate optimistic-lock failure, DAO names in the message) instead of 409 | 0.7.0; fixed since the 0.8.0 snapshot (12/12 clean runs) | Concurrent writers fail with "commit state unknown" instead of retrying; the loser is rolled back, so no data is lost. `concurrent_appends_all_succeed` fails on 0.7.0, while `concurrent_appends_lose_no_commits` holds on both |
| A commit with an unknown update action gets 500 `ServiceFailureException` instead of 400 | 0.7.0 through 0.8.0 (a v3-only type on a v2 table also got 500 before 0.8.0, which answers 400) | iceberg-rust reports it as a server fault ("commit state unknown") |
| Storage cleanup handles one task per poll | 0.8.0 (0.7.0 and the 0.8.0 snapshot never picked tasks up) | Purged tables' files do get deleted, but with the default `poll-interval` (one minute) the ~20 tables a test run drops take about 20 minutes to leave RustFS |
| Objects created with auth off have no owner | 0.7.0 (not re-checked on 0.8.0) | After enabling auth nobody, admin included, may write them; catalog grants don't inherit downward |
| With auth on, a request to a route UC does not serve (e.g. `register_table`'s) gets 500 `Couldn't unwrap service.` instead of 404 | 0.8.0 snapshot and 0.8.0, auth on | iceberg-rust reports an unexpected server error; `tables_can_be_registered` accepts either symptom |
| `write.data.path` outside the table's location is accepted | 0.8.0 | The vended session only reaches the table's location, so data writes there fail with S3 `AccessDenied` (before 0.8 this stack vended one unscoped STS credential, and such writes succeeded) |
| With auth on, every request that names a resource that doesn't exist yet logs WARN `Some resource keys have unresolved ids.` | 0.8.0, auth on | Log noise: creates check for the name first, so a test run logs dozens |

Smaller ones: UC rejects table names with spaces, dots, or non-ASCII characters
(the last with a misleading 400). Names are case-sensitive, yet columns that
differ only in case (`Fare`, `fare`) are both accepted, and a case-insensitive
`select("Fare")` picks one without reporting the ambiguity. Dropping a non-empty namespace returns 409,
which iceberg-rust surfaces as `ErrorKind::Unexpected`. A failed commit leaves
its Parquet files behind as orphans, normal for Iceberg, and iceberg-rust 0.11
has no orphan-file cleanup.
