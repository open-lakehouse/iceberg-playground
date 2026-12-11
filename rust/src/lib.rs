//! Shared plumbing for the iceberg-rust lessons in `examples/`.
//!
//! The lessons are where the iceberg-rust APIs are taught; this module only
//! holds what every lesson needs and nobody wants to read twice:
//!
//! * [`Config`]: where the catalog and object store live, read from the
//!   environment and the repo-root `.env` (same file docker compose uses).
//! * [`connect`]: a [`RestCatalog`] pointed at Unity Catalog's Iceberg REST
//!   endpoint, with S3 storage wired in.
//! * [`append_batches`]: lesson 03's write path as one call, plus the checks
//!   iceberg-rust's writer does not make ([`conform_batch`]).
//! * [`commit`]: `Transaction::commit` guarded against stale handles and
//!   followed by a reload (see its docs for the two upstream gaps).
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use iceberg::Catalog;
//!
//! let catalog = iceberg_playground::connect(&iceberg_playground::Config::from_env()?).await?;
//! println!("{:?}", catalog.list_namespaces(None).await?);
//! # Ok(()) }
//! ```

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, ensure};
use arrow_array::RecordBatch;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::{
    S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
};
use iceberg::spec::{DataFileFormat, Schema};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalStorageFactory;

/// Where Unity Catalog serves the Iceberg REST catalog, relative to its base URL.
pub const ICEBERG_REST_PATH: &str = "/api/2.1/unity-catalog/iceberg";

/// Namespace (a UC schema) the lessons create their tables in.
pub const LESSON_NAMESPACE: &str = "iceberg_rust";
/// Table the lessons build up step by step, inside [`LESSON_NAMESPACE`].
pub const LESSON_TABLE: &str = "rides";

/// Snapshot summary property lesson 03 stamps on each append (`1`, `2`, ...).
/// Its batch N holds ride IDs `N*100..N*100+5`.
pub const BATCH_PROPERTY: &str = "playground.batch";

/// The highest batch number lesson 03 has committed to `table` (0 if none).
///
/// Read from snapshot summaries rather than inferred from the snapshot count,
/// so commits from other writers (lesson 06's `INSERT`) don't throw it off.
pub fn latest_batch(table: &Table) -> i64 {
    max_batch(
        table
            .metadata()
            .snapshots()
            .map(|s| &s.summary().additional_properties),
    )
}

/// The largest numeric [`BATCH_PROPERTY`] among snapshot summaries, or 0.
fn max_batch<'a>(summaries: impl Iterator<Item = &'a HashMap<String, String>>) -> i64 {
    summaries
        .filter_map(|props| props.get(BATCH_PROPERTY)?.parse().ok())
        .max()
        .unwrap_or(0)
}

/// The namespace the lessons share.
pub fn lesson_namespace() -> NamespaceIdent {
    NamespaceIdent::new(LESSON_NAMESPACE.to_string())
}

/// The table the lessons share: `iceberg_rust.rides`.
pub fn lesson_table() -> TableIdent {
    TableIdent::new(lesson_namespace(), LESSON_TABLE.to_string())
}

/// Turn an iceberg error of `kind` into one that leads with `hint`, keeping the
/// original as its cause. Errors of any other kind pass through unchanged, so
/// a hint like "run lesson 02 first" never masks a 401 or a stack that is down.
pub fn hint_on<T>(result: iceberg::Result<T>, kind: ErrorKind, hint: &str) -> anyhow::Result<T> {
    result.map_err(|e| {
        if e.kind() == kind {
            anyhow::Error::new(e).context(hint.to_string())
        } else {
            e.into()
        }
    })
}

/// Connection settings for the catalog and the object store behind it.
///
/// Every field has a default that matches `docker-compose.yaml` + `.env.example`
/// (a unit test keeps them in sync), so `just up && cargo run --example
/// 01_connect` works with no setup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Unity Catalog base URL (`UC_URL`, else `http://localhost:$UC_PORT`).
    pub uc_url: String,
    /// Iceberg REST catalog base URI (`ICEBERG_REST_URI`, else `UC_URL` +
    /// [`ICEBERG_REST_PATH`], else `http://localhost:$UC_PORT`).
    pub rest_uri: String,
    /// Iceberg `warehouse`. For Unity Catalog this is a UC *catalog name*, not
    /// a storage path (`UC_ICEBERG_CATALOG`, default `unity`).
    pub warehouse: String,
    /// Bearer token for an auth-enabled UC (`UC_TOKEN`).
    pub token: Option<String>,
    /// Client-side S3 endpoint override (`S3_ENDPOINT_URL`, else local RustFS
    /// on `RUSTFS_API_PORT`). `None` means no override: the endpoint the
    /// catalog vends (an S3-compatible external location's), else AWS S3.
    pub s3_endpoint: Option<String>,
    /// Region for S3 requests when the catalog does not vend one (`S3_REGION`).
    pub s3_region: String,
}

impl Config {
    /// Read settings from the process environment, falling back to the
    /// repo-root `.env` (or the file `PLAYGROUND_ENV_FILE` names, which
    /// `just on <target>` sets). Real environment variables win over the file.
    ///
    /// Fails on a malformed env-file line rather than skipping it, as `just`
    /// and docker compose do; a missing file is fine (defaults apply).
    ///
    /// With `UC_TOKEN_SOURCE=keychain` and no `UC_TOKEN`, the token comes from
    /// the Keychain item `just login` stored for `UC_URL`; a missing one is an
    /// error rather than a silent unauthenticated request.
    pub fn from_env() -> anyhow::Result<Self> {
        let path = dotenv_path(std::env::var("PLAYGROUND_ENV_FILE").ok().as_deref());
        let file = read_dotenv(&path)?;
        let mut config = Self::from_sources(|key| std::env::var(key).ok(), &file);
        config
            .validate()
            .with_context(|| format!("in the environment or {}", path.display()))?;
        let source = std::env::var("UC_TOKEN_SOURCE")
            .ok()
            .or_else(|| file.get("UC_TOKEN_SOURCE").cloned());
        if config.token.is_none() && source.as_deref() == Some("keychain") {
            config.token = Some(keychain_token(&config.uc_url)?);
        }
        Ok(config)
    }

    /// Layer `env` over `file`: a key set in `env` (even to blank) wins.
    fn from_sources(env: impl Fn(&str) -> Option<String>, file: &HashMap<String, String>) -> Self {
        Self::from_lookup(|key| env(key).or_else(|| file.get(key).cloned()))
    }

    /// Build a config from any key lookup (used by [`Config::from_env`] and tests).
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let set = |key: &str| get(key).filter(|v| !v.trim().is_empty());

        let uc_port = set("UC_PORT").unwrap_or_else(|| "8181".into());
        let uc_url = set("UC_URL").unwrap_or_else(|| format!("http://localhost:{uc_port}"));
        let rest_uri = set("ICEBERG_REST_URI")
            .unwrap_or_else(|| format!("{}{ICEBERG_REST_PATH}", uc_url.trim_end_matches('/')));

        // Unset -> the local RustFS. Set but empty -> no override: the endpoint
        // the catalog vends, else real AWS S3.
        let s3_endpoint = match get("S3_ENDPOINT_URL") {
            Some(v) if v.trim().is_empty() => None,
            Some(v) => Some(v),
            None => Some(format!(
                "http://localhost:{}",
                set("RUSTFS_API_PORT").unwrap_or_else(|| "9100".into())
            )),
        };

        Self {
            uc_url: uc_url.trim_end_matches('/').to_string(),
            rest_uri,
            warehouse: set("UC_ICEBERG_CATALOG").unwrap_or_else(|| "unity".into()),
            token: set("UC_TOKEN"),
            s3_endpoint,
            s3_region: set("S3_REGION").unwrap_or_else(|| "us-east-1".into()),
        }
    }

    /// Reject values that would only fail later, and obscurely: an S3 endpoint
    /// override that is not a URL (e.g. a bucket name) sends every data-file
    /// request to a host that does not exist, and the override beats anything
    /// the catalog vends.
    pub fn validate(&self) -> anyhow::Result<()> {
        fn is_http_url(v: &str) -> bool {
            ["http://", "https://"]
                .iter()
                .any(|scheme| v.strip_prefix(scheme).is_some_and(|rest| !rest.is_empty()))
        }
        ensure!(
            is_http_url(&self.uc_url),
            "UC_URL must be an http(s) URL such as https://uc.example.com, got {:?}",
            self.uc_url
        );
        if let Some(endpoint) = &self.s3_endpoint {
            ensure!(
                is_http_url(endpoint),
                "S3_ENDPOINT_URL must be an http(s) URL such as http://localhost:9100, got \
                 {endpoint:?}. It is where the client reaches S3, not a bucket: to use the \
                 endpoint the catalog vends (or AWS S3), set it empty (`S3_ENDPOINT_URL=`); \
                 buckets come from each table's location"
            );
        }
        Ok(())
    }

    /// Properties for [`RestCatalogBuilder::load`].
    ///
    /// Two layers of configuration meet in every table's `FileIO`:
    ///
    /// 1. the per-table `config` Unity Catalog returns from `loadTable` /
    ///    `createTable`: short-lived S3 credentials (`s3.access-key-id`,
    ///    `s3.secret-access-key`, `s3.session-token`) and `client.region`, and
    ///    since 0.8, for S3-compatible storage, the external location's
    ///    `s3.endpoint` and `s3.path-style-access`;
    /// 2. these catalog properties, which iceberg-rust layers *on top*.
    ///
    /// So this never sets S3 credentials: they would shadow the vended ones.
    /// It only sets where the client reaches S3. The bundled stack vends
    /// RustFS's in-network endpoint (`http://rustfs:9000`), which the host
    /// cannot resolve, so `S3_ENDPOINT_URL` replaces it.
    pub fn catalog_props(&self) -> HashMap<String, String> {
        let mut props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), self.rest_uri.clone()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                self.warehouse.clone(),
            ),
            (S3_REGION.to_string(), self.s3_region.clone()),
            // Use only what the catalog vends; never fall back to ~/.aws or
            // instance metadata, which would hide a broken credential vend.
            (S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string()),
            (S3_DISABLE_EC2_METADATA.to_string(), "true".to_string()),
        ]);
        if let Some(token) = &self.token {
            props.insert("token".to_string(), token.clone());
        }
        if let Some(endpoint) = &self.s3_endpoint {
            props.insert(S3_ENDPOINT.to_string(), endpoint.clone());
            // `localhost:9100/<bucket>`: virtual-hosted `<bucket>.localhost`
            // does not resolve.
            props.insert(S3_PATH_STYLE_ACCESS.to_string(), "true".to_string());
        }
        props
    }
}

/// The env file to fall back on: `name` (relative to the repo root, or
/// absolute), else the repo-root `.env`. Independent of the cwd.
fn dotenv_path(name: Option<&str>) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    match name.map(str::trim).filter(|n| !n.is_empty()) {
        Some(name) => root.join(name), // `join` keeps an absolute `name` as is
        None => root.join(".env"),
    }
}

/// The UC token `just login` stored for `uc_url`, via the same script, so the
/// Keychain naming lives in one place (scripts/uc-login.py).
fn keychain_token(uc_url: &str) -> anyhow::Result<String> {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../scripts/uc-login.py");
    let out = std::process::Command::new("python3")
        .arg("-I")
        .arg(&script)
        .args(["token", "--uc-url", uc_url])
        .stdin(std::process::Stdio::null())
        .output()
        .with_context(|| format!("running {}", script.display()))?;
    ensure!(
        out.status.success() && !out.stdout.is_empty(),
        "UC_TOKEN_SOURCE=keychain but no token for {uc_url}: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8(out.stdout)?.trim().to_string())
}

/// `KEY=value` pairs from `path`, without touching the process environment
/// (mutating it is unsound once threads exist, e.g. in tests).
fn read_dotenv(path: &Path) -> anyhow::Result<HashMap<String, String>> {
    match dotenvy::from_path_iter(path) {
        Ok(lines) => lines
            .collect::<Result<_, _>>()
            .with_context(|| format!("malformed line in {}", path.display())),
        Err(e) if e.not_found() => Ok(HashMap::new()),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// Connect to the Iceberg REST catalog described by `config`.
///
/// Since iceberg 0.11 the core crate ships no object-store backends, so the
/// catalog must be given a [`StorageFactory`](iceberg::io::StorageFactory);
/// OpenDAL's S3 one handles every `s3://` table UC hands out.
///
/// Connecting is lazy: the `GET /v1/config` handshake happens on the first call.
pub async fn connect(config: &Config) -> iceberg::Result<RestCatalog> {
    RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load(config.warehouse.clone(), config.catalog_props())
        .await
}

/// Rebuild `batch` on the Arrow form of `schema`, rejecting what iceberg-rust
/// 0.11's writer would otherwise write without complaint:
///
/// * **columns out of order.** The writer matches columns by *position*, so
///   two same-typed columns given in the wrong order silently swap values.
///   Names must match the schema, in order.
/// * **nulls in `required` columns.** The writer does not check nullability; a
///   null `long` reads back as `0`, a null `string` as `""`. Arrow's own check
///   rejects them once the batch carries the table's (non-nullable) fields.
/// * **type mismatches**, including timezones and nested field metadata.
///
/// It does not check nulls *inside* nested values (a required struct child),
/// which Arrow validates only at the top level.
///
/// On success the batch carries the table's field IDs, whatever metadata it
/// had before.
pub fn conform_batch(schema: &Schema, batch: RecordBatch) -> anyhow::Result<RecordBatch> {
    let expected = Arc::new(schema_to_arrow_schema(schema)?);
    let names = |s: &arrow_schema::Schema| -> Vec<String> {
        s.fields().iter().map(|f| f.name().clone()).collect()
    };
    let (want, got) = (names(&expected), names(&batch.schema()));
    ensure!(
        want == got,
        "batch columns {got:?} must match the table's columns {want:?}, in order \
         (iceberg-rust writes columns by position)"
    );
    RecordBatch::try_new(expected, batch.columns().to_vec())
        .context("batch does not fit the table schema")
}

/// Write `batches` to new Parquet data files and commit them as one snapshot.
///
/// The step-by-step version, with commentary, is `examples/03_append.rs`; this
/// adds [`conform_batch`] on every batch and does not stamp [`BATCH_PROPERTY`].
/// Writer settings come from the table's properties
/// (`write.parquet.compression-codec`, `write.target-file-size-bytes`, ...).
///
/// Unpartitioned tables only: writes to a partitioned table are rejected.
/// Zero rows in total is a no-op: no files, no commit, `table` returned as is.
pub async fn append_batches(
    catalog: &dyn Catalog,
    table: &Table,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> anyhow::Result<Table> {
    let schema = table.metadata().current_schema();
    let batches: Vec<RecordBatch> = batches
        .into_iter()
        .filter(|b| b.num_rows() > 0)
        .map(|b| conform_batch(schema, b))
        .collect::<anyhow::Result<_>>()?;
    if batches.is_empty() {
        return Ok(table.clone());
    }

    let props = table.metadata().table_properties();
    let parquet = ParquetWriterBuilder::from_table_properties(&props, schema.clone())?;
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        props.write_target_file_size_bytes()?,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(
            format!("rust-{}", uuid::Uuid::now_v7()),
            None,
            DataFileFormat::Parquet,
        ),
    );
    // `None`: no partition key, so this only suits unpartitioned tables.
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    for batch in batches {
        writer.write(batch).await?;
    }
    let data_files = writer.close().await?;

    let tx = Transaction::new(table);
    let tx = tx.fast_append().add_data_files(data_files).apply(tx)?;
    commit(tx, table, catalog).await
}

/// Commit `tx` (built from `base`) and return a table that is safe to keep
/// writing with. Prefer this over [`Transaction::commit`]; it covers two
/// iceberg-rust 0.11 gaps:
///
/// * **Stale handles commit into a recreated table.** `Transaction::commit`
///   reloads the table by *name* and rebuilds its `assert-table-uuid`
///   requirement from the reloaded copy, so if `base`'s table was dropped and
///   recreated, the commit lands in the new table, pointing at data files under
///   the dropped table's location (which UC's storage cleanup will delete).
///   This checks the UUID first. The check is not atomic; a recreate racing
///   the commit is caught afterwards and reported as an error.
/// * **The committed table has no vended credentials.** The REST catalog builds
///   it without the per-table `config` from `loadTable`, so writing more data
///   files with it fails ("failed to load signing credential"). Reloading gets
///   a fresh vend. The reload is by name too, so its UUID is checked as well:
///   a recreate after the commit but before the reload is an error, not a
///   handle to an unrelated table.
///
/// Every check is a separate request, so none of this is atomic: a drop and
/// recreate can still slip in after the final reload. What it guarantees is
/// that the table returned is the one `base` was loaded from, or an error.
pub async fn commit(tx: Transaction, base: &Table, catalog: &dyn Catalog) -> anyhow::Result<Table> {
    let ident = base.identifier();
    let expected = base.metadata().uuid();
    let current = catalog.load_table(ident).await?.metadata().uuid();
    ensure!(
        current == expected,
        "{ident} was dropped and recreated since this handle was loaded \
         (table uuid {expected} is now {current}); reload it and rewrite the data"
    );
    let committed = tx.commit(catalog).await?;
    ensure!(
        committed.metadata().uuid() == expected,
        "{ident} was recreated during the commit, which landed in the new table \
         (uuid {}) with data files under the old table's location",
        committed.metadata().uuid()
    );
    let reloaded = catalog.load_table(ident).await?;
    ensure!(
        reloaded.metadata().uuid() == expected,
        "{ident} was dropped and recreated right after the commit, which landed in \
         the dropped table (uuid {expected}, now {}); reload it and rewrite the data",
        reloaded.metadata().uuid()
    );
    Ok(reloaded)
}

/// A fully qualified SQL table name, preserving each identifier exactly.
/// Quote the catalog, namespace, and table separately, not the joined path.
pub fn sql_table_name(catalog: &str, namespace: &str, table: &str) -> String {
    [catalog, namespace, table].map(sql_ident).join(".")
}

/// Quote one SQL identifier, doubling embedded double quotes.
/// This preserves case and handles spaces, punctuation, and SQL keywords.
pub fn sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use iceberg::spec::{NestedField, PrimitiveType, Type};

    use super::*;

    fn config(pairs: &[(&str, &str)]) -> Config {
        let map = map(pairs);
        Config::from_lookup(|k| map.get(k).cloned())
    }

    fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn defaults_match_the_compose_stack() {
        let c = config(&[]);
        assert_eq!(
            c.rest_uri,
            "http://localhost:8181/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(c.warehouse, "unity");
        assert_eq!(c.token, None);
        assert_eq!(c.s3_endpoint.as_deref(), Some("http://localhost:9100"));
        assert_eq!(c.s3_region, "us-east-1");
    }

    /// The same defaults live in `.env.example`, docker-compose.yaml and the
    /// shell in the Justfile and bootstrap.sh (`${KEY:-default}`), the
    /// Justfile's variables (`if env("KEY", "") == "" { "default" }`), and
    /// [`Config::from_lookup`]. Fail when any of them drifts.
    #[test]
    fn defaults_agree_across_env_example_compose_justfile_and_rust() {
        let example: HashMap<String, String> =
            dotenvy::from_read_iter(include_str!("../../.env.example").as_bytes())
                .collect::<Result<_, _>>()
                .expect(".env.example parses");

        // Rust: the example's values must produce exactly the built-in defaults.
        let from_example = Config::from_lookup(|k| {
            [
                "UC_PORT",
                "RUSTFS_API_PORT",
                "UC_ICEBERG_CATALOG",
                "S3_REGION",
            ]
            .contains(&k)
            .then(|| example[k].clone())
        });
        assert_eq!(from_example, config(&[]), ".env.example vs Config defaults");

        let mut checked = 0;
        const COMPOSE: &str = include_str!("../../docker-compose.yaml");
        const JUSTFILE: &str = include_str!("../../Justfile");
        const BOOTSTRAP: &str = include_str!("../../etc/rustfs/bootstrap.sh");
        for (file, text, open, mid, close) in [
            ("docker-compose.yaml", COMPOSE, "${", ":-", "}"),
            ("etc/rustfs/bootstrap.sh", BOOTSTRAP, "${", ":-", "}"),
            ("Justfile (shell)", JUSTFILE, "${", ":-", "}"),
            (
                "Justfile",
                JUSTFILE,
                "if env(\"",
                "\", \"\") == \"\" { \"",
                "\"",
            ),
        ] {
            for chunk in text.split(open).skip(1) {
                let Some((key, rest)) = chunk.split_once(mid) else {
                    continue;
                };
                let Some((default, _)) = rest.split_once(close) else {
                    continue;
                };
                if let Some(expected) = example.get(key) {
                    assert_eq!(default, expected, "{file}: default for {key}");
                    checked += 1;
                }
            }
        }
        assert!(
            checked >= 10,
            "parsed only {checked} defaults; did the syntax change?"
        );
    }

    /// The remote template must parse (just and compose refuse a bad line) and
    /// describe a remote target: Keychain tokens, real S3, no local defaults.
    #[test]
    fn env_ecs_example_is_a_valid_remote_target() {
        let example: HashMap<String, String> =
            dotenvy::from_read_iter(include_str!("../../.env.ecs.example").as_bytes())
                .collect::<Result<_, _>>()
                .expect(".env.ecs.example parses");
        assert_eq!(example["PLAYGROUND_TARGET"], "ecs");
        assert_eq!(example["UC_TOKEN_SOURCE"], "keychain");
        let c = Config::from_lookup(|k| example.get(k).cloned());
        assert!(c.uc_url.starts_with("https://"), "{}", c.uc_url);
        assert_eq!(
            c.s3_endpoint, None,
            "S3_ENDPOINT_URL= must mean no override (the vended endpoint, else AWS S3)"
        );
        assert_eq!(c.token, None, "no token in the template");
    }

    #[test]
    fn env_wins_over_dotenv_file_and_file_fills_gaps() {
        let file = map(&[("UC_PORT", "1111"), ("UC_ICEBERG_CATALOG", "from_file")]);
        let env = map(&[("UC_PORT", "2222")]);
        let c = Config::from_sources(|k| env.get(k).cloned(), &file);
        assert_eq!(
            c.rest_uri,
            "http://localhost:2222/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(c.warehouse, "from_file");
    }

    #[test]
    fn env_file_name_is_relative_to_the_repo_root() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        assert_eq!(dotenv_path(Some(".env.ecs")), root.join(".env.ecs"));
        assert_eq!(dotenv_path(Some(" ")), root.join(".env"));
        assert_eq!(dotenv_path(Some("/etc/x.env")), PathBuf::from("/etc/x.env"));
    }

    #[test]
    fn dotenv_path_is_the_repo_root() {
        let path = dotenv_path(None);
        assert!(
            path.with_file_name(".env.example").exists(),
            "{} is not next to .env.example",
            path.display()
        );
    }

    #[test]
    fn malformed_dotenv_lines_fail_loudly() {
        let dir = std::env::temp_dir().join(format!("pg-dotenv-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(".env");
        std::fs::write(&path, "UC_PORT 8282\n").unwrap();
        let err = read_dotenv(&path).expect_err("a line without '=' must not be skipped");
        assert!(err.to_string().contains("malformed line"), "{err:#}");
        assert!(read_dotenv(&dir.join("missing.env")).unwrap().is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn ports_flow_into_derived_endpoints() {
        let c = config(&[("UC_PORT", "18080"), ("RUSTFS_API_PORT", "19000")]);
        assert_eq!(
            c.rest_uri,
            "http://localhost:18080/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(c.s3_endpoint.as_deref(), Some("http://localhost:19000"));
    }

    #[test]
    fn explicit_urls_win_over_ports() {
        let c = config(&[
            ("UC_PORT", "1"),
            ("UC_URL", "https://uc.example.com/"),
            ("S3_ENDPOINT_URL", "https://s3.example.com"),
        ]);
        assert_eq!(
            c.rest_uri,
            "https://uc.example.com/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(c.s3_endpoint.as_deref(), Some("https://s3.example.com"));

        let c = config(&[("ICEBERG_REST_URI", "http://irc:8181/catalog")]);
        assert_eq!(c.rest_uri, "http://irc:8181/catalog");
    }

    #[test]
    fn empty_s3_endpoint_means_real_aws() {
        let c = config(&[("S3_ENDPOINT_URL", "")]);
        assert_eq!(c.s3_endpoint, None);
        let props = c.catalog_props();
        assert!(!props.contains_key(S3_ENDPOINT));
        assert!(!props.contains_key(S3_PATH_STYLE_ACCESS));
    }

    #[test]
    fn validate_rejects_settings_that_are_not_urls() {
        assert!(config(&[]).validate().is_ok(), "defaults must validate");
        assert!(config(&[("S3_ENDPOINT_URL", "")]).validate().is_ok());
        assert!(
            config(&[("S3_ENDPOINT_URL", "https://s3.us-west-2.amazonaws.com")])
                .validate()
                .is_ok()
        );
        // A bucket name where the endpoint goes: every S3 request would go to
        // a host named after the bucket.
        let err = config(&[("S3_ENDPOINT_URL", "my-bucket-us-west-2")])
            .validate()
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a bucket"), "{err}");
        assert!(
            config(&[("S3_ENDPOINT_URL", "http://")])
                .validate()
                .is_err()
        );
        assert!(config(&[("UC_URL", "uc.example.com")]).validate().is_err());
    }

    #[test]
    fn catalog_props_never_carry_s3_credentials() {
        let props = config(&[("UC_TOKEN", "t0k3n")]).catalog_props();
        assert_eq!(
            props["uri"],
            "http://localhost:8181/api/2.1/unity-catalog/iceberg"
        );
        assert_eq!(props["warehouse"], "unity");
        assert_eq!(props["token"], "t0k3n");
        assert_eq!(props[S3_ENDPOINT], "http://localhost:9100");
        assert_eq!(props[S3_PATH_STYLE_ACCESS], "true");
        assert!(
            props
                .keys()
                .all(|k| !k.contains("access-key") && !k.contains("secret"))
        );
    }

    #[test]
    fn blank_values_fall_back_to_defaults() {
        let c = config(&[("UC_TOKEN", " "), ("UC_ICEBERG_CATALOG", "")]);
        assert_eq!(c.token, None);
        assert_eq!(c.warehouse, "unity");
    }

    #[test]
    fn max_batch_picks_the_highest_numeric_stamp() {
        let snaps = [
            map(&[(BATCH_PROPERTY, "2")]),
            map(&[(BATCH_PROPERTY, "10")]),
            map(&[(BATCH_PROPERTY, "x")]),
            map(&[("other", "99")]),
        ];
        assert_eq!(max_batch(snaps.iter()), 10);
        assert_eq!(max_batch(snaps[3..].iter()), 0);
        assert_eq!(max_batch([].iter()), 0);
    }

    /// id: required long, name: required string, city: optional string.
    fn people_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "city", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    /// A batch with plain Arrow fields (no field IDs), all nullable.
    fn plain_batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(cols).unwrap()
    }

    fn ids(v: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from(v))
    }

    fn strs(v: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(v))
    }

    #[test]
    fn conform_batch_adopts_the_table_schema_and_field_ids() {
        let batch = plain_batch(vec![
            ("id", ids(vec![Some(1)])),
            ("name", strs(vec![Some("ada")])),
            ("city", strs(vec![None])),
        ]);
        let out = conform_batch(&people_schema(), batch).unwrap();
        let id_field = out.schema().field(0).clone();
        assert!(!id_field.is_nullable());
        assert_eq!(id_field.metadata()["PARQUET:field_id"], "1");
    }

    #[test]
    fn conform_batch_rejects_nulls_in_required_columns() {
        let batch = plain_batch(vec![
            ("id", ids(vec![Some(1), None])),
            ("name", strs(vec![Some("ada"), Some("bob")])),
            ("city", strs(vec![None, None])),
        ]);
        let err = conform_batch(&people_schema(), batch).unwrap_err();
        assert!(format!("{err:#}").contains("non-nullable"), "{err:#}");
    }

    #[test]
    fn conform_batch_rejects_reordered_columns_of_the_same_type() {
        let batch = plain_batch(vec![
            ("id", ids(vec![Some(1)])),
            ("city", strs(vec![Some("LON")])),
            ("name", strs(vec![Some("bob")])),
        ]);
        let err = conform_batch(&people_schema(), batch).unwrap_err();
        assert!(err.to_string().contains("in order"), "{err:#}");
    }

    #[test]
    fn conform_batch_rejects_missing_extra_and_mistyped_columns() {
        let missing = plain_batch(vec![
            ("id", ids(vec![Some(1)])),
            ("name", strs(vec![Some("a")])),
        ]);
        assert!(conform_batch(&people_schema(), missing).is_err());

        let mistyped = plain_batch(vec![
            ("id", strs(vec![Some("1")])),
            ("name", strs(vec![Some("a")])),
            ("city", strs(vec![None])),
        ]);
        let err = conform_batch(&people_schema(), mistyped).unwrap_err();
        assert!(
            format!("{err:#}").contains("column types must match"),
            "{err:#}"
        );
    }

    #[test]
    fn hint_on_only_decorates_the_matching_kind() {
        let not_found: iceberg::Result<()> = Err(iceberg::Error::new(
            ErrorKind::TableNotFound,
            "no such table",
        ));
        let err = hint_on(not_found, ErrorKind::TableNotFound, "run lesson 02").unwrap_err();
        assert_eq!(err.to_string(), "run lesson 02");
        assert!(
            format!("{err:#}").contains("no such table"),
            "cause is kept"
        );

        let other: iceberg::Result<()> = Err(iceberg::Error::new(ErrorKind::Unexpected, "401"));
        let err = hint_on(other, ErrorKind::TableNotFound, "run lesson 02").unwrap_err();
        assert!(!err.to_string().contains("lesson"));
    }

    #[test]
    fn sql_identifiers_preserve_names_and_escape_quotes() {
        assert_eq!(
            sql_table_name("unity", LESSON_NAMESPACE, LESSON_TABLE),
            r#""unity"."iceberg_rust"."rides""#
        );
        assert_eq!(
            sql_table_name("Sales-EU", "Mixed Case", r#"say "hi""#),
            r#""Sales-EU"."Mixed Case"."say ""hi""""#
        );
        assert_eq!(sql_ident("table"), r#""table""#);
        assert_eq!(sql_ident("2024_archive"), r#""2024_archive""#);
        assert_eq!(sql_ident("_tmp2"), r#""_tmp2""#);
    }

    /// Lesson 06 registers the configured warehouse under its exact name, then
    /// formats it into SQL. DataFusion must resolve whatever UC catalog name
    /// `UC_ICEBERG_CATALOG` holds, on an in-memory catalog (no stack needed).
    #[cfg(feature = "datafusion")]
    mod sql {
        use std::sync::Arc;

        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        use datafusion::prelude::SessionContext;
        use iceberg::TableCreation;
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::spec::FormatVersion;
        use iceberg_datafusion::IcebergCatalogProvider;

        use super::*;

        async fn count(ctx: &SessionContext, sql: &str) -> anyhow::Result<i64> {
            let batches = ctx.sql(sql).await?.collect().await?;
            Ok(batches[0].column(0).as_primitive::<Int64Type>().value(0))
        }

        /// An in-memory catalog holding an empty `iceberg_rust.rides` (one
        /// `ride_id` column), as a DataFusion catalog.
        async fn rides_provider() -> anyhow::Result<Arc<IcebergCatalogProvider>> {
            let catalog = MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "memory://warehouse".to_string(),
                    )]),
                )
                .await?;
            catalog
                .create_namespace(&lesson_namespace(), HashMap::new())
                .await?;
            let schema = Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "ride_id", Type::Primitive(PrimitiveType::Long))
                        .into(),
                ])
                .build()?;
            // v3, like the lesson table. The in-memory catalog reads
            // `format_version` (and rejects the `format-version` property).
            let creation = TableCreation::builder()
                .name(LESSON_TABLE.to_string())
                .schema(schema)
                .format_version(FormatVersion::V3)
                .build();
            catalog.create_table(&lesson_namespace(), creation).await?;
            Ok(Arc::new(
                IcebergCatalogProvider::try_new(Arc::new(catalog)).await?,
            ))
        }

        #[tokio::test]
        async fn awkward_warehouse_names_resolve_in_sql() -> anyhow::Result<()> {
            let provider = rides_provider().await?;
            let names = [
                "unity",
                "Unity",
                "sales-eu",
                "Sales EU",
                r#"say "hi""#,
                "2024_archive",
                "select",
                "from",
                "table",
                "values",
                "default",
                "user",
                "café",
            ];
            for (inserted, name) in (1..).zip(names) {
                let ctx = SessionContext::new();
                ctx.register_catalog(name, provider.clone());
                let table = sql_table_name(name, LESSON_NAMESPACE, LESSON_TABLE);
                ctx.sql(&format!("INSERT INTO {table} VALUES ({inserted})"))
                    .await?
                    .collect()
                    .await
                    .map_err(|e| anyhow::anyhow!("{name:?} as {table}: {e}"))?;
                let rows = count(&ctx, &format!("SELECT count(*) FROM {table}")).await?;
                assert_eq!(rows, inserted, "{name:?} as {table}");
            }
            Ok(())
        }

        /// The bug quoting fixes: written bare, these names don't resolve.
        #[tokio::test]
        async fn bare_names_do_not_resolve() -> anyhow::Result<()> {
            let provider = rides_provider().await?;
            for name in [
                "Unity",
                "sales-eu",
                "Sales EU",
                r#"say "hi""#,
                "2024_archive",
                "table",
            ] {
                let ctx = SessionContext::new();
                ctx.register_catalog(name, provider.clone());
                let quoted = sql_table_name(name, LESSON_NAMESPACE, LESSON_TABLE);
                count(&ctx, &format!("SELECT count(*) FROM {quoted}")).await?;
                let bare = format!("SELECT count(*) FROM {name}.{LESSON_NAMESPACE}.{LESSON_TABLE}");
                assert!(count(&ctx, &bare).await.is_err(), "{bare} resolved");
            }
            Ok(())
        }
    }
}
