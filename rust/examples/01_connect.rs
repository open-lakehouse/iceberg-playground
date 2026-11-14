//! Lesson 01: connect to an Iceberg REST catalog.
//!
//!     just rust::lesson 01        (or: cargo run --example 01_connect)
//!
//! iceberg-rust reaches every catalog through one trait, `iceberg::Catalog`
//! (REST, Glue, SQL, Hive Metastore, in-memory, ...). Here the implementation
//! is `RestCatalog`, pointed at Unity Catalog's Iceberg REST endpoint.
//!
//! Two UC-specific details:
//!
//! * The REST `warehouse` is a UC *catalog name* (`unity`), not a storage path.
//!   The `GET /v1/config?warehouse=unity` handshake answers with
//!   `prefix=catalogs/unity`, scoping every later request to that UC catalog.
//! * Iceberg namespaces are UC *schemas*, and Iceberg tables are UC tables
//!   with `data_source_format = ICEBERG`. `just ls unity` shows the same
//!   objects through UC's own REST API.

use anyhow::Context;
use iceberg::Catalog;
use iceberg_playground::{Config, connect};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    println!("Iceberg REST catalog : {}", config.rest_uri);
    println!("warehouse (UC catalog): {}", config.warehouse);
    println!(
        "S3 endpoint           : {}",
        config.s3_endpoint.as_deref().unwrap_or("(AWS default)")
    );

    // Building the catalog does no I/O; the config handshake runs lazily on
    // the first call below.
    let catalog = connect(&config).await?;

    let namespaces = catalog.list_namespaces(None).await.with_context(|| {
        format!(
            "listing namespaces in warehouse `{}`. Is Unity Catalog reachable at {} (`just up` \
             starts the local stack)? With auth enabled, is there a token (UC_TOKEN, or `just \
             login` with UC_TOKEN_SOURCE=keychain)?",
            config.warehouse, config.uc_url
        )
    })?;

    println!("\n{} namespace(s):", namespaces.len());
    for ns in &namespaces {
        let tables = catalog.list_tables(ns).await?;
        println!("  {}", ns.join("."));
        for t in tables {
            println!("    └─ {}", t.name());
        }
    }
    if namespaces.is_empty() {
        println!("  (none yet. Lesson 02 creates one.)");
    }
    Ok(())
}
