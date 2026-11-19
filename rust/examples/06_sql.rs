//! Lesson 06: SQL over the catalog with Apache DataFusion.
//!
//!     just rust::lesson 06        (builds with `--features datafusion`)
//!
//! `iceberg-datafusion` adapts an iceberg-rust `Catalog` into a DataFusion
//! catalog: namespaces become schemas and tables become table providers, so
//! `unity.iceberg_rust.rides` is queryable with plain SQL. Scans go through the
//! same iceberg-rust planning as lesson 04, with projections and filters pushed
//! down. `INSERT INTO` goes through the same write path as lesson 03.
//!
//! Run it twice and ride 9001 appears twice: Iceberg identifier fields (lesson
//! 02) describe a row key for engines that upsert; they are not constraints.
//!
//! Two iceberg-datafusion 0.11 caveats:
//!
//! * The provider lists namespaces and tables once, when it is built, so build
//!   it after the tables you want to query exist.
//! * Its metadata tables (`"rides$snapshots"`, `$manifests`, `$history`) ignore
//!   projections and filters: `SELECT operation, snapshot_id ...` trips an
//!   internal assertion and `WHERE operation = ...` compares the wrong column.
//!   Read metadata tables with `table.inspect()` (lesson 05) instead.

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use iceberg::Catalog;
use iceberg_datafusion::IcebergCatalogProvider;
use iceberg_playground::{
    Config, LESSON_NAMESPACE, LESSON_TABLE, connect, lesson_table, sql_table_name,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    let catalog = Arc::new(connect(&config).await?);
    if !catalog.table_exists(&lesson_table()).await? {
        anyhow::bail!(
            "{} does not exist yet: run lessons 02 and 03 first",
            lesson_table()
        );
    }

    let ctx = SessionContext::new();
    let provider = IcebergCatalogProvider::try_new(catalog).await?;
    // Register under the UC catalog's exact name, including its case.
    ctx.register_catalog(&config.warehouse, Arc::new(provider));

    // Quote each identifier to preserve case, punctuation, and SQL keywords.
    // Embedded double quotes are doubled, e.g. `say "hi"` -> `"say ""hi"""`.
    let table = sql_table_name(&config.warehouse, LESSON_NAMESPACE, LESSON_TABLE);

    let queries = [
        format!(
            "SELECT city, count(*) AS rides, round(sum(fare_usd), 2) AS revenue \
             FROM {table} GROUP BY city ORDER BY revenue DESC NULLS LAST"
        ),
        format!(
            "INSERT INTO {table} VALUES \
             (9001, 'barbara', 'SEA', now(), 4.2, 15.75)"
        ),
        format!("SELECT ride_id, rider, city, fare_usd FROM {table} WHERE ride_id > 9000"),
    ];

    for sql in queries {
        println!("\n> {sql}");
        ctx.sql(&sql).await?.show().await?;
    }
    Ok(())
}
