//! Lesson 04: read a table with scans, projections, and filters.
//!
//!     just rust::lesson 04
//!
//! A scan is planned from *metadata alone*: the current snapshot's manifest
//! list points to manifests, which list data files along with per-column
//! statistics (min/max, null counts). Planning prunes files whose statistics
//! cannot match the filter, so they are never opened. Only then does the scan
//! read Parquet, applying the projection and the remaining filter.
//!
//! Results arrive as a stream of Arrow `RecordBatch`es, ready for Arrow-native
//! tools (DataFusion in lesson 06, Polars, DuckDB, ...).

use arrow_array::RecordBatch;
use arrow_cast::pretty::pretty_format_batches;
use futures::TryStreamExt;
use iceberg::expr::Reference;
use iceberg::spec::Datum;
use iceberg::{Catalog, ErrorKind};
use iceberg_playground::{Config, connect, hint_on, latest_batch, lesson_table};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let catalog = connect(&Config::from_env()?).await?;
    let table = hint_on(
        catalog.load_table(&lesson_table()).await,
        ErrorKind::TableNotFound,
        "run lessons 02 and 03 first",
    )?;
    let batch = latest_batch(&table);
    if batch == 0 {
        anyhow::bail!("no lesson-03 batches in this table yet: just rust::lesson 03");
    }

    // ---- 1. Full scan ---------------------------------------------------------
    let batches: Vec<RecordBatch> = table
        .scan()
        .select_all()
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    println!("full scan: {rows} rows in {} batch(es)", batches.len());
    println!("{}", pretty_format_batches(&batches)?);

    // ---- 2. File pruning: plan without reading data -------------------------
    // Predicates are built from column references and typed `Datum`s, then
    // bound to the schema at `build()`, which rejects unknown columns and type
    // mismatches before any I/O.
    //
    // Each lesson-03 run wrote one file of ride IDs N00..N04, so a filter on
    // the newest block can skip every other file using min/max stats alone.
    let newest_block = batch * 100;
    let pruning = table
        .scan()
        .with_filter(
            Reference::new("ride_id")
                .greater_than_or_equal_to(Datum::long(newest_block))
                .and(Reference::new("ride_id").less_than(Datum::long(newest_block + 100))),
        )
        .build()?;
    let tasks: Vec<_> = pruning.plan_files().await?.try_collect().await?;
    let total_files = table
        .metadata()
        .current_snapshot()
        .and_then(|s| {
            s.summary()
                .additional_properties
                .get("total-data-files")
                .cloned()
        })
        .unwrap_or_else(|| "?".into());
    println!(
        "ride_id in [{newest_block}, {}): plan reads {} of {total_files} data file(s)",
        newest_block + 100,
        tasks.len()
    );
    for task in &tasks {
        println!(
            "  {} ({} rows in file)",
            task.data_file_path(),
            task.record_count().map_or("?".into(), |n| n.to_string())
        );
    }

    // ---- 3. Projection + row filter ---------------------------------------
    // Files whose stats *might* match are read, then the filter is applied to
    // rows. Only the selected columns are decoded from Parquet.
    let filter = Reference::new("fare_usd")
        .greater_than(Datum::double(20.0))
        .and(Reference::new("city").is_not_null());
    let batches: Vec<RecordBatch> = table
        .scan()
        .select(["ride_id", "rider", "city", "fare_usd"])
        .with_filter(filter)
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    println!("\nfare_usd > 20 AND city IS NOT NULL:");
    println!("{}", pretty_format_batches(&batches)?);
    Ok(())
}
