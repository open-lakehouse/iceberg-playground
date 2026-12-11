//! Lesson 05: snapshots, metadata tables, and time travel.
//!
//!     just rust::lesson 05        (run lesson 03 two or more times first)
//!
//! Every commit produces an immutable snapshot, and the table's metadata keeps
//! the list. Readers pin one snapshot for the whole scan, which gives snapshot
//! isolation for free, and any retained snapshot can be read again later:
//! time travel. Snapshots stay readable until `expire_snapshots` removes them.
//!
//! Iceberg also exposes its own metadata as tables (`snapshots`, `manifests`,
//! `history`), the same ones Spark shows as `rides.snapshots`. iceberg-rust
//! returns them as Arrow batches via `table.inspect()`.

use arrow_array::RecordBatch;
use arrow_cast::pretty::pretty_format_batches;
use futures::TryStreamExt;
use iceberg::{Catalog, ErrorKind};
use iceberg_playground::{Config, connect, hint_on, lesson_table};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let catalog = connect(&Config::from_env()?).await?;
    let table = hint_on(
        catalog.load_table(&lesson_table()).await,
        ErrorKind::TableNotFound,
        "run lessons 02 and 03 first",
    )?;
    let md = table.metadata();

    // ---- 1. Snapshots straight from the metadata ------------------------------
    let mut snapshots: Vec<_> = md.snapshots().collect();
    snapshots.sort_by_key(|s| s.sequence_number());
    println!(
        "{} snapshot(s), current = {:?}",
        snapshots.len(),
        md.current_snapshot_id()
    );
    for s in &snapshots {
        // v3 row lineage: the block of row IDs each snapshot assigned.
        let row_ids = match (s.first_row_id(), s.added_rows_count()) {
            (Some(first), Some(added)) => format!("{first}..{}", first.saturating_add(added)),
            _ => "-".into(),
        };
        println!(
            "  seq {:>2}  id {:<20} parent {:<20} {:<8} total-records={:<3} row-ids={row_ids}",
            s.sequence_number(),
            s.snapshot_id(),
            s.parent_snapshot_id().map_or("-".into(), |p| p.to_string()),
            s.summary().operation.as_str(),
            s.summary()
                .additional_properties
                .get("total-records")
                .map_or("?", String::as_str),
        );
    }

    // ---- 2. The same, as an Iceberg metadata table -----------------------------
    let snapshots_table: Vec<RecordBatch> = table
        .inspect()
        .snapshots()
        .scan()
        .await?
        .try_collect()
        .await?;
    let projected: Vec<RecordBatch> = snapshots_table
        .iter()
        .map(|b| {
            let schema = b.schema();
            let cols = ["committed_at", "snapshot_id", "parent_id", "operation"]
                .map(|name| schema.index_of(name));
            b.project(&cols.into_iter().collect::<Result<Vec<_>, _>>()?)
        })
        .collect::<Result<_, arrow_schema::ArrowError>>()?;
    println!(
        "\ninspect().snapshots():\n{}",
        pretty_format_batches(&projected)?
    );

    // ---- 3. Time travel: read the table as of its first snapshot ------------
    let Some(first) = snapshots.first() else {
        println!("\nNo snapshots yet; run lesson 03 to append some data.");
        return Ok(());
    };
    let count_rows =
        |batches: Vec<RecordBatch>| -> usize { batches.iter().map(RecordBatch::num_rows).sum() };

    let then = table
        .scan()
        .snapshot_id(first.snapshot_id())
        .select(["ride_id"])
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    let now = table
        .scan()
        .select(["ride_id"])
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;

    println!(
        "\nrows as of snapshot {} (first): {}",
        first.snapshot_id(),
        count_rows(then)
    );
    println!("rows as of current snapshot      : {}", count_rows(now));
    Ok(())
}
