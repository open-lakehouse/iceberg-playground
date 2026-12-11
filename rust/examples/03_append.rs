//! Lesson 03: write Arrow data and commit it as a snapshot.
//!
//!     just rust::lesson 03        (run it a few times: each run is one snapshot)
//!
//! Writing to Iceberg happens in two phases:
//!
//! 1. **Write data files.** iceberg-rust stacks small writers, each adding one
//!    concern:
//!
//!        DataFileWriter            Iceberg bookkeeping: DataFile entries
//!         └─ RollingFileWriter     start a new file at the target size
//!             └─ ParquetWriter     Arrow RecordBatch -> Parquet bytes
//!
//!    The files land in object storage, but no reader can see them yet.
//!
//! 2. **Commit.** A `Transaction` with a `fast_append` action writes a manifest
//!    and manifest list, then asks the catalog to swap the table's metadata
//!    pointer, conditional on the table not having changed since we loaded it
//!    (optimistic concurrency). That swap is the atomic moment: a new snapshot.
//!
//! The Arrow schema must be derived *from the Iceberg schema*: it carries each
//! column's field ID as `PARQUET:field_id` metadata, which is how readers map
//! Parquet columns back to Iceberg fields.
//!
//! On a v3 table the commit also assigns **row IDs** (row lineage): the
//! snapshot claims the next block of IDs, one per new row, starting at the
//! table's `next-row-id`. On the first append after an upgrade from v2, the
//! block also covers every row written before the upgrade. Nothing extra goes
//! into the data files: a row's ID is its data file's first row ID plus its
//! position in the file. Engines that rewrite files (compaction, updates)
//! carry the ID over, so it follows the row rather than the file.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::DataFileFormat;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, ErrorKind};
use iceberg_playground::{BATCH_PROPERTY, Config, connect, hint_on, latest_batch, lesson_table};

const RIDERS: [&str; 5] = ["ada", "grace", "linus", "margaret", "ken"];
const CITIES: [Option<&str>; 5] = [Some("SF"), Some("NYC"), None, Some("SF"), Some("BOS")];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let catalog = connect(&Config::from_env()?).await?;
    let ident = lesson_table();
    let table = hint_on(
        catalog.load_table(&ident).await,
        ErrorKind::TableNotFound,
        "run lesson 02 first: just rust::lesson 02",
    )?;

    // ---- Build a RecordBatch in the table's Arrow schema --------------------
    let arrow_schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    println!("Arrow schema derived from Iceberg (note the field IDs):");
    for f in arrow_schema.fields() {
        println!(
            "  {:<12} {:<28} {:?}",
            f.name(),
            f.data_type().to_string(),
            f.metadata()
        );
    }

    // A different block of ride IDs each run: 100s, 200s, 300s, ... The batch
    // number is recorded on the snapshot itself (see the commit below).
    let batch_no = latest_batch(&table) + 1;
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_micros() as i64;
    let n = RIDERS.len() as i64;

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            (0..n).map(|i| batch_no * 100 + i),
        )),
        Arc::new(StringArray::from_iter_values(RIDERS)),
        Arc::new(StringArray::from(CITIES.to_vec())),
        // The timezone must match the schema exactly ("+00:00" for timestamptz).
        Arc::new(
            TimestampMicrosecondArray::from_iter_values((0..n).map(|i| now_us - i * 60_000_000))
                .with_timezone("+00:00"),
        ),
        Arc::new(Float64Array::from(vec![3.2, 11.0, 0.8, 25.4, 7.7])),
        Arc::new(Float64Array::from(vec![
            Some(12.5),
            Some(31.0),
            None,
            Some(64.25),
            Some(19.9),
        ])),
    ];
    // Building the batch on the table's own Arrow schema matters: the writer
    // matches columns by *position* and does not check `required` fields, but
    // `RecordBatch::try_new` rejects nulls in non-nullable fields and wrong
    // types. (`iceberg_playground::conform_batch` does this for any batch.)
    let batch = RecordBatch::try_new(arrow_schema, columns)?;

    // ---- Phase 1: write Parquet data files ----------------------------------
    // The table's FileIO already holds the S3 credentials UC vended in
    // `loadTable`; the writers never see a key. Writer settings come from table
    // properties (`write.parquet.compression-codec`, `write.target-file-size-bytes`).
    let props = table.metadata().table_properties();
    let parquet = ParquetWriterBuilder::from_table_properties(
        &props,
        table.metadata().current_schema().clone(),
    )?;
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        props.write_target_file_size_bytes()?,
        table.file_io().clone(),
        // `<table location>/data/` unless `write.data.path` overrides it.
        DefaultLocationGenerator::new(table.metadata())?,
        // `<prefix>-<n>.parquet`; a unique prefix keeps concurrent writers apart.
        DefaultFileNameGenerator::new(
            format!("lesson03-{}", uuid::Uuid::now_v7()),
            None,
            DataFileFormat::Parquet,
        ),
    );
    // `build(None)`: no partition key, as the table is unpartitioned.
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    writer.write(batch).await?;
    let data_files = writer.close().await?;

    println!("\nwrote {} data file(s):", data_files.len());
    for f in &data_files {
        println!(
            "  {} ({} rows, {} bytes)",
            f.file_path(),
            f.record_count(),
            f.file_size_in_bytes()
        );
    }

    // ---- Phase 2: commit a snapshot -----------------------------------------
    // Snapshot properties are free-form strings stored in the snapshot summary
    // next to Iceberg's own counters: handy for job IDs, watermarks, batch IDs.
    let tx = Transaction::new(&table);
    let action = tx
        .fast_append()
        .add_data_files(data_files)
        .set_snapshot_properties([(BATCH_PROPERTY.to_string(), batch_no.to_string())].into());
    let tx = action.apply(tx)?;
    // Two iceberg-rust gotchas around `commit`, both handled by
    // `iceberg_playground::commit`:
    // * the table it returns has no vended S3 credentials. Reading its metadata
    //   is fine; reload it before writing more data files.
    // * it re-resolves the table by *name*, so a handle loaded before someone
    //   dropped and recreated the table commits into the new table. This lesson
    //   loads a fresh handle every run, so it is not exposed.
    let table = tx.commit(&catalog).await?;

    let snapshot = table
        .metadata()
        .current_snapshot()
        .expect("a successful append always creates a snapshot");
    println!("\ncommitted snapshot {}", snapshot.snapshot_id());
    let summary = &snapshot.summary().additional_properties;
    for key in [
        BATCH_PROPERTY,
        "added-records",
        "total-records",
        "added-data-files",
        "total-data-files",
    ] {
        println!(
            "  {key:<17} {}",
            summary.get(key).map_or("-", String::as_str)
        );
    }
    // v3 row lineage: the block of row IDs this snapshot assigned. That is one
    // per row it added, plus, on the first append after an upgrade from v2,
    // one per row written before the upgrade.
    match (snapshot.first_row_id(), snapshot.added_rows_count()) {
        (Some(first), Some(assigned)) => {
            println!(
                "  row ids           {first}..{} (next-row-id is now {})",
                first.saturating_add(assigned),
                table.metadata().next_row_id()
            );
            if assigned > n as u64 {
                println!(
                    "                    {} of them for rows written before the upgrade to v3",
                    assigned - n as u64
                );
            }
        }
        _ => println!(
            "  row ids           - (format {:?} has no row lineage)",
            table.metadata().format_version()
        ),
    }
    println!(
        "  metadata.json     {}",
        table.metadata_location().unwrap_or("?")
    );
    Ok(())
}
