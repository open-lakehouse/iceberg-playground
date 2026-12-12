//! The cases. Each asserts the correct behaviour; `all()` records what each
//! backend is expected to do with it.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, Time64MicrosecondArray,
    TimestampNanosecondArray,
};
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::{
    Datum, FormatVersion, Literal, NestedField, PrimitiveType, Schema, TableProperties, Transform,
    Type, UnboundPartitionField, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use iceberg_playground::{Config, append_batches, commit, connect};

use crate::case;
use crate::harness::Expect::{NotApplicable, Works};
use crate::harness::{Backend, Case, Ctx, gap};

const SNAPSHOT_SCHEMA: &str = "iceberg-rust scans project with the snapshot's schema, not the \
                               table's current one";

pub fn all() -> Vec<Case> {
    vec![
        // ---- Catalog basics ----
        case!(lists_namespaces, memory: Works, unity: Works),
        case!(unknown_warehouse_is_a_404, memory: NotApplicable, unity: Works),
        case!(vended_credentials_reach_file_io, memory: NotApplicable, unity: Works),
        case!(drop_table_removes_it, memory: Works, unity: Works),
        case!(namespace_properties_can_be_updated,
            memory: Works,
            unity: gap("iceberg-rust's REST update_namespace returns FeatureUnsupported without a request", &["Updating namespace not supported"])),
        case!(nested_namespaces_are_supported,
            memory: Works,
            unity: gap("UC maps namespaces 1:1 to schemas and rejects nesting (400)", &["Nested namespaces are not supported"])),
        case!(tables_can_move_between_namespaces,
            memory: Works,
            unity: gap("UC rejects a rename into another namespace (501)", &["Renaming a table into another namespace is not supported"])),
        case!(tables_can_be_registered,
            memory: Works,
            unity: gap("UC has no register route: a 404 that iceberg-rust reports as NamespaceNotFound, or with auth on a 500 (\"Couldn't unwrap service.\")",
                &["NamespaceNotFound", "Couldn't unwrap service."])),
        // ---- Writes and reads ----
        case!(append_scan_filter_and_time_travel, memory: Works, unity: Works),
        case!(invalid_batches_are_rejected_before_anything_is_committed, memory: Works, unity: Works),
        case!(writer_properties_come_from_the_table, memory: Works, unity: Works),
        case!(schema_evolution_adds_a_column, memory: Works, unity: Works),
        case!(readded_column_reads_as_null, memory: gap(SNAPSHOT_SCHEMA, &["dropped column's values came back"]), unity: gap(SNAPSHOT_SCHEMA, &["dropped column's values came back"])),
        case!(v3_initial_default_column_is_filterable,
            memory: gap("iceberg-rust prunes files by the column's missing stats, ignoring its initial-default", &["region = 'unknown' returned []"]),
            unity: gap("iceberg-rust prunes files by the column's missing stats, ignoring its initial-default", &["region = 'unknown' returned []"])),
        case!(nan_comparisons_are_consistent,
            memory: gap("iceberg-rust's row filter treats NaN > x as true; file pruning does not", &["fare > 100 OR id > 3 returned [1, 4]"]),
            unity: gap("iceberg-rust's row filter treats NaN > x as true; file pruning does not", &["fare > 100 OR id > 3 returned [1, 4]"])),
        case!(v3_time_and_nanosecond_types_round_trip,
            memory: Works,
            unity: gap("UC rejects time, timestamp_ns and timestamptz_ns columns (400)", &["is not supported by Unity Catalog"])),
        // ---- Commits ----
        case!(committed_table_can_keep_writing,
            memory: Works,
            unity: gap("iceberg-rust's REST update_table builds the table without the vended credentials", &["failed to load signing credential"])),
        case!(transaction_commit_rejects_a_stale_handle,
            memory: gap("Transaction::commit rebuilds assert-table-uuid from a reload by name", &["landed in the recreated table"]),
            unity: gap("Transaction::commit rebuilds assert-table-uuid from a reload by name", &["landed in the recreated table"])),
        case!(playground_commit_rejects_a_stale_handle, memory: Works, unity: Works),
        case!(playground_commit_rejects_a_recreate_before_its_reload, memory: Works, unity: Works),
        case!(concurrent_appends_lose_no_commits, memory: Works, unity: Works),
        case!(concurrent_appends_all_succeed, memory: Works, unity: Works),
        case!(concurrent_appends_get_distinct_row_ids, memory: Works, unity: Works),
        // ---- Table creation ----
        case!(format_version_v3_is_honored,
            memory: Works,
            unity: gap("iceberg-rust's REST CreateTableRequest has no format-version field", &["got V2"])),
        case!(v2_tables_upgrade_to_v3, memory: Works, unity: Works),
        case!(format_version_property_creates_v3,
            memory: gap("iceberg-rust's TableMetadataBuilder rejects format-version as a reserved property, so non-REST catalogs need TableCreation::format_version", &["reserved properties"]),
            unity: Works),
        case!(partition_spec_ids_are_optional,
            memory: Works,
            unity: gap("UC parses CreateTable with Java Iceberg, which requires spec-id (and field-id with auth on)", &["spec-id"])),
        case!(unpartitioned_writer_rejects_partitioned_tables, memory: Works, unity: Works),
    ]
}

// ---- Helpers --------------------------------------------------------------------

/// id: required long, name: optional string.
fn people_schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

fn creation(name: &str, schema: Schema) -> TableCreation {
    TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .build()
}

/// `creation` as a format v3 table, asked for the way `backend` honours. The
/// in-memory catalog reads `TableCreation::format_version`, which
/// iceberg-rust's REST client does not send, so for Unity Catalog the request
/// carries the `format-version` property instead (see the `format_version_*`
/// cases).
fn as_v3(backend: Backend, mut creation: TableCreation) -> TableCreation {
    match backend {
        Backend::Memory => creation.format_version = FormatVersion::V3,
        Backend::Unity => {
            creation.properties.insert(
                TableProperties::PROPERTY_FORMAT_VERSION.to_string(),
                "3".to_string(),
            );
        }
    }
    creation
}

/// Create a format v3 table in the case's namespace and return a *loaded*
/// handle. Every case works on v3 tables unless it is about the format version
/// itself, which uses [`create_as_given`].
async fn create(cx: &Ctx, creation: TableCreation) -> anyhow::Result<Table> {
    let table = create_as_given(cx, as_v3(cx.backend, creation)).await?;
    ensure!(
        table.metadata().format_version() == FormatVersion::V3,
        "asked for a v3 table, got {:?}",
        table.metadata().format_version()
    );
    Ok(table)
}

/// Create exactly `creation`, in whatever format version it asks for.
async fn create_as_given(cx: &Ctx, creation: TableCreation) -> anyhow::Result<Table> {
    let created = cx.catalog.create_table(&cx.ns, creation).await?;
    Ok(cx.catalog.load_table(created.identifier()).await?)
}

async fn create_people(cx: &Ctx, name: &str) -> anyhow::Result<Table> {
    create(cx, creation(name, people_schema())).await
}

async fn create_people_with(cx: &Ctx, name: &str, props: &[(&str, &str)]) -> anyhow::Result<Table> {
    let creation = TableCreation::builder()
        .name(name.to_string())
        .schema(people_schema())
        .properties(props.iter().map(|(k, v)| (k.to_string(), v.to_string())))
        .build();
    create(cx, creation).await
}

/// A batch in the table's *current* Arrow schema: `id`s from `ids`, `name`s
/// `p<id>`, any other column null.
fn people(table: &Table, ids: std::ops::Range<i64>) -> RecordBatch {
    let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
    let n = (ids.end - ids.start) as usize;
    let columns = schema
        .fields()
        .iter()
        .map(|f| -> ArrayRef {
            match f.name().as_str() {
                "id" => Arc::new(Int64Array::from_iter_values(ids.clone())),
                "name" => Arc::new(StringArray::from_iter_values(
                    ids.clone().map(|i| format!("p{i}")),
                )),
                _ => arrow_array::new_null_array(f.data_type(), n),
            }
        })
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

async fn scan(table: &Table, filter: Option<Predicate>) -> anyhow::Result<Vec<RecordBatch>> {
    let mut builder = table.scan();
    if let Some(filter) = filter {
        builder = builder.with_filter(filter);
    }
    Ok(builder.build()?.to_arrow().await?.try_collect().await?)
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut out: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
            col.values().to_vec()
        })
        .collect();
    out.sort();
    out
}

/// `(id, name)` pairs read back, sorted by id.
fn id_name_pairs(batches: &[RecordBatch]) -> Vec<(i64, Option<String>)> {
    let mut out: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            let ids = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
            let names = b.column_by_name("name").unwrap().as_string::<i32>();
            (0..b.num_rows())
                .map(|i| {
                    (
                        ids.value(i),
                        names.is_valid(i).then(|| names.value(i).to_string()),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort();
    out
}

fn kind_of(err: &anyhow::Error) -> Option<ErrorKind> {
    err.downcast_ref::<iceberg::Error>()
        .map(iceberg::Error::kind)
}

/// Drop `old`'s table and create another under the same name.
async fn recreate(cx: &Ctx, old: &Table) -> anyhow::Result<Table> {
    cx.catalog.drop_table(old.identifier()).await?;
    create_people(cx, old.identifier().name()).await
}

/// Commit a metadata-only change through `Transaction::commit` directly.
async fn set_property(cx: &Ctx, table: &Table, key: &str) -> iceberg::Result<Table> {
    let tx = Transaction::new(table);
    let tx = tx
        .update_table_properties()
        .set(key.into(), "1".into())
        .apply(tx)?;
    tx.commit(cx.catalog.as_ref()).await
}

async fn race_appends(
    cx: &Ctx,
    writers: i64,
) -> anyhow::Result<(TableIdent, Vec<anyhow::Result<Table>>)> {
    let ident = create_people(cx, "racy").await?.identifier().clone();
    let tasks: Vec<_> = (0..writers)
        .map(|w| {
            let (catalog, ident) = (cx.catalog.clone(), ident.clone());
            tokio::spawn(async move {
                let table = catalog.load_table(&ident).await?;
                append_batches(
                    catalog.as_ref(),
                    &table,
                    [people(&table, w * 100..w * 100 + 5)],
                )
                .await
            })
        })
        .collect();
    // Await every writer before judging any, so none outlives the case.
    let mut results = Vec::new();
    for t in tasks {
        results.push(t.await?);
    }
    Ok((ident, results))
}

// ---- Catalog basics ---------------------------------------------------------------

async fn lists_namespaces(cx: Ctx) -> anyhow::Result<()> {
    let namespaces = cx.catalog.list_namespaces(None).await?;
    ensure!(
        namespaces.contains(&cx.ns),
        "{:?} missing from {namespaces:?}",
        cx.ns
    );
    ensure!(cx.catalog.namespace_exists(&cx.ns).await?);
    Ok(())
}

async fn unknown_warehouse_is_a_404(_cx: Ctx) -> anyhow::Result<()> {
    let mut config = Config::from_env()?;
    config.warehouse = format!("missing_{}", uuid::Uuid::now_v7().simple());
    let err = connect(&config)
        .await?
        .list_namespaces(None)
        .await
        .expect_err("warehouse should not exist");
    // iceberg-rust has no ErrorKind for this; the HTTP status is only in the
    // error's context. A down stack would be a connection error instead.
    ensure!(err.to_string().contains("404 Not Found"), "{err}");
    Ok(())
}

async fn vended_credentials_reach_file_io(cx: Ctx) -> anyhow::Result<()> {
    let table = create_people(&cx, "creds").await?;
    let props = table.file_io().config().props();
    for key in [
        "s3.access-key-id",
        "s3.secret-access-key",
        "s3.session-token",
    ] {
        ensure!(
            props.contains_key(key),
            "UC did not vend {key}; got {:?}",
            props.keys()
        );
    }
    ensure!(props.get("s3.endpoint") == Config::from_env()?.s3_endpoint.as_ref());
    Ok(())
}

async fn drop_table_removes_it(cx: Ctx) -> anyhow::Result<()> {
    let ident = create_people(&cx, "doomed").await?.identifier().clone();
    cx.catalog.drop_table(&ident).await?;
    ensure!(!cx.catalog.table_exists(&ident).await?);
    let err = cx.catalog.load_table(&ident).await.expect_err("dropped");
    ensure!(err.kind() == ErrorKind::TableNotFound, "{err}");
    Ok(())
}

async fn namespace_properties_can_be_updated(cx: Ctx) -> anyhow::Result<()> {
    let props = HashMap::from([("owner_team".to_string(), "lakehouse".to_string())]);
    cx.catalog.update_namespace(&cx.ns, props).await?;
    let ns = cx.catalog.get_namespace(&cx.ns).await?;
    ensure!(ns.properties().get("owner_team").map(String::as_str) == Some("lakehouse"));
    Ok(())
}

async fn nested_namespaces_are_supported(cx: Ctx) -> anyhow::Result<()> {
    let child = NamespaceIdent::from_strs([cx.ns.join("_"), "child".into()])?;
    cx.track(child.clone());
    cx.catalog.create_namespace(&child, HashMap::new()).await?;
    ensure!(cx.catalog.namespace_exists(&child).await?);
    Ok(())
}

async fn tables_can_move_between_namespaces(cx: Ctx) -> anyhow::Result<()> {
    let dest_ns = cx.namespace("dest").await?;
    let src = create_people(&cx, "mover").await?.identifier().clone();
    let dest = TableIdent::new(dest_ns, "mover".into());
    cx.catalog.rename_table(&src, &dest).await?;
    ensure!(cx.catalog.table_exists(&dest).await?);
    ensure!(!cx.catalog.table_exists(&src).await?);
    Ok(())
}

async fn tables_can_be_registered(cx: Ctx) -> anyhow::Result<()> {
    let original = create_people(&cx, "original").await?;
    let location = original
        .metadata_location()
        .expect("loaded table")
        .to_string();
    let ident = TableIdent::new(cx.ns.clone(), "registered".into());
    let registered = cx.catalog.register_table(&ident, location).await?;
    ensure!(registered.metadata().uuid() == original.metadata().uuid());
    Ok(())
}

// ---- Writes and reads ----------------------------------------------------------

async fn append_scan_filter_and_time_travel(cx: Ctx) -> anyhow::Result<()> {
    let table = create_people(&cx, "people").await?;
    ensure!(table.metadata().current_snapshot().is_none());

    // Several batches in one call make one snapshot.
    let batches = [people(&table, 0..6), people(&table, 6..10)];
    let table = append_batches(cx.catalog.as_ref(), &table, batches).await?;
    let first = table.metadata().current_snapshot_id().unwrap();
    let table = append_batches(cx.catalog.as_ref(), &table, [people(&table, 10..15)]).await?;

    // A fresh load sees both commits, and the values (not just counts) round-trip.
    let table = cx.catalog.load_table(table.identifier()).await?;
    ensure!(table.metadata().snapshots().count() == 2);
    let expected: Vec<_> = (0..15).map(|i| (i, Some(format!("p{i}")))).collect();
    ensure!(id_name_pairs(&scan(&table, None).await?) == expected);

    let filtered = scan(
        &table,
        Some(Reference::new("id").greater_than_or_equal_to(Datum::long(12))),
    )
    .await?;
    ensure!(ids(&filtered) == [12, 13, 14]);

    let then: Vec<RecordBatch> = table
        .scan()
        .snapshot_id(first)
        .build()?
        .to_arrow()
        .await?
        .try_collect()
        .await?;
    ensure!(id_name_pairs(&then) == expected[..10]);
    Ok(())
}

/// iceberg-rust's writer matches columns by position and ignores `required`,
/// so these would otherwise be written as wrong data (see `conform_batch`).
async fn invalid_batches_are_rejected_before_anything_is_committed(cx: Ctx) -> anyhow::Result<()> {
    let table = create_people(&cx, "strict").await?;
    let plain = |cols: Vec<(&str, ArrayRef)>| RecordBatch::try_from_iter(cols).unwrap();
    let catalog = cx.catalog.as_ref();

    let null_id = plain(vec![
        ("id", Arc::new(Int64Array::from(vec![Some(1), None]))),
        ("name", Arc::new(StringArray::from(vec!["a", "b"]))),
    ]);
    let err = append_batches(catalog, &table, [null_id])
        .await
        .unwrap_err();
    ensure!(format!("{err:#}").contains("non-nullable"), "{err:#}");

    let reordered = plain(vec![
        ("name", Arc::new(StringArray::from(vec!["a"]))),
        ("id", Arc::new(Int64Array::from(vec![1]))),
    ]);
    let err = append_batches(catalog, &table, [reordered])
        .await
        .unwrap_err();
    ensure!(err.to_string().contains("in order"), "{err:#}");

    // Zero rows is a no-op rather than an empty-manifest error.
    append_batches(catalog, &table, [people(&table, 0..0)]).await?;

    let table = cx.catalog.load_table(table.identifier()).await?;
    ensure!(table.metadata().snapshots().count() == 0);
    Ok(())
}

async fn writer_properties_come_from_the_table(cx: Ctx) -> anyhow::Result<()> {
    let catalog = cx.catalog.as_ref();
    // Rolls to a new file at every batch boundary.
    let tiny = create_people_with(&cx, "tiny", &[("write.target-file-size-bytes", "1")]).await?;
    let batches = [
        people(&tiny, 0..3),
        people(&tiny, 3..6),
        people(&tiny, 6..9),
    ];
    let tiny = append_batches(catalog, &tiny, batches).await?;
    let files: Vec<_> = tiny
        .scan()
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    ensure!(
        files.len() == 3,
        "write.target-file-size-bytes ignored: {} files",
        files.len()
    );

    // The same compressible data, uncompressed vs zstd.
    let mut sizes = Vec::new();
    for codec in ["uncompressed", "zstd"] {
        let t =
            create_people_with(&cx, codec, &[("write.parquet.compression-codec", codec)]).await?;
        let t = append_batches(catalog, &t, [people(&t, 0..20_000)]).await?;
        let file = t
            .scan()
            .build()?
            .plan_files()
            .await?
            .try_next()
            .await?
            .unwrap();
        sizes.push(file.file_size_in_bytes());
    }
    ensure!(sizes[1] * 2 < sizes[0], "zstd not applied: sizes {sizes:?}");
    Ok(())
}

async fn schema_evolution_adds_a_column(cx: Ctx) -> anyhow::Result<()> {
    let catalog = cx.catalog.as_ref();
    let table = create_people(&cx, "evolving").await?;
    let table = append_batches(catalog, &table, [people(&table, 0..3)]).await?;
    let old_schema_id = table.metadata().current_schema_id();

    let tx = Transaction::new(&table);
    let score = AddColumn::optional("score", Type::Primitive(PrimitiveType::Double));
    let tx = tx.update_schema().add_column(score).apply(tx)?;
    let table = commit(tx, &table, catalog).await?;
    ensure!(table.metadata().current_schema_id() != old_schema_id);
    let field = table
        .metadata()
        .current_schema()
        .field_by_name("score")
        .cloned();
    ensure!(
        field.map(|f| f.id) == Some(3),
        "new columns get the next unused field ID"
    );

    // Write with the new schema, then read both generations of files.
    let batch = people(&table, 3..5);
    let mut cols = batch.columns().to_vec();
    cols[batch.schema().index_of("score")?] = Arc::new(Float64Array::from(vec![1.5, 2.5]));
    let batch = RecordBatch::try_new(batch.schema(), cols)?;
    let table = append_batches(catalog, &table, [batch]).await?;

    let batches = scan(&table, None).await?;
    let nulls: usize = batches
        .iter()
        .map(|b| b.column_by_name("score").unwrap().null_count())
        .sum();
    ensure!(
        rows(&batches) == 5 && nulls == 3,
        "rows written before the column existed read as null"
    );
    Ok(())
}

/// A re-added column has a new field ID, so it must not read the dropped
/// column's data.
async fn readded_column_reads_as_null(cx: Ctx) -> anyhow::Result<()> {
    let catalog = cx.catalog.as_ref();
    let table = create_people(&cx, "resurrect").await?;
    let table = append_batches(catalog, &table, [people(&table, 0..3)]).await?;

    let tx = Transaction::new(&table);
    let tx = tx.update_schema().delete_column("name").apply(tx)?;
    let table = commit(tx, &table, catalog).await?;
    let tx = Transaction::new(&table);
    let readd = AddColumn::optional("name", Type::Primitive(PrimitiveType::String));
    let tx = tx.update_schema().add_column(readd).apply(tx)?;
    let table = commit(tx, &table, catalog).await?;

    let pairs = id_name_pairs(&scan(&table, None).await?);
    ensure!(
        pairs.iter().all(|(_, name)| name.is_none()),
        "dropped column's values came back: {pairs:?}"
    );
    Ok(())
}

/// Rows written before a v3 column with an initial default existed read as
/// that default, and filters must agree with what is read.
async fn v3_initial_default_column_is_filterable(cx: Ctx) -> anyhow::Result<()> {
    let catalog = cx.catalog.as_ref();
    let table = create(&cx, creation("defaults", people_schema())).await?;
    let table = append_batches(catalog, &table, [people(&table, 0..3)]).await?;

    let tx = Transaction::new(&table);
    let region = AddColumn::required(
        "region",
        Type::Primitive(PrimitiveType::String),
        Literal::string("unknown"),
    );
    let tx = tx.update_schema().add_column(region).apply(tx)?;
    let table = commit(tx, &table, catalog).await?;

    // `people` would leave `region` null, which a required column rejects.
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringArray::from(vec!["p3"])),
            Arc::new(StringArray::from(vec!["eu"])),
        ],
    )?;
    let table = append_batches(catalog, &table, [batch]).await?;

    // The old rows read back with the default...
    let all = scan(&table, None).await?;
    let regions: Vec<&str> = all
        .iter()
        .flat_map(|b| {
            b.column_by_name("region")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .flatten()
                .collect::<Vec<_>>()
        })
        .collect();
    ensure!(
        regions.iter().filter(|r| **r == "unknown").count() == 3,
        "projected regions: {regions:?}"
    );
    // ...so a filter on the default must find them.
    let defaulted = scan(
        &table,
        Some(Reference::new("region").equal_to(Datum::string("unknown"))),
    )
    .await?;
    ensure!(
        ids(&defaulted) == [0, 1, 2],
        "region = 'unknown' returned {:?}",
        ids(&defaulted)
    );
    Ok(())
}

/// Iceberg comparisons with NaN are false, whether or not a file is pruned.
async fn nan_comparisons_are_consistent(cx: Ctx) -> anyhow::Result<()> {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "fare", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()?;
    let table = create(&cx, creation("fares", schema)).await?;
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(Float64Array::from(vec![
                Some(f64::NAN),
                Some(10.0),
                Some(20.0),
                None,
            ])),
        ],
    )?;
    let table = append_batches(cx.catalog.as_ref(), &table, [batch]).await?;

    let alone = scan(
        &table,
        Some(Reference::new("fare").greater_than(Datum::double(100.0))),
    )
    .await?;
    let with_or = scan(
        &table,
        Some(
            Reference::new("fare")
                .greater_than(Datum::double(100.0))
                .or(Reference::new("id").greater_than(Datum::long(3))),
        ),
    )
    .await?;
    ensure!(
        ids(&alone).is_empty(),
        "fare > 100 returned {:?}",
        ids(&alone)
    );
    ensure!(
        ids(&with_or) == [4],
        "fare > 100 OR id > 3 returned {:?}",
        ids(&with_or)
    );
    Ok(())
}

async fn v3_time_and_nanosecond_types_round_trip(cx: Ctx) -> anyhow::Result<()> {
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "t", Type::Primitive(PrimitiveType::Time)).into(),
            NestedField::optional(3, "ts_ns", Type::Primitive(PrimitiveType::TimestampNs)).into(),
        ])
        .build()?;
    let table = create(&cx, creation("times", schema)).await?;
    let arrow = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let (micros, nanos) = (45_296_000_001_i64, 1_700_000_000_123_456_789_i64);
    let batch = RecordBatch::try_new(
        arrow,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Time64MicrosecondArray::from(vec![micros])),
            Arc::new(TimestampNanosecondArray::from(vec![nanos])),
        ],
    )?;
    let table = append_batches(cx.catalog.as_ref(), &table, [batch]).await?;

    let out = scan(&table, None).await?;
    let t = out[0]
        .column_by_name("t")
        .unwrap()
        .as_primitive::<arrow_array::types::Time64MicrosecondType>();
    let ts = out[0]
        .column_by_name("ts_ns")
        .unwrap()
        .as_primitive::<arrow_array::types::TimestampNanosecondType>();
    ensure!(
        t.value(0) == micros && ts.value(0) == nanos,
        "values changed on the round trip"
    );
    Ok(())
}

// ---- Commits ----------------------------------------------------------------------

/// The table `Transaction::commit` returns should be as usable as a loaded one.
async fn committed_table_can_keep_writing(cx: Ctx) -> anyhow::Result<()> {
    let table = create_people(&cx, "keepgoing").await?;
    let committed = set_property(&cx, &table, "playground.step").await?;
    let table = append_batches(cx.catalog.as_ref(), &committed, [people(&committed, 0..3)]).await?;
    ensure!(rows(&scan(&table, None).await?) == 3);
    Ok(())
}

/// After a drop + recreate, a handle to the old table must not commit into the
/// new one.
async fn transaction_commit_rejects_a_stale_handle(cx: Ctx) -> anyhow::Result<()> {
    let old = create_people(&cx, "reborn").await?;
    let new = recreate(&cx, &old).await?;
    match set_property(&cx, &old, "written.by.stale.handle").await {
        Err(_) => Ok(()),
        Ok(t) if t.metadata().uuid() == new.metadata().uuid() => {
            bail!("the stale handle's commit landed in the recreated table")
        }
        Ok(_) => bail!("the stale handle's commit succeeded"),
    }
}

async fn playground_commit_rejects_a_stale_handle(cx: Ctx) -> anyhow::Result<()> {
    let old = create_people(&cx, "reborn").await?;
    let new = recreate(&cx, &old).await?;
    let err = append_batches(cx.catalog.as_ref(), &old, [people(&old, 0..3)])
        .await
        .unwrap_err();
    ensure!(err.to_string().contains("dropped and recreated"), "{err:#}");
    let new = cx.catalog.load_table(new.identifier()).await?;
    ensure!(
        new.metadata().snapshots().count() == 0,
        "nothing landed in the new table"
    );
    Ok(())
}

/// `commit` reloads the table by name after committing. If it was dropped and
/// recreated in between, the reload is an unrelated table and must not be
/// returned as the one just written to.
async fn playground_commit_rejects_a_recreate_before_its_reload(cx: Ctx) -> anyhow::Result<()> {
    let table = create_people(&cx, "reborn").await?;
    let catalog = RecreateAfterCommit::new(cx.catalog.clone(), cx.backend);
    let tx = Transaction::new(&table);
    let tx = tx
        .update_table_properties()
        .set("written.before.recreate".into(), "1".into())
        .apply(tx)?;
    let result = commit(tx, &table, &catalog).await;
    ensure!(catalog.fired(), "the recreate was not injected");
    let new = cx.catalog.load_table(table.identifier()).await?;
    ensure!(new.metadata().uuid() != table.metadata().uuid());
    match result {
        Ok(t) if t.metadata().uuid() == new.metadata().uuid() => {
            bail!("commit returned the recreated table as if it had committed to it")
        }
        Ok(_) => bail!("commit returned a table that is no longer in the catalog"),
        Err(err) => {
            ensure!(err.to_string().contains("dropped and recreated"), "{err:#}");
            ensure!(
                !new.metadata()
                    .properties()
                    .contains_key("written.before.recreate"),
                "the commit landed in the recreated table"
            );
            Ok(())
        }
    }
}

/// A catalog that, once, drops and recreates a table right after committing
/// to it: the window between `Transaction::commit` and `commit`'s reload.
#[derive(Debug)]
struct RecreateAfterCommit {
    inner: Arc<dyn Catalog>,
    /// Which v3 request `inner` honours, for the table it recreates.
    backend: Backend,
    fired: std::sync::atomic::AtomicBool,
}

impl RecreateAfterCommit {
    fn new(inner: Arc<dyn Catalog>, backend: Backend) -> Self {
        Self {
            inner,
            backend,
            fired: Default::default(),
        }
    }

    fn fired(&self) -> bool {
        self.fired.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl Catalog for RecreateAfterCommit {
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        let committed = self.inner.update_table(commit).await?;
        if !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let ident = committed.identifier();
            self.inner.drop_table(ident).await?;
            let schema = committed.metadata().current_schema().as_ref().clone();
            let creation = as_v3(self.backend, creation(ident.name(), schema));
            self.inner.create_table(ident.namespace(), creation).await?;
        }
        Ok(committed)
    }

    // Everything else passes straight through.
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }
}

/// Whatever the writers are told, the table holds exactly the commits that
/// were reported as successful: none lost, none phantom.
async fn concurrent_appends_lose_no_commits(cx: Ctx) -> anyhow::Result<()> {
    let (ident, results) = race_appends(&cx, 4).await?;
    let ok = results.iter().filter(|r| r.is_ok()).count();
    for err in results.iter().filter_map(|r| r.as_ref().err()) {
        // iceberg-catalog-rest's own message for a 500 on commit; there is no
        // ErrorKind for it.
        ensure!(
            err.to_string().contains("commit state is unknown"),
            "unexpected error: {err:#}"
        );
    }
    ensure!(ok >= 1, "at least one writer must win");
    let table = cx.catalog.load_table(&ident).await?;
    let snapshots = table.metadata().snapshots().count();
    ensure!(snapshots >= ok, "a commit reported as successful was lost");
    ensure!(
        snapshots <= ok,
        "{} commit(s) reported as failed actually landed",
        snapshots - ok
    );
    ensure!(rows(&scan(&table, None).await?) == ok * 5);
    Ok(())
}

/// Conflicting appends are retryable: every writer should eventually commit.
async fn concurrent_appends_all_succeed(cx: Ctx) -> anyhow::Result<()> {
    let (ident, results) = race_appends(&cx, 4).await?;
    let failed: Vec<String> = results
        .iter()
        .filter_map(|r| r.as_ref().err())
        .map(|e| format!("{e:#}"))
        .collect();
    ensure!(
        failed.is_empty(),
        "{} of 4 writers failed: {failed:?}",
        failed.len()
    );
    let table = cx.catalog.load_table(&ident).await?;
    ensure!(rows(&scan(&table, None).await?) == 20);
    Ok(())
}

/// v3 row lineage under contention: a writer that retries after losing a race
/// must take the next free row IDs. Each append adds 5 rows to an empty table,
/// so the committed snapshots' ranges must lie end to end from 0, 5 IDs each,
/// up to the table's next-row-id.
async fn concurrent_appends_get_distinct_row_ids(cx: Ctx) -> anyhow::Result<()> {
    let (ident, _) = race_appends(&cx, 4).await?;
    let table = cx.catalog.load_table(&ident).await?;
    let mut ranges = Vec::new();
    for s in table.metadata().snapshots() {
        let (Some(first), Some(added)) = (s.first_row_id(), s.added_rows_count()) else {
            bail!("snapshot {} has no row range", s.snapshot_id());
        };
        let Some(end) = first.checked_add(added) else {
            bail!("snapshot {} has an overflowing row range", s.snapshot_id());
        };
        ranges.push(first..end);
    }
    ensure!(
        ranges.len() >= 2,
        "only {} append(s) committed, so no ranges raced",
        ranges.len()
    );
    ranges.sort_by_key(|r| r.start);
    ensure!(
        ranges.iter().all(|r| r.end - r.start == 5),
        "each append adds 5 rows, but the snapshots claimed {ranges:?}"
    );
    ensure!(
        ranges[0].start == 0 && ranges.windows(2).all(|w| w[0].end == w[1].start),
        "the snapshots' row ranges overlap or leave gaps: {ranges:?}"
    );
    let end = ranges.last().map_or(0, |r| r.end);
    ensure!(
        table.metadata().next_row_id() == end,
        "next-row-id is {} after the ranges {ranges:?}",
        table.metadata().next_row_id()
    );
    Ok(())
}

// ---- Table creation -------------------------------------------------------------

async fn format_version_v3_is_honored(cx: Ctx) -> anyhow::Result<()> {
    let creation = TableCreation::builder()
        .name("asked_v3".into())
        .schema(people_schema())
        .format_version(FormatVersion::V3)
        .build();
    let table = create_as_given(&cx, creation).await?;
    ensure!(
        table.metadata().format_version() == FormatVersion::V3,
        "got {:?}",
        table.metadata().format_version()
    );
    Ok(())
}

async fn format_version_property_creates_v3(cx: Ctx) -> anyhow::Result<()> {
    let creation = TableCreation::builder()
        .name("prop_v3".into())
        .schema(people_schema())
        .properties([(
            TableProperties::PROPERTY_FORMAT_VERSION.to_string(),
            "3".to_string(),
        )])
        .build();
    let table = create_as_given(&cx, creation).await?;
    ensure!(
        table.metadata().format_version() == FormatVersion::V3,
        "got {:?}",
        table.metadata().format_version()
    );
    // v3 row lineage: appended rows are assigned row IDs.
    let table = append_batches(cx.catalog.as_ref(), &table, [people(&table, 0..4)]).await?;
    ensure!(table.metadata().next_row_id() == 4);
    Ok(())
}

/// Upgrading is a metadata-only commit. The first append after it writes a v3
/// manifest list, which assigns row IDs to the rows written before the upgrade
/// as well as the new ones.
async fn v2_tables_upgrade_to_v3(cx: Ctx) -> anyhow::Result<()> {
    let catalog = cx.catalog.as_ref();
    let table = create_as_given(&cx, creation("upgraded", people_schema())).await?;
    ensure!(
        table.metadata().format_version() == FormatVersion::V2,
        "created {:?}",
        table.metadata().format_version()
    );
    let table = append_batches(catalog, &table, [people(&table, 0..3)]).await?;

    let tx = Transaction::new(&table);
    let tx = tx
        .upgrade_table_version()
        .set_format_version(FormatVersion::V3)
        .apply(tx)?;
    let table = commit(tx, &table, catalog).await?;
    ensure!(
        table.metadata().format_version() == FormatVersion::V3,
        "after the upgrade: {:?}",
        table.metadata().format_version()
    );

    let table = append_batches(catalog, &table, [people(&table, 3..5)]).await?;
    ensure!(
        table.metadata().next_row_id() == 5,
        "next-row-id is {} after 3 rows written as v2 and 2 as v3",
        table.metadata().next_row_id()
    );
    ensure!(rows(&scan(&table, None).await?) == 5);
    Ok(())
}

/// The REST spec lets the server assign partition spec and field IDs.
async fn partition_spec_ids_are_optional(cx: Ctx) -> anyhow::Result<()> {
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(2, "name", Transform::Identity)?
        .build();
    let creation = TableCreation::builder()
        .name("no_ids".into())
        .schema(people_schema())
        .partition_spec(spec)
        .build();
    let table = create(&cx, creation).await?;
    ensure!(table.metadata().default_partition_spec().fields().len() == 1);
    Ok(())
}

async fn unpartitioned_writer_rejects_partitioned_tables(cx: Ctx) -> anyhow::Result<()> {
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_fields([UnboundPartitionField::builder()
            .source_id(2)
            .field_id(1000)
            .name("name".to_string())
            .transform(Transform::Identity)
            .build()])?
        .build();
    let creation = TableCreation::builder()
        .name("parted".into())
        .schema(people_schema())
        .partition_spec(spec)
        .build();
    let table = create(&cx, creation).await?;
    let err = append_batches(cx.catalog.as_ref(), &table, [people(&table, 0..2)])
        .await
        .expect_err("unpartitioned write to a partitioned table must fail");
    ensure!(kind_of(&err) == Some(ErrorKind::DataInvalid), "{err:#}");
    Ok(())
}
