//! Lesson 02: create a namespace and a table.
//!
//!     just rust::lesson 02                 create iceberg_rust.rides (idempotent)
//!     just rust::lesson 02 --recreate      drop it first and start over
//!
//! An Iceberg schema is a struct of *fields*, and every field carries a stable
//! integer ID. Columns are tracked by ID, never by name or position, which is
//! what makes renames, reorders, and drops safe (schema evolution). The REST
//! catalog may re-assign the IDs you send, so always read the schema back from
//! the created table rather than reusing the one you built.
//!
//! On `create_table` Unity Catalog picks the table location under its managed
//! storage root, writes the first `metadata.json` to S3 itself, and returns it.
//! No data files exist yet: an Iceberg table starts with zero snapshots.
//!
//! The table is Iceberg format **v3**. Next to v2's sequence numbers and row
//! deletes, v3 adds:
//!
//! * **row lineage**: every row gets a stable ID when it is first committed,
//!   which lesson 03 shows on each append;
//! * **default values** for columns added later (`initial-default`);
//! * new types: `variant`, `geometry`, `geography`, and nanosecond timestamps
//!   (Unity Catalog 0.8 rejects nanosecond timestamps; see the README's known
//!   gaps);
//! * deletion vectors in place of position delete files.

use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, TableProperties, Type};
use iceberg::{Catalog, TableCreation};
use iceberg_playground::{Config, connect, lesson_namespace, lesson_table};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let recreate = match args.as_slice() {
        [] => false,
        [flag] if flag == "--recreate" => true,
        other => anyhow::bail!("unknown arguments {other:?}; the only option is --recreate"),
    };
    let catalog = connect(&Config::from_env()?).await?;

    let namespace = lesson_namespace();
    let ident = lesson_table();

    // Namespaces must exist before tables can be created in them.
    if !catalog.namespace_exists(&namespace).await? {
        catalog
            .create_namespace(&namespace, Default::default())
            .await?;
        println!("created namespace {}", namespace.join("."));
    }

    if catalog.table_exists(&ident).await? {
        if !recreate {
            let table = catalog.load_table(&ident).await?;
            let version = table.metadata().format_version();
            println!("{ident} already exists (pass --recreate to start over)");
            if version < FormatVersion::V3 {
                println!(
                    "  It is format {version:?}, from before the playground moved to v3. \
                     --recreate starts over as v3."
                );
            }
            println!("\n{}", table.metadata().current_schema());
            return Ok(());
        }
        catalog.drop_table(&ident).await?;
        println!("dropped {ident}");
    }

    // Field IDs 1..=6. `required` fields reject nulls on write.
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "ride_id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "rider", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "city", Type::Primitive(PrimitiveType::String)).into(),
            // timestamptz: microseconds since the epoch, stored as UTC.
            NestedField::required(4, "pickup_at", Type::Primitive(PrimitiveType::Timestamptz))
                .into(),
            NestedField::optional(5, "distance_km", Type::Primitive(PrimitiveType::Double)).into(),
            NestedField::optional(6, "fare_usd", Type::Primitive(PrimitiveType::Double))
                .with_doc("fare including tip")
                .into(),
        ])
        // Identifier fields are Iceberg's notion of a row key (used by upserts).
        .with_identifier_field_ids(vec![1])
        .build()?;

    let creation = TableCreation::builder()
        .name(ident.name().to_string())
        .schema(schema)
        // No `location`: UC manages it.
        //
        // Ask for v3 with the `format-version` table property, which is how an
        // Iceberg REST request carries the version. iceberg-rust 0.11's REST
        // client does not send `TableCreation::format_version`, so
        // `.format_version(V3)` alone would create a v2 table. (iceberg-rust's
        // catalogs that write metadata themselves, such as the in-memory one,
        // are the other way around: they read `format_version` and reject the
        // property.)
        .properties([(
            TableProperties::PROPERTY_FORMAT_VERSION.to_string(),
            "3".to_string(),
        )])
        .build();

    let table = catalog.create_table(&namespace, creation).await?;
    let md = table.metadata();
    println!("created {ident}");
    println!("  format version   : {:?}", md.format_version());
    println!("  next row id      : {}", md.next_row_id());
    println!("  table uuid       : {}", md.uuid());
    println!("  location         : {}", md.location());
    println!(
        "  metadata.json    : {}",
        table.metadata_location().unwrap_or("?")
    );
    println!("  snapshots        : {}", md.snapshots().count());
    println!(
        "\nschema as stored by the catalog (id: name: type):\n{}",
        md.current_schema()
    );
    Ok(())
}
