//! Conformance suite: the same behaviour checks, run against iceberg-rust's
//! in-memory catalog and against Unity Catalog, side by side.
//!
//!     just test        in-memory catalog only; no stack needed
//!     just test-it     both backends (`just up` first), then a matrix
//!
//! Every case asserts what *should* happen: the Iceberg spec, or the contract
//! of the iceberg-rust API it uses. Each backend then declares what it actually
//! does with that case (`Works`, a documented `gap`, or `NotApplicable`;
//! see `harness::Expect`), so:
//!
//! * the memory column is iceberg-rust on its own, the reference;
//! * the unity column is the same client through UC's Iceberg REST catalog;
//! * a gap in both columns is an iceberg-rust gap, a gap only under unity is a
//!   REST client or UC gap;
//! * a documented gap that stops reproducing fails the run ("FIXED?"), e.g.
//!   after `UC_IMAGE` points at a newer UC build or iceberg-rust is bumped.
//!
//! Filter like any test binary: `just rust::test-it unity::concurrent`.

mod cases;
mod harness;

fn main() {
    harness::run(cases::all());
}
