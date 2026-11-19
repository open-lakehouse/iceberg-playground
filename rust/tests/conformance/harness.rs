//! The runner: one trial per (backend, case), expectations, and the matrix.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent};
use iceberg_playground::{Config, connect};
use libtest_mimic::{Arguments, Failed, Trial};

/// A catalog implementation the suite runs against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// iceberg-rust's in-memory catalog and storage: no server, no network.
    /// iceberg-rust's own behaviour, as a reference.
    Memory,
    /// The local Unity Catalog stack (`just up`), via the Iceberg REST catalog.
    Unity,
}

impl Backend {
    const ALL: [Backend; 2] = [Backend::Memory, Backend::Unity];

    fn name(self) -> &'static str {
        match self {
            Backend::Memory => "memory",
            Backend::Unity => "unity",
        }
    }
}

/// What a backend is expected to do with a case. Cases assert the *correct*
/// behaviour, so a documented gap is a case that is expected to fail.
#[derive(Debug, Clone, Copy)]
pub enum Expect {
    /// Must pass.
    Works,
    /// A documented gap: must fail, and its failure must contain one of
    /// `symptoms`, so an unrelated breakage can't pass for the gap (several
    /// when the server's mode changes the error, e.g. auth on or off). Passing fails the trial
    /// ("FIXED?"), the cue to update the expectation and the README. Build
    /// with [`gap`].
    Gap {
        why: &'static str,
        symptoms: &'static [&'static str],
    },
    /// No trial, e.g. vended credentials on the in-memory catalog.
    NotApplicable,
}

/// A documented gap whose failure message contains one of `symptoms`.
pub const fn gap(why: &'static str, symptoms: &'static [&'static str]) -> Expect {
    Expect::Gap { why, symptoms }
}

pub type CaseFn = fn(Ctx) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;

pub struct Case {
    pub name: &'static str,
    pub run: CaseFn,
    pub memory: Expect,
    pub unity: Expect,
}

impl Case {
    fn expect(&self, backend: Backend) -> Expect {
        match backend {
            Backend::Memory => self.memory,
            Backend::Unity => self.unity,
        }
    }
}

/// `case!(fn_name, memory: Expect, unity: Expect)` for an `async fn(Ctx) -> anyhow::Result<()>`.
#[macro_export]
macro_rules! case {
    ($f:ident, memory: $m:expr, unity: $u:expr $(,)?) => {
        $crate::harness::Case {
            name: stringify!($f),
            run: |cx| Box::pin($f(cx)),
            memory: $m,
            unity: $u,
        }
    };
}

/// What a case gets: a catalog and a namespace of its own.
pub struct Ctx {
    pub backend: Backend,
    pub catalog: Arc<dyn Catalog>,
    pub ns: NamespaceIdent,
    extra: Arc<Mutex<Vec<NamespaceIdent>>>,
}

impl Ctx {
    /// Create another namespace (`<ns>_<suffix>`), cleaned up with the case's own.
    pub async fn namespace(&self, suffix: &str) -> anyhow::Result<NamespaceIdent> {
        let ns = NamespaceIdent::new(format!("{}_{suffix}", self.ns.join("_")));
        self.track(ns.clone());
        self.catalog.create_namespace(&ns, HashMap::new()).await?;
        Ok(ns)
    }

    /// Clean up `ns` with the case's own namespace (children before parents).
    pub fn track(&self, ns: NamespaceIdent) {
        self.extra.lock().unwrap().push(ns);
    }
}

async fn setup(backend: Backend) -> anyhow::Result<Ctx> {
    let catalog: Arc<dyn Catalog> = match backend {
        Backend::Memory => Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_string(),
                        "memory://warehouse".to_string(),
                    )]),
                )
                .await?,
        ),
        Backend::Unity => Arc::new(connect(&Config::from_env()?).await?),
    };
    let ns = NamespaceIdent::new(format!("it_{}", uuid::Uuid::now_v7().simple()));
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .map_err(|e| {
            anyhow::anyhow!(
                "creating namespace {} (is UC reachable, and does the user have USE CATALOG + \
                 CREATE SCHEMA on the warehouse?): {e}",
                ns.join(".")
            )
        })?;
    Ok(Ctx {
        backend,
        catalog,
        ns,
        extra: Arc::default(),
    })
}

/// Drop every table and namespace the case created. Failures are printed, not
/// raised, so they never mask the case's own result. (In-memory state simply
/// goes away with the catalog.)
async fn cleanup(catalog: Arc<dyn Catalog>, mut namespaces: Vec<NamespaceIdent>) {
    namespaces.reverse(); // children (registered later) before parents
    for ns in namespaces {
        match catalog.list_tables(&ns).await {
            Ok(tables) => {
                for t in tables {
                    if let Err(e) = catalog.drop_table(&t).await {
                        eprintln!("cleanup: dropping {t}: {e}");
                    }
                }
            }
            Err(e) if e.kind() == iceberg::ErrorKind::NamespaceNotFound => continue,
            Err(e) => eprintln!("cleanup: listing {}: {e}", ns.join(".")),
        }
        if let Err(e) = catalog.drop_namespace(&ns).await {
            eprintln!("cleanup: dropping namespace {}: {e}", ns.join("."));
        }
    }
}

enum Outcome {
    Passed,
    Failed(String),
    /// The harness could not even start the case: always a hard failure.
    SetupFailed(String),
}

thread_local! {
    /// The last panic on this thread, with its location (see `run`).
    static LAST_PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn execute(backend: Backend, run: CaseFn) -> Outcome {
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => return Outcome::SetupFailed(e.to_string()),
    };
    rt.block_on(async move {
        let cx = match setup(backend).await {
            Ok(cx) => cx,
            Err(e) => return Outcome::SetupFailed(format!("{e:#}")),
        };
        let catalog = cx.catalog.clone();
        let mut namespaces = vec![cx.ns.clone()];
        let extra = cx.extra.clone();

        let result = AssertUnwindSafe(run(cx)).catch_unwind().await;

        namespaces.extend(extra.lock().unwrap().drain(..));
        if backend == Backend::Unity {
            cleanup(catalog, namespaces).await;
        }
        match result {
            Ok(Ok(())) => Outcome::Passed,
            Ok(Err(e)) => Outcome::Failed(format!("{e:#}")),
            Err(_) => Outcome::Failed(
                LAST_PANIC
                    .with(|p| p.borrow_mut().take())
                    .unwrap_or_else(|| "panicked".into()),
            ),
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cell {
    Ok,
    Gap,
    Fixed,
    Fail,
}

impl Cell {
    fn label(self) -> &'static str {
        match self {
            Cell::Ok => "ok",
            Cell::Gap => "gap",
            Cell::Fixed => "FIXED?",
            Cell::Fail => "FAIL",
        }
    }
}

fn judge(backend: Backend, expect: Expect, outcome: Outcome) -> (Cell, Result<(), Failed>) {
    use Outcome::*;
    match (expect, outcome) {
        (_, SetupFailed(msg)) => (Cell::Fail, Err(format!("setup failed: {msg}").into())),
        (Expect::Works, Passed) => (Cell::Ok, Ok(())),
        (Expect::Works, Failed(msg)) => (Cell::Fail, Err(msg.into())),
        (Expect::Gap { symptoms, .. }, Failed(msg)) if symptoms.iter().any(|s| msg.contains(s)) => {
            verbose(backend, "gap reproduced", &msg);
            (Cell::Gap, Ok(()))
        }
        (Expect::Gap { symptoms, .. }, Failed(msg)) => (
            Cell::Fail,
            Err(format!("failed, but without a documented symptom {symptoms:?}:\n{msg}").into()),
        ),
        (Expect::Gap { why, .. }, Passed) => (
            Cell::Fixed,
            Err(format!(
                "documented gap no longer reproduces on {}: {why}\n\
                 Update this case's expectation in tests/conformance/cases.rs and the README.",
                backend.name()
            )
            .into()),
        ),
        (Expect::NotApplicable, _) => unreachable!("no trial for NotApplicable"),
    }
}

/// With `CONFORMANCE_VERBOSE=1`, show why each documented gap failed.
fn verbose(backend: Backend, what: &str, msg: &str) {
    if std::env::var_os("CONFORMANCE_VERBOSE").is_some() {
        eprintln!("[{}] {what}: {msg}", backend.name());
    }
}

type Results = Arc<Mutex<Vec<(&'static str, Backend, Cell)>>>;

pub fn run(cases: Vec<Case>) {
    let args = Arguments::from_args();
    // Keep the panic location for the trial's failure message, without the
    // default hook's stderr noise for every expected gap.
    std::panic::set_hook(Box::new(|info| {
        LAST_PANIC.with(|p| *p.borrow_mut() = Some(info.to_string()));
    }));

    let results: Results = Arc::default();
    let mut trials = vec![readme_documents_every_gap(&cases)];
    for backend in Backend::ALL {
        for case in &cases {
            let expect = case.expect(backend);
            let kind = match expect {
                Expect::NotApplicable => continue,
                Expect::Works => None,
                Expect::Gap { .. } => Some("gap"),
            };
            let (name, run, results) = (case.name, case.run, results.clone());
            let mut trial = Trial::test(format!("{}::{name}", backend.name()), move || {
                let (cell, verdict) = judge(backend, expect, execute(backend, run));
                results.lock().unwrap().push((name, backend, cell));
                verdict
            })
            // Unity Catalog trials need the stack: run them with --include-ignored.
            .with_ignored_flag(backend == Backend::Unity);
            if let Some(kind) = kind {
                trial = trial.with_kind(kind);
            }
            trials.push(trial);
        }
    }

    let conclusion = libtest_mimic::run(&args, trials);
    print_matrix(&cases, &results.lock().unwrap());
    conclusion.exit();
}

/// Every case with a documented gap must be named in the README, so the code
/// and the docs can't drift apart.
fn readme_documents_every_gap(cases: &[Case]) -> Trial {
    let missing: Vec<&str> = cases
        .iter()
        .filter(|c| matches!(c.memory, Expect::Gap { .. }) || matches!(c.unity, Expect::Gap { .. }))
        .map(|c| c.name)
        .filter(|name| !include_str!("../../../README.md").contains(name))
        .collect();
    Trial::test("meta::readme_documents_every_gap", move || {
        if missing.is_empty() {
            Ok(())
        } else {
            Err(format!("README.md does not mention these gap cases: {missing:?}").into())
        }
    })
}

fn print_matrix(cases: &[Case], results: &[(&'static str, Backend, Cell)]) {
    if results.is_empty() {
        return; // `--list`, or every trial filtered out
    }
    let cell = |name: &str, backend: Backend, expect: Expect| -> &'static str {
        if let Expect::NotApplicable = expect {
            return "-";
        }
        results
            .iter()
            .find(|(n, b, _)| *n == name && *b == backend)
            .map_or("·", |(_, _, c)| c.label())
    };
    let width = cases.iter().map(|c| c.name.len()).max().unwrap_or(0);
    println!("\nConformance matrix (unity = {})", unity_target());
    println!("  {:<width$}  {:<15} unity", "case", "memory");
    for case in cases {
        println!(
            "  {:<width$}  {:<15} {}",
            case.name,
            cell(case.name, Backend::Memory, case.memory),
            cell(case.name, Backend::Unity, case.unity),
        );
    }
    println!(
        "  ok: works · gap: documented gap reproduced · FIXED?: gap no longer reproduces · \
         FAIL: unexpected · -: not applicable · ·: not run"
    );
    let mut notes: Vec<String> = Vec::new();
    for case in cases {
        for (backend, expect) in [(Backend::Memory, case.memory), (Backend::Unity, case.unity)] {
            if let Expect::Gap { why, .. } = expect
                && results
                    .iter()
                    .any(|(n, b, _)| *n == case.name && *b == backend)
            {
                notes.push(format!("  {}::{}: {why}", backend.name(), case.name));
            }
        }
    }
    if !notes.is_empty() {
        println!("Documented gaps:\n{}", notes.join("\n"));
    }
}

/// Where the unity column ran: the REST URI, plus the image when `just` knows it.
fn unity_target() -> String {
    let uri = Config::from_env().map_or_else(|e| format!("config error: {e}"), |c| c.rest_uri);
    match std::env::var("UC_RUNNING_IMAGE") {
        Ok(image) if !image.is_empty() => format!("{uri}, image {image}"),
        _ => uri,
    }
}
