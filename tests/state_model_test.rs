//! A model-based test of the state backends (#47) and a differential test of SQLite against
//! PostgreSQL (#81). Simulated runs (each its own lock holder) take, renew and lose locks
//! (an expiry is the lock row's `expires_at` moved into the past, as a lease running out),
//! journal operations, commit changes (one or a batch, at the version read or a stale one),
//! evaluate and store root outputs, import and sync Terraform state, finish, crash and are
//! reaped, and once the workspace is encrypted (`state encryption enable`). The same step goes
//! to a SQLite database and, with `OXID_TEST_PG_URL`, a PostgreSQL schema; after every step:
//! - the outcome is the model's (a write outside its holder's unexpired locks fails
//!   `NotLocked`, a stale version `StaleResource`, a conflicting lock `LockHeld`), and both
//!   backends agree;
//! - the workspace serial never decreases, and an (address, version) pair never names two
//!   different rows;
//! - the rows are those the model committed (no lost update), at most one per (type, id);
//! - stored outputs are the model's, and outputs are stored only when they equal what the
//!   rows at that moment produce;
//! - every journal row that is an operation (not a deposed object) belongs to a run still
//!   `running`, `crashed`, or `failed` with `locks_lost` (the way a run that lost its lease
//!   ends, its journal no longer its own to clear);
//! - normalized dumps (rows, outputs, history, journal, runs, locks, serial, lineage; ids and
//!   times left out) of the two backends are equal.
//!
//! `pg_key_change_interleavings` pauses a re-encryption batch between its read and its write
//! (`pause-before-reseal`), and meanwhile the key change's lease may run out and another run
//! write a row: that row must stay as written.
//!
//! Cases come from seeded `rand` (no property-testing crate: the driver needs async steps
//! against two databases, which a shrinker would not help with). Failing seeds are appended
//! to `tests/fixtures/state_model/seeds.txt`, replayed first on every run.
//! `OXID_TEST_STATE_MODEL_CASES` (12) and `OXID_TEST_STATE_MODEL_STEPS` (50) size a run (a
//! nightly job raises both), `OXID_TEST_STATE_MODEL_SEED` is the first seed (0).

mod common;
#[path = "common/project.rs"]
mod project;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use oxid::state::backend::StateBackend;
use oxid::state::error::StateError;
use oxid::state::lock::process_holder;
use oxid::state::models::{
    BatchWrite, ChangeCommit, JournalClear, PendingOp, ResourceFilter, ResourceState, RowWrite,
    RunProvenance, WORKSPACE_LOCK_ADDRESS as WS,
};
use oxid::state::postgres::PostgresBackend;
use oxid::state::sqlite::SqliteBackend;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::{json, Value};

const ADDRS: [&str; 4] = [
    "aws_instance.a",
    "aws_instance.b",
    "aws_instance.c",
    "aws_instance.d",
];
const TTL: u64 = 600;

/// The environment every test here runs with, set once before any backend exists: a
/// passphrase (a workspace gets its key at `enable`, see `Side::new`), the pgcrypto key
/// PostgreSQL stores sensitive outputs of plain workspaces with, and a 1 s pause between a
/// re-encryption batch's read and its write on PostgreSQL.
fn setup() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        for (k, v) in [
            ("OXID_STATE_PASSPHRASE", "model-test-passphrase-0123456789"),
            ("OXID_TEST_PBKDF2_ROUNDS", "1000"),
            ("OXID_STATE_ENCRYPTION_KEY", "model-test-pgcrypto-key"),
            ("OXID_TEST_FAULT", "pause-before-reseal:resources"),
            ("OXID_TEST_BATCH_SECS", "1"),
        ] {
            std::env::set_var(k, v);
        }
    });
}

/// One key change at a time in this process: the lock heartbeat's stop flag is global.
static KEY_CHANGE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn env_num(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn seeds_file() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/state_model/seeds.txt")
}

/// The saved seeds, then `OXID_TEST_STATE_MODEL_CASES` more from `OXID_TEST_STATE_MODEL_SEED`.
fn seeds(default_cases: u64) -> Vec<u64> {
    let saved = std::fs::read_to_string(seeds_file()).unwrap_or_default();
    let mut out: Vec<u64> = (saved.lines())
        .filter_map(|l| l.split('#').next()?.trim().parse().ok())
        .collect();
    let start = env_num("OXID_TEST_STATE_MODEL_SEED", 0);
    let cases = env_num("OXID_TEST_STATE_MODEL_CASES", default_cases);
    for s in start..start + cases {
        if !out.contains(&s) {
            out.push(s);
        }
    }
    out
}

/// Record failing seeds in the fixture and fail with what broke.
fn report(failures: Vec<String>) {
    if failures.is_empty() {
        return;
    }
    let mut saved = std::fs::read_to_string(seeds_file()).unwrap_or_default();
    for f in &failures {
        let seed = f.split(':').next().unwrap().trim_start_matches("seed ");
        if !saved
            .lines()
            .any(|l| l.split('#').next().unwrap().trim() == seed)
        {
            saved.push_str(&format!("{seed}\n"));
        }
    }
    let _ = std::fs::write(seeds_file(), saved);
    panic!(
        "the state backends broke the model (seeds saved to {}):\n{}",
        seeds_file().display(),
        failures.join("\n")
    );
}

// ─── Databases ───────────────────────────────────────────────────────────────

/// A PostgreSQL schema of this test, dropped when this goes out of scope, a panic included.
struct PgSchema {
    url: String,
    name: String,
}

impl PgSchema {
    fn new(url: &str, tag: &str) -> PgSchema {
        let id = &uuid::Uuid::new_v4().simple().to_string()[..10];
        PgSchema {
            url: url.to_string(),
            name: format!("h112_g1_{tag}_{id}"),
        }
    }

    async fn backend(&self) -> PostgresBackend {
        let b = PostgresBackend::connect(&self.url, &self.name)
            .await
            .unwrap();
        b.initialize().await.unwrap();
        b
    }

    async fn pool(&self) -> sqlx::PgPool {
        let sep = if self.url.contains('?') { "&" } else { "?" };
        let url = format!("{}{sep}options=-c search_path%3D{}", self.url, self.name);
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap()
    }
}

impl Drop for PgSchema {
    fn drop(&mut self) {
        let (url, name) = (self.url.clone(), self.name.clone());
        // Its own thread: `pg_run` starts a runtime, which cannot happen inside the test's.
        let dropped = std::thread::spawn(move || {
            for s in [format!("{name}_redacted"), name] {
                project::pg_run(&url, None, &format!("DROP SCHEMA IF EXISTS {s} CASCADE"))?;
            }
            Ok::<_, String>(())
        })
        .join();
        if !matches!(dropped, Ok(Ok(()))) {
            eprintln!("warning: schema {} was not dropped: {dropped:?}", self.name);
        }
    }
}

/// Direct access to a side's tables, for what the backend API does not show (expiry, the
/// journal of every run, history rows of every address).
enum Raw {
    Sqlite(PathBuf),
    Pg(sqlx::PgPool),
}

impl Raw {
    /// Rows of `sql`, every column read as text (the SQL casts what is not).
    async fn rows(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        match self {
            Raw::Sqlite(path) => {
                let c = rusqlite::Connection::open(path).unwrap();
                c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
                let mut stmt = c.prepare(sql).unwrap();
                let n = stmt.column_count();
                let rows = stmt
                    .query_map([], |r| {
                        (0..n)
                            .map(|i| r.get::<_, Option<String>>(i))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .unwrap();
                rows.map(Result::unwrap).collect()
            }
            Raw::Pg(pool) => {
                use sqlx::Row;
                let rows = sqlx::raw_sql(sql).fetch_all(pool).await.unwrap();
                rows.iter()
                    .map(|r| {
                        (0..r.len())
                            .map(|i| r.get::<Option<String>, _>(i))
                            .collect()
                    })
                    .collect()
            }
        }
    }

    async fn exec(&self, sql: &str) {
        match self {
            Raw::Sqlite(path) => {
                let c = rusqlite::Connection::open(path).unwrap();
                c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
                c.execute_batch(sql).unwrap();
            }
            Raw::Pg(pool) => {
                sqlx::raw_sql(sql).execute(pool).await.unwrap();
            }
        }
    }

    /// A time in the past, in the column's form.
    fn past(&self) -> &'static str {
        match self {
            Raw::Sqlite(_) => "'2000-01-01T00:00:00+00:00'",
            Raw::Pg(_) => "now() - interval '1 hour'",
        }
    }

    fn falsy(&self) -> &'static str {
        match self {
            Raw::Sqlite(_) => "0",
            Raw::Pg(_) => "false",
        }
    }

    /// The leases of `holder`'s locks in `ws` run out.
    async fn expire(&self, ws: &str, holder: &str) {
        let sql = format!(
            "UPDATE resource_locks SET expires_at = {} WHERE workspace_id = '{ws}' AND locked_by = '{holder}'",
            self.past()
        );
        self.exec(&sql).await;
    }
}

// ─── The model ───────────────────────────────────────────────────────────────

/// One simulated oxid run (a process): its holder, the addresses it locked, whether its
/// lease is still good, and the journal rows it wrote and has not ended.
#[derive(Debug, Clone)]
struct MRun {
    label: String,
    locks: Vec<String>,
    live: bool,
    abandoned: bool,
    done: bool,
    ops: Vec<(String, String)>,
    evaled: bool,
}

impl MRun {
    fn holder(&self) -> String {
        format!("model-{}", self.label)
    }

    fn covers(&self, address: &str) -> bool {
        self.live && self.locks.iter().any(|l| l == WS || l == address)
    }

    fn active(&self) -> bool {
        !self.done && !self.abandoned
    }
}

/// Rows by address: values (the same on every side).
type Rows = BTreeMap<String, Value>;
/// Rows by address as one side stores them: version and values.
type Stored = BTreeMap<String, (i64, Value)>;
type Out = (String, String, bool, String);

#[derive(Default)]
struct Model {
    runs: Vec<MRun>,
    rows: Rows,
    /// name -> (value, sensitive)
    outputs: BTreeMap<String, (String, bool)>,
    next: u64,
    src_serial: i64,
    lineage: String,
    keyed: bool,
    last_eval: Option<usize>,
}

impl Model {
    fn fresh(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// Run indexes matching `f`.
    fn pick(&self, rng: &mut StdRng, f: impl Fn(&MRun) -> bool) -> Option<usize> {
        let c: Vec<usize> = (0..self.runs.len()).filter(|i| f(&self.runs[*i])).collect();
        (!c.is_empty()).then(|| c[rng.gen_range(0..c.len())])
    }

    fn conflicts(&self, wanted: &[String]) -> bool {
        let ws = wanted.iter().any(|a| a == WS);
        self.runs
            .iter()
            .filter(|r| r.live)
            .any(|r| r.locks.iter().any(|l| ws || l == WS || wanted.contains(l)))
    }

    /// An acquisition succeeded: the expired locks are reclaimed.
    fn reclaim(&mut self) {
        for r in self.runs.iter_mut().filter(|r| !r.live) {
            r.locks.clear();
        }
    }
}

/// Root outputs as a configuration would compute them from the rows.
fn outputs_of(rows: &Rows) -> Vec<Out> {
    let mut ids: Vec<&str> = rows.values().filter_map(|a| a["id"].as_str()).collect();
    ids.sort();
    let total: u64 = rows.values().filter_map(|a| a["v"].as_u64()).sum();
    vec![
        (
            "count".into(),
            rows.len().to_string(),
            false,
            "\"number\"".into(),
        ),
        (
            "ids".into(),
            json!(ids).to_string(),
            false,
            json!(["list", "string"]).to_string(),
        ),
        (
            "total".into(),
            json!(format!("s{total}")).to_string(),
            true,
            "\"string\"".into(),
        ),
    ]
}

fn attrs(id: &str, v: u64) -> Value {
    json!({"id": id, "v": v, "secret": format!("pw-{id}-{v}")})
}

/// Terraform state of `rows` (at their addresses), with `outputs` and deposed objects.
fn tfstate(
    lineage: &str,
    serial: i64,
    rows: &[(String, Value)],
    outputs: &BTreeMap<String, (String, bool)>,
    deposed: &[(String, String)],
) -> String {
    let resources: Vec<Value> = rows
        .iter()
        .map(|(address, a)| {
            let name = address.split_once('.').unwrap().1;
            let mut instances = vec![json!({
                "schema_version": 0, "attributes": a,
                "sensitive_attributes": [[{"type": "get_attr", "value": "secret"}]],
            })];
            for (_, id) in deposed.iter().filter(|(at, _)| at == address) {
                let key = id.trim_start_matches("dep-").parse::<u64>().unwrap();
                instances.push(json!({
                    "deposed": format!("{key:08x}"), "schema_version": 0,
                    "attributes": attrs(id, 0),
                    "sensitive_attributes": [[{"type": "get_attr", "value": "secret"}]],
                }));
            }
            json!({
                "mode": "managed", "type": "aws_instance", "name": name,
                "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
                "instances": instances,
            })
        })
        .collect();
    let outputs: serde_json::Map<String, Value> = outputs
        .iter()
        .map(|(k, (v, s))| {
            let value: Value = serde_json::from_str(v).unwrap();
            (
                k.clone(),
                json!({"value": value, "type": "string", "sensitive": s}),
            )
        })
        .collect();
    json!({
        "version": 4, "terraform_version": "1.11.5", "serial": serial, "lineage": lineage,
        "outputs": outputs, "resources": resources,
    })
    .to_string()
}

#[derive(Debug, Clone)]
enum W {
    Put {
        addr: String,
        stale: bool,
        id: String,
        v: u64,
        taint: bool,
    },
    Del {
        addr: String,
        stale: bool,
    },
}

impl W {
    fn addr(&self) -> &str {
        match self {
            W::Put { addr, .. } | W::Del { addr, .. } => addr,
        }
    }
    fn stale(&self) -> bool {
        match self {
            W::Put { stale, .. } | W::Del { stale, .. } => *stale,
        }
    }
}

#[derive(Debug, Clone)]
enum Op {
    Begin(usize, Vec<String>),
    Renew(usize),
    Expire(usize),
    Journal(usize, String, String),
    Commit(usize, Vec<W>, bool),
    Eval(usize),
    Store(usize),
    Sync(usize, String),
    Import(usize, String, bool),
    Complete(usize),
    Abandon(usize),
    Reap(usize),
    Move(usize, String, String, bool),
    KeyChange,
}

/// An outcome as the model predicts it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Ok,
    NotStored,
    Stale,
    NotLocked,
    LocksLost,
    LockHeld,
    Refused,
}

thread_local! {
    /// The last error `classify` saw, shown when outcomes differ.
    static LAST_ERROR: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

fn classify<T>(r: &anyhow::Result<T>) -> Outcome {
    if let Err(e) = r {
        LAST_ERROR.with(|l| *l.borrow_mut() = format!("{e:#}"));
    }
    let Err(e) = r else { return Outcome::Ok };
    for c in e.chain() {
        match c.downcast_ref::<StateError>() {
            Some(StateError::StaleResource { .. }) => return Outcome::Stale,
            Some(StateError::NotLocked { .. }) => return Outcome::NotLocked,
            Some(StateError::LocksLost { .. }) => return Outcome::LocksLost,
            Some(StateError::LockHeld { .. }) => return Outcome::LockHeld,
            _ => {}
        }
    }
    Outcome::Refused
}

fn gen(m: &mut Model, rng: &mut StdRng) -> Op {
    loop {
        let roll = rng.gen_range(0..100);
        // Mostly by a run that may: one holding the workspace's lock.
        let rng2 = rng.gen_range(0..10);
        // Outputs stored right after their evaluation, half the time.
        if let Some(r) = m.last_eval.take().filter(|_| rng.gen_bool(0.5)) {
            return Op::Store(r);
        }
        let active = |r: &MRun| r.active();
        let op = match roll {
            0..=11 if m.runs.iter().filter(|r| r.active()).count() < 3 => {
                let label = format!("r{}", m.runs.len());
                let locks = match rng.gen_range(0..10) {
                    0..=3 => vec![WS.to_string()],
                    _ => {
                        let mut l: Vec<String> = (0..rng.gen_range(1..=2))
                            .map(|_| ADDRS[rng.gen_range(0..ADDRS.len())].to_string())
                            .collect();
                        l.sort();
                        l.dedup();
                        l
                    }
                };
                m.runs.push(MRun {
                    label,
                    locks: Vec::new(),
                    live: true,
                    abandoned: false,
                    done: false,
                    ops: Vec::new(),
                    evaled: false,
                });
                Some(Op::Begin(m.runs.len() - 1, locks))
            }
            12..=16 => m
                .pick(rng, |r| r.active() && !r.locks.is_empty())
                .map(Op::Renew),
            17..=22 => m
                .pick(rng, |r| r.live && !r.locks.is_empty())
                .map(Op::Expire),
            23..=30 => m.pick(rng, active).map(|r| {
                let addr = ADDRS[rng.gen_range(0..ADDRS.len())].to_string();
                let id = format!("{:032x}", rng.gen::<u128>());
                Op::Journal(r, addr, id)
            }),
            31..=55 => m.pick(rng, active).map(|r| {
                // Mostly where it holds a lock, sometimes anywhere (the fence must refuse).
                let held: Vec<String> = (m.runs[r].locks.iter())
                    .flat_map(|l| match l == WS {
                        true => ADDRS.iter().map(|a| a.to_string()).collect(),
                        false => vec![l.clone()],
                    })
                    .collect();
                let batch = rng.gen_bool(0.3);
                let mut addrs: Vec<String> = Vec::new();
                for _ in 0..(if batch { 2 } else { 1 }) {
                    let a = match (held.is_empty(), rng.gen_bool(0.85)) {
                        (false, true) => held[rng.gen_range(0..held.len())].clone(),
                        _ => ADDRS[rng.gen_range(0..ADDRS.len())].to_string(),
                    };
                    if !addrs.contains(&a) {
                        addrs.push(a);
                    }
                }
                let writes = addrs
                    .into_iter()
                    .map(|addr| {
                        let stale = rng.gen_bool(0.12);
                        match m.rows.get(&addr) {
                            Some(_) if rng.gen_bool(0.25) => W::Del { addr, stale },
                            Some(a) => W::Put {
                                id: a["id"].as_str().unwrap().to_string(),
                                v: rng.gen_range(1..100),
                                taint: rng.gen_bool(0.1),
                                addr,
                                stale,
                            },
                            None => W::Put {
                                id: format!("i-{}", m.fresh()),
                                v: rng.gen_range(1..100),
                                taint: false,
                                addr,
                                stale,
                            },
                        }
                    })
                    .collect();
                Op::Commit(r, writes, batch)
            }),
            56..=59 => m.pick(rng, active).map(Op::Eval),
            // `state mv` (or a `moved` block): a row to another address, maybe a taken one.
            60..=62 => m.pick(rng, active).and_then(|r| {
                let from: Vec<&String> = m.rows.keys().collect();
                let from = from.get(rng.gen_range(0..from.len().max(1)))?.to_string();
                let to = ADDRS[rng.gen_range(0..ADDRS.len())].to_string();
                (from != to).then(|| Op::Move(r, from, to, rng.gen_bool(0.15)))
            }),
            63..=69 => m.pick(rng, |r| r.active() && r.evaled).map(Op::Store),
            70..=77 => m
                .pick(rng, |r| r.active() && (r.covers(WS) || rng2 < 2))
                .map(|r| {
                    let sync = rng.gen_bool(0.5);
                    let (state, moved) = source_state(m, rng);
                    match sync {
                        true => Op::Sync(r, state),
                        false => Op::Import(r, state, moved),
                    }
                }),
            78..=86 => m.pick(rng, active).map(Op::Complete),
            87..=90 => m.pick(rng, active).map(Op::Abandon),
            91..=93 => m
                .pick(rng, |r| r.abandoned && !r.done && !r.locks.is_empty())
                .map(Op::Reap),
            94..=96 if !m.keyed && !m.runs.iter().any(|r| r.live && !r.locks.is_empty()) => {
                Some(Op::KeyChange)
            }
            _ => None,
        };
        if let Some(op) = op {
            return op;
        }
    }
}

/// A newer Terraform state of the model's rows: some changed, dropped, added or moved (the
/// same object at another address), some outputs, maybe a deposed object.
fn source_state(m: &mut Model, rng: &mut StdRng) -> (String, bool) {
    let mut rows: Vec<(String, Value)> = Vec::new();
    let mut moved = false;
    let free: Vec<&str> = ADDRS
        .iter()
        .copied()
        .filter(|a| !m.rows.contains_key(*a))
        .collect();
    let mut free = free.into_iter();
    let current: Vec<(String, Value)> = (m.rows.iter())
        .map(|(a, v)| (a.clone(), v.clone()))
        .collect();
    for (address, a) in current {
        match rng.gen_range(0..10) {
            0 | 1 => {}
            2 => match free.next() {
                Some(to) => {
                    moved = true;
                    rows.push((to.to_string(), a));
                }
                None => rows.push((address, a)),
            },
            3 | 4 => {
                let id = a["id"].as_str().unwrap().to_string();
                rows.push((address, attrs(&id, rng.gen_range(1..100))));
            }
            _ => rows.push((address, a)),
        }
    }
    if let Some(to) = free.next().filter(|_| rng.gen_bool(0.4)) {
        let id = format!("i-{}", m.fresh());
        rows.push((to.to_string(), attrs(&id, rng.gen_range(1..100))));
    }
    let mut outputs = BTreeMap::new();
    for name in ["o1", "o2", "total"] {
        if rng.gen_bool(0.5) {
            let v = json!(format!("{name}-{}", rng.gen_range(0..5))).to_string();
            outputs.insert(name.to_string(), (v, rng.gen_bool(0.5)));
        }
    }
    let deposed: Vec<(String, String)> = match (rows.first(), rng.gen_bool(0.3)) {
        (Some((a, _)), true) => vec![(a.clone(), format!("dep-{}", m.fresh()))],
        _ => Vec::new(),
    };
    m.src_serial += rng.gen_range(1..3);
    (
        tfstate(&m.lineage, m.src_serial, &rows, &outputs, &deposed),
        moved,
    )
}

// ─── One backend under test ──────────────────────────────────────────────────

struct Side {
    name: &'static str,
    b: Arc<dyn StateBackend>,
    raw: Raw,
    ws: String,
    run_ids: HashMap<String, String>,
    lock_ids: HashMap<String, Vec<String>>,
    evals: HashMap<String, (i64, Vec<Out>)>,
    seen: HashMap<(String, i64), Value>,
    serial: i64,
    /// The row versions this side stored (versions follow each backend's serial, which a
    /// sync or import raises once per call on SQLite and once per row and output on
    /// PostgreSQL, so they are compared per side, not between sides).
    versions: BTreeMap<String, i64>,
    /// Whether the last step raised the serial, and the versions at the last dump.
    bumped: bool,
    dumped: BTreeMap<String, i64>,
    /// Runs ended after their lease was gone (see `sqlite_keeps_a_crashed_run_crashed`).
    lost_end: std::collections::HashSet<String>,
    moved_away: std::collections::HashSet<String>,
}

impl Side {
    /// A new workspace `name` holding one output written directly, so it is a workspace with
    /// state that stays plain until `enable` (an empty one is encrypted at its first write
    /// when a key is configured).
    async fn new(name: &'static str, b: Arc<dyn StateBackend>, raw: Raw, ws_name: &str) -> Side {
        let ws = b.create_workspace(ws_name).await.unwrap();
        raw.exec(&format!(
            "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive)
             VALUES ('seed-{ws}', '{ws}', '', 'seed', '\"x\"', {})",
            raw.falsy()
        ))
        .await;
        Side {
            name,
            b,
            raw,
            ws,
            run_ids: HashMap::new(),
            lock_ids: HashMap::new(),
            evals: HashMap::new(),
            seen: HashMap::new(),
            serial: 0,
            versions: BTreeMap::new(),
            bumped: false,
            dumped: BTreeMap::new(),
            lost_end: Default::default(),
            moved_away: Default::default(),
        }
    }

    async fn rows(&self) -> Stored {
        let rows = self
            .b
            .list_resources(&self.ws, &ResourceFilter::default())
            .await
            .unwrap();
        rows.into_iter()
            .map(|r| {
                let a: Value = serde_json::from_str(&r.attributes_json).unwrap();
                (r.address, (r.version, a))
            })
            .collect()
    }

    async fn values(&self) -> Rows {
        let rows = self.rows().await;
        rows.into_iter().map(|(k, (_, a))| (k, a)).collect()
    }

    async fn outputs(&self) -> BTreeMap<String, (String, bool)> {
        let outputs = self.b.list_outputs(&self.ws, None).await.unwrap();
        outputs
            .into_iter()
            .map(|o| (o.output_name, (o.output_value, o.sensitive)))
            .collect()
    }

    fn run_id(&self, r: &MRun) -> Option<String> {
        self.run_ids.get(&r.label).cloned()
    }

    /// Apply `op` (as the model generated it) and say how it ended.
    async fn apply(&mut self, m: &Model, op: &Op) -> Outcome {
        let b = self.b.clone();
        let ws = self.ws.clone();
        match op {
            Op::Begin(r, locks) => {
                let run = &m.runs[*r];
                let got = b.acquire_locks(&ws, locks, &run.holder(), TTL).await;
                let out = classify(&got);
                if let Ok(l) = got {
                    let prov = RunProvenance {
                        holder: run.holder(),
                        ..Default::default()
                    };
                    let id = b.start_run(&ws, "apply", 0, &prov).await.unwrap();
                    self.run_ids.insert(run.label.clone(), id);
                    let ids = l.into_iter().map(|l| l.lock_id).collect();
                    self.lock_ids.insert(run.label.clone(), ids);
                }
                out
            }
            Op::Renew(r) => {
                let ids = self.lock_ids.get(&m.runs[*r].label).cloned().unwrap();
                classify(&b.renew_locks(&ids, TTL).await)
            }
            Op::Expire(r) => {
                self.raw.expire(&ws, &m.runs[*r].holder()).await;
                Outcome::Ok
            }
            Op::Journal(r, addr, id) => {
                let run = &m.runs[*r];
                let op = PendingOp {
                    id: id.clone(),
                    workspace_id: ws.clone(),
                    run_id: self.run_id(run),
                    address: addr.clone(),
                    action: "update".into(),
                    planned_json: Some(json!({"planned": addr}).to_string()),
                    created_at: chrono::Utc::now().to_rfc3339(),
                };
                classify(&b.add_pending_op(&op, &run.holder()).await)
            }
            Op::Commit(r, writes, batch) => {
                let run = &m.runs[*r];
                let run_id = self.run_id(run);
                let mut rows = Vec::new();
                for w in writes {
                    if let W::Put {
                        addr, id, v, taint, ..
                    } = w
                    {
                        let name = addr.split_once('.').unwrap().1;
                        let mut row = ResourceState::new(&ws, "aws_instance", name, addr);
                        row.provider_source = "registry.terraform.io/hashicorp/aws".into();
                        row.status = if *taint { "tainted" } else { "created" }.into();
                        row.attributes_json = attrs(id, *v).to_string();
                        row.sensitive_attrs = vec!["secret".into()];
                        row.schema_version = Some(0);
                        rows.push(row);
                    } else {
                        rows.push(ResourceState::new(
                            &ws,
                            "aws_instance",
                            "x",
                            "aws_instance.x",
                        ));
                    }
                }
                let masked: Vec<String> = writes
                    .iter()
                    .map(|w| match w {
                        W::Put { id, v, .. } => {
                            json!({"id": id, "v": v, "secret": "(sensitive value)"}).to_string()
                        }
                        W::Del { .. } => String::new(),
                    })
                    .collect();
                let changes: Vec<ChangeCommit> = writes
                    .iter()
                    .enumerate()
                    .map(|(i, w)| {
                        let current = self.versions.get(w.addr()).copied();
                        let (write, action) = match w {
                            W::Put { stale, .. } => {
                                let expected = match (current, stale) {
                                    (Some(v), false) => Some(v),
                                    (Some(v), true) => Some(v - 1),
                                    (None, false) => None,
                                    (None, true) => Some(1),
                                };
                                let action = if current.is_some() {
                                    "update"
                                } else {
                                    "create"
                                };
                                (RowWrite::Upsert(&rows[i], expected), action)
                            }
                            W::Del { stale, .. } => {
                                let v = current.unwrap();
                                (RowWrite::Delete(if *stale { v - 1 } else { v }), "delete")
                            }
                        };
                        let clears = match run.ops.iter().find(|(_, a)| a == w.addr()) {
                            Some((id, _)) => JournalClear::Op(id),
                            None => JournalClear::Nothing,
                        };
                        ChangeCommit {
                            workspace_id: &ws,
                            address: w.addr(),
                            run_id: run_id.as_deref(),
                            write,
                            history_action: action,
                            history_attributes: (!masked[i].is_empty())
                                .then_some(masked[i].as_str()),
                            clears,
                            journal: None,
                        }
                    })
                    .collect();
                let holder = run.holder();
                let versions = match (batch, changes.as_slice()) {
                    (false, [one]) => b.commit_change(one, &holder).await.map(|v| vec![v]),
                    _ => {
                        let all: Vec<BatchWrite> =
                            changes.iter().copied().map(BatchWrite::Change).collect();
                        b.commit_batch(&all, &holder).await
                    }
                };
                classify(&versions)
            }
            Op::Eval(r) => {
                let serial = b.workspace_serial(&ws).await.unwrap();
                let rows = self.values().await;
                (self.evals).insert(m.runs[*r].label.clone(), (serial, outputs_of(&rows)));
                Outcome::Ok
            }
            Op::Store(r) => {
                let run = &m.runs[*r];
                let Some((serial, outs)) = self.evals.get(&run.label).cloned() else {
                    return Outcome::NotStored;
                };
                let stored = b
                    .set_outputs_if_serial(&ws, &outs, &run.holder(), serial)
                    .await;
                match stored {
                    Ok(false) => Outcome::NotStored,
                    other => classify(&other),
                }
            }
            Op::Sync(r, state) => {
                let run = &m.runs[*r];
                let id = self.run_id(run);
                classify(&(b.sync_tfstate(&ws, state, id.as_deref(), &run.holder())).await)
            }
            Op::Import(r, state, _) => {
                let run = &m.runs[*r];
                let id = self.run_id(run);
                classify(&(b.import_tfstate(&ws, state, id.as_deref(), &run.holder())).await)
            }
            Op::Complete(r) => {
                let run = &m.runs[*r];
                let (holder, ids) = (run.holder(), self.lock_ids.get(&run.label).cloned());
                let id = self.run_id(run);
                let mut out = Outcome::Ok;
                if run.live {
                    for (op, _) in &run.ops {
                        if classify(&b.remove_pending_op(op, &holder).await) != Outcome::Ok {
                            out = Outcome::Refused;
                        }
                    }
                }
                if let Some(ids) = ids {
                    b.release_locks(&ids).await.unwrap();
                }
                if !run.live {
                    self.lost_end.insert(run.label.clone());
                }
                if let Some(id) = id {
                    let done = match run.live {
                        true => b.complete_run(&id, "succeeded", 0, 0, None, None).await,
                        false => {
                            (b.complete_run(&id, "failed", 0, 0, Some("locks_lost"), None)).await
                        }
                    };
                    // As `finish_run`: a row it may not complete any more, its holder released.
                    if done.is_err() {
                        b.release_holder(&ws, &holder).await.unwrap();
                    }
                }
                out
            }
            Op::Abandon(_) => Outcome::Ok,
            Op::Move(r, from, to, stale) => {
                self.moved_away.insert(from.clone());
                let run = &m.runs[*r];
                let v = self.versions[from];
                let moves = [oxid::state::models::Move {
                    from: from.clone(),
                    to: to.clone(),
                    expected_version: if *stale { v - 1 } else { v },
                    revision: None,
                }];
                classify(&b.move_resources(&ws, &moves, &run.holder()).await)
            }
            Op::Reap(r) => classify(&b.release_holder(&ws, &m.runs[*r].holder()).await.map(drop)),
            Op::KeyChange => {
                let _one = KEY_CHANGE.lock().await;
                classify(&oxid::state::keys::enable(&*b, &ws, None).await)
            }
        }
    }

    /// The invariants of this side after a step.
    async fn check(&mut self, m: &Model) -> Result<(), String> {
        let serial = self.b.workspace_serial(&self.ws).await.unwrap();
        if serial < self.serial {
            return Err(format!("serial went from {} to {serial}", self.serial));
        }
        self.bumped = serial > self.serial;
        self.serial = serial;
        let rows = self.rows().await;
        let mut objects = BTreeMap::new();
        for (address, (version, a)) in &rows {
            let key = (address.clone(), *version);
            match self.seen.get(&key) {
                Some(old) if old != a => {
                    return Err(format!(
                        "{address} version {version} holds {a} after it held {old}"
                    ))
                }
                _ => {
                    self.seen.insert(key, a.clone());
                }
            }
            if let Some(other) = objects.insert(a["id"].to_string(), address) {
                return Err(format!("object {} at {other} and {address}", a["id"]));
            }
        }
        let values: Rows = rows
            .iter()
            .map(|(k, (_, a))| (k.clone(), a.clone()))
            .collect();
        if values != m.rows {
            return Err(format!("rows {values:?}, the model's {:?}", m.rows));
        }
        let versions: BTreeMap<String, i64> =
            rows.iter().map(|(k, (v, _))| (k.clone(), *v)).collect();
        if versions != self.versions {
            return Err(format!(
                "row versions {versions:?}, those written {:?}",
                self.versions
            ));
        }
        let outputs = self.outputs().await;
        if outputs != m.outputs {
            return Err(format!("outputs {outputs:?}, the model's {:?}", m.outputs));
        }
        let journal = self
            .raw
            .rows(&format!(
                "SELECT p.address, p.action, r.status, r.error_code FROM pending_ops p
                 LEFT JOIN runs r ON r.id = p.run_id WHERE p.workspace_id = '{}'",
                self.ws
            ))
            .await;
        for row in journal {
            let (action, status, code) = (row[1].as_deref(), row[2].as_deref(), row[3].as_deref());
            let object = matches!(action, Some("deposed" | "replace-destroy"));
            let owned = matches!(
                (status, code),
                (Some("running" | "crashed"), _) | (Some("failed"), Some("locks_lost"))
            );
            if !object && !owned {
                return Err(format!(
                    "journal row {row:?} belongs to no live or crashed run"
                ));
            }
        }
        Ok(())
    }

    /// Everything stored for the workspace, ids and times left out, run ids as the model's.
    async fn dump(&mut self) -> Vec<String> {
        let label = |id: &Option<String>| -> String {
            let Some(id) = id else { return "-".into() };
            (self.run_ids.iter())
                .find(|(_, v)| *v == id)
                .map(|(k, _)| k.clone())
                .unwrap_or_else(|| "?".into())
        };
        let holder = |h: &Option<String>| -> String {
            match h.as_deref() {
                Some(h) if h == process_holder() => "key-change".into(),
                Some(h) => h.to_string(),
                None => "-".into(),
            }
        };
        let w = (self.b.list_workspaces().await.unwrap())
            .into_iter()
            .find(|w| w.id == self.ws)
            .unwrap();
        // A lineage of its own is random; an adopted one is the source's.
        let lineage = match w.lineage.starts_with("l-") {
            true => w.lineage.as_str(),
            false => "own",
        };
        let mut out = vec![format!(
            "workspace bumped={} lineage={lineage}",
            self.bumped
        )];
        let resources = self
            .b
            .list_resources(&self.ws, &ResourceFilter::default())
            .await
            .unwrap();
        let versions = resources
            .iter()
            .map(|r| (r.address.clone(), r.version))
            .collect();
        for r in resources {
            let mut marks = r.sensitive_attrs.clone();
            marks.sort();
            let changed = self.dumped.get(&r.address) != Some(&r.version);
            out.push(format!(
                "resource {} changed={changed} {} {} {} {:?} {}",
                r.address,
                r.status,
                r.provider_source,
                r.attributes_json,
                marks,
                r.schema_version.unwrap_or(-1)
            ));
        }
        for o in self.b.list_outputs(&self.ws, None).await.unwrap() {
            out.push(format!(
                "output {} {} sensitive={} type={:?}",
                o.output_name, o.output_value, o.sensitive, o.output_type
            ));
        }
        self.dumped = versions;
        let ws = &self.ws.clone();
        let mut more = Vec::new();
        // History as read, values opened, of the addresses holding a row now. Not of one a row
        // was ever moved away from: PostgreSQL still shows the moved row's earlier history
        // there (and at its new address, through `moved_from`), SQLite only at the new one.
        let holding: Vec<String> = self.dumped.keys().cloned().collect();
        for address in holding.iter().filter(|a| !self.moved_away.contains(*a)) {
            let rows = self
                .b
                .get_resource_history(ws, address, 10_000)
                .await
                .unwrap();
            for h in rows {
                // SQLite records no run on an import's history
                // (`sqlite_import_history_names_its_run`, ignored until fixed).
                let run = match h.action.as_str() {
                    "import" => "-".to_string(),
                    _ => label(&h.run_id),
                };
                more.push(format!(
                    "history {address} {} {run} {}",
                    h.action,
                    h.attributes_json.as_deref().unwrap_or("-")
                ));
            }
        }
        let q = format!(
            "SELECT p.address, p.action, p.run_id, r.status FROM pending_ops p
             LEFT JOIN runs r ON r.id = p.run_id WHERE p.workspace_id = '{ws}'"
        );
        for r in self.raw.rows(&q).await {
            // Not those of crashed runs, which a later write at the address ends (#118): on
            // PostgreSQL a sync's and a move's too, on SQLite only a commit's
            // (`sqlite_sync_ends_crashed_runs_journal_rows`, ignored until fixed). Nor those of a
            // run completed after its lease went, which PostgreSQL keeps crashed and SQLite
            // records failed.
            let crashed = r[3].as_deref() == Some("crashed");
            if crashed || self.lost_end.contains(&label(&r[2])) {
                continue;
            }
            more.push(format!(
                "journal {} {} {}",
                r[0].as_deref().unwrap_or("-"),
                r[1].as_deref().unwrap_or("-"),
                label(&r[2])
            ));
        }
        let q = format!(
            "SELECT id, status, error_code, CAST(completed_at IS NULL AS TEXT) FROM runs WHERE workspace_id = '{ws}'"
        );
        for r in self.raw.rows(&q).await {
            let open = matches!(r[3].as_deref(), Some("1" | "true"));
            let run = label(&r[0]);
            let (status, code) = (
                r[1].as_deref().unwrap_or("-"),
                r[2].as_deref().unwrap_or("-"),
            );
            // A crashed run completed after all: SQLite records the completion, PostgreSQL
            // keeps it crashed (`sqlite_keeps_a_crashed_run_crashed`, ignored until fixed).
            let ended = self.lost_end.contains(&run)
                && matches!(
                    (status, code),
                    ("failed", "locks_lost") | ("crashed", "unlocked")
                );
            match ended {
                true => more.push(format!("run {run} ended after its lease")),
                false => more.push(format!("run {run} {status} {code} open={open}")),
            }
        }
        let q = format!(
            "SELECT resource_address, locked_by FROM resource_locks WHERE workspace_id = '{ws}'"
        );
        for r in self.raw.rows(&q).await {
            more.push(format!(
                "lock {} {}",
                r[0].as_deref().unwrap_or("-"),
                holder(&r[1])
            ));
        }
        more.sort();
        out.extend(more);
        out
    }
}

/// What the model expects of `op` (`None`: not predicted, only compared between backends).
fn expect(m: &Model, op: &Op) -> Option<Outcome> {
    let run = |r: &usize| &m.runs[*r];
    Some(match op {
        Op::Begin(_, locks) if m.conflicts(locks) => Outcome::LockHeld,
        Op::Renew(r) if !run(r).live || run(r).locks.is_empty() => Outcome::LocksLost,
        Op::Journal(r, addr, _) if !run(r).covers(addr) => Outcome::NotLocked,
        Op::Commit(r, writes, _) => {
            if writes.iter().any(|w| !run(r).covers(w.addr())) {
                Outcome::NotLocked
            } else if writes.iter().any(W::stale) {
                Outcome::Stale
            } else {
                Outcome::Ok
            }
        }
        // Not stored; PostgreSQL compares the serial first, and says so without NotLocked.
        Op::Move(r, from, to, stale) => {
            if !(run(r).covers(from) && run(r).covers(to)) {
                Outcome::NotLocked
            } else if *stale || m.rows.contains_key(to) {
                Outcome::Stale
            } else {
                Outcome::Ok
            }
        }
        Op::Store(r) if !(run(r).live && !run(r).locks.is_empty()) => Outcome::NotStored,
        // Stored or not depends on the serial, read on each side.
        Op::Store(_) => return None,
        Op::Sync(r, _) | Op::Import(r, _, _) if !run(r).covers(WS) => Outcome::NotLocked,
        Op::Import(_, _, true) => Outcome::Refused,
        // The run's journal rows may already be gone (another run ended them, #118).
        Op::Complete(_) => return None,
        _ => Outcome::Ok,
    })
}

/// The model after `op` ended as `out` (the same on every side).
fn advance(m: &mut Model, op: &Op, out: &Outcome) {
    let ok = *out == Outcome::Ok;
    match op {
        Op::Begin(r, locks) => match ok {
            true => {
                m.reclaim();
                m.runs[*r].locks = locks.clone();
            }
            // Never started: as if it had not been.
            false => m.runs[*r].done = true,
        },
        Op::Renew(r) if !ok => m.runs[*r].live = false,
        Op::Expire(r) => m.runs[*r].live = false,
        Op::Journal(r, addr, id) if ok => m.runs[*r].ops.push((id.clone(), addr.clone())),
        Op::Complete(r) => {
            let run = &mut m.runs[*r];
            run.done = true;
            run.locks.clear();
        }
        Op::Abandon(r) => m.runs[*r].abandoned = true,
        Op::Eval(r) => {
            m.runs[*r].evaled = true;
            m.last_eval = Some(*r);
        }
        Op::Reap(r) => m.runs[*r].locks.clear(),
        Op::KeyChange if ok => {
            m.keyed = true;
            m.reclaim();
        }
        _ => {}
    }
}

fn source_outputs(state: &Value) -> BTreeMap<String, (String, bool)> {
    (state["outputs"].as_object().unwrap().iter())
        .map(|(k, o)| {
            let sensitive = o["sensitive"].as_bool().unwrap();
            (k.clone(), (o["value"].to_string(), sensitive))
        })
        .collect()
}

/// What each operation that ended `Ok` promises, checked on every side; then the model takes
/// its rows and outputs.
async fn settle(m: &mut Model, sides: &mut [Side], op: &Op, out: &Outcome) -> Result<(), String> {
    if *out != Outcome::Ok {
        return Ok(());
    }
    for side in sides.iter_mut() {
        (settle_side(m, side, op).await).map_err(|e| format!("{}: {e}", side.name))?;
    }
    match op {
        Op::Commit(r, writes, _) => {
            for w in writes {
                match w {
                    W::Put { addr, id, v, .. } => {
                        m.rows.insert(addr.clone(), attrs(id, *v));
                    }
                    W::Del { addr, .. } => {
                        m.rows.remove(addr);
                    }
                }
                // The commit ended the first of its journal rows there (`JournalClear::Op`).
                let ops = &mut m.runs[*r].ops;
                if let Some(i) = ops.iter().position(|(_, a)| a == w.addr()) {
                    ops.remove(i);
                }
            }
        }
        Op::Move(_, from, to, _) => {
            let a = m.rows.remove(from).unwrap();
            m.rows.insert(to.clone(), a);
        }
        Op::Store(r) => {
            for (name, value, sensitive, _) in &sides[0].evals[&m.runs[*r].label].1 {
                m.outputs.insert(name.clone(), (value.clone(), *sensitive));
            }
        }
        Op::Sync(_, state) | Op::Import(_, state, _) => {
            let state: Value = serde_json::from_str(state).unwrap();
            match matches!(op, Op::Sync(..)) {
                true => m.outputs = source_outputs(&state),
                false => m.outputs.extend(source_outputs(&state)),
            }
            m.rows = sides[0].values().await;
        }
        _ => {}
    }
    Ok(())
}

async fn settle_side(m: &Model, side: &mut Side, op: &Op) -> Result<(), String> {
    let rows = side.rows().await;
    match op {
        Op::Commit(_, writes, _) => {
            for w in writes {
                match w {
                    W::Put { addr, id, v, .. } => {
                        let (version, a) = rows.get(addr).ok_or(format!("{addr} not written"))?;
                        if *a != attrs(id, *v) {
                            return Err(format!("{addr} holds {a}"));
                        }
                        if side.versions.get(addr).is_some_and(|old| old >= version) {
                            return Err(format!("{addr} version {version} did not grow"));
                        }
                        side.versions.insert(addr.clone(), *version);
                    }
                    W::Del { addr, .. } => {
                        side.versions.remove(addr);
                    }
                }
            }
        }
        Op::Move(_, from, to, _) => {
            let old = side.versions.remove(from).unwrap();
            let (v, _) = rows.get(to).ok_or(format!("{from} not moved to {to}"))?;
            if *v <= old {
                return Err(format!("{to} moved at version {v}, from {old}"));
            }
            side.versions.insert(to.clone(), *v);
        }
        Op::Store(r) => {
            let (_, outs) = &side.evals[&m.runs[*r].label];
            let values = rows
                .iter()
                .map(|(k, (_, a))| (k.clone(), a.clone()))
                .collect();
            let now = outputs_of(&values);
            if *outs != now {
                return Err(format!("outputs {outs:?} stored, the rows give {now:?}"));
            }
        }
        Op::Sync(_, state) | Op::Import(_, state, _) => {
            let state: Value = serde_json::from_str(state).unwrap();
            let outputs = side.outputs().await;
            let mut wanted = BTreeMap::new();
            for r in state["resources"].as_array().unwrap() {
                let address = format!("aws_instance.{}", r["name"].as_str().unwrap());
                wanted.insert(address, r["instances"][0]["attributes"].clone());
            }
            let source = source_outputs(&state);
            let deposed = (state["resources"].as_array().unwrap().iter())
                .flat_map(|r| r["instances"].as_array().unwrap().iter())
                .filter(|i| i.get("deposed").is_some())
                .count();
            let q = format!(
                "SELECT id FROM pending_ops WHERE workspace_id = '{}' AND action = 'deposed'",
                side.ws
            );
            let journaled = side.raw.rows(&q).await.len();
            if matches!(op, Op::Sync(..)) {
                let got: Rows = rows
                    .iter()
                    .map(|(k, (_, a))| (k.clone(), a.clone()))
                    .collect();
                if got != wanted {
                    return Err(format!("synced rows {got:?}, the state's {wanted:?}"));
                }
                if outputs != source {
                    return Err(format!(
                        "synced outputs {outputs:?}, the state's {source:?}"
                    ));
                }
                if journaled != deposed {
                    return Err(format!(
                        "{journaled} deposed journaled, the state has {deposed}"
                    ));
                }
            } else {
                for (address, a) in &m.rows {
                    let kept = (rows.get(address))
                        .is_some_and(|(v, b)| b == a && side.versions.get(address) == Some(v));
                    if !kept {
                        return Err(format!("import changed {address}"));
                    }
                }
                for (address, a) in &wanted {
                    let got = &rows
                        .get(address)
                        .ok_or(format!("{address} not imported"))?
                        .1;
                    if !m.rows.contains_key(address) && got != a {
                        return Err(format!("{address} imported as {got}"));
                    }
                }
                for (name, o) in &source {
                    if outputs.get(name) != Some(o) {
                        return Err(format!(
                            "output {name} imported as {:?}, the state's {o:?}",
                            outputs.get(name)
                        ));
                    }
                }
                if journaled < deposed {
                    return Err(format!(
                        "{journaled} deposed journaled, the state has {deposed}"
                    ));
                }
            }
            side.versions = rows.iter().map(|(k, (v, _))| (k.clone(), *v)).collect();
        }
        _ => {}
    }
    Ok(())
}

/// How the generated steps ended, by operation (printed: a model that never reaches a case
/// tests nothing).
static TALLY: std::sync::Mutex<BTreeMap<String, usize>> = std::sync::Mutex::new(BTreeMap::new());

/// One generated case on every side, in lockstep.
async fn case(seed: u64, steps: u64, sides: &mut [Side]) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut m = Model {
        lineage: format!("l-{seed}-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    };
    m.outputs.insert("seed".into(), ("\"x\"".into(), false));
    let mut log = Vec::new();
    for step in 0..steps {
        let op = gen(&mut m, &mut rng);
        log.push(format!("{step}: {op:?}"));
        let want = expect(&m, &op);
        let mut outs = Vec::new();
        let mut errors = Vec::new();
        for s in sides.iter_mut() {
            LAST_ERROR.with(|l| l.borrow_mut().clear());
            outs.push(s.apply(&m, &op).await);
            errors.push(LAST_ERROR.with(|l| l.borrow().clone()));
        }
        if matches!(op, Op::Store(_)) {
            for o in outs.iter_mut().filter(|o| **o == Outcome::NotLocked) {
                *o = Outcome::NotStored;
            }
        }
        // An import both unfenced and refused for a moved object: PostgreSQL says the second,
        // SQLite the first (nothing is written either way).
        if let (Op::Import(_, _, true), Some(Outcome::NotLocked)) = (&op, &want) {
            for o in outs.iter_mut().filter(|o| **o == Outcome::Refused) {
                *o = Outcome::NotLocked;
            }
        }
        let tail = || log[log.len().saturating_sub(8)..].join("\n  ");
        for (s, o) in sides.iter().zip(&outs) {
            if outs[0] != *o {
                return Err(format!(
                    "{} ended {o:?}, {} {:?} ({errors:?}), after\n  {}",
                    s.name,
                    sides[0].name,
                    outs[0],
                    tail()
                ));
            }
            if want.as_ref().is_some_and(|w| w != o) {
                return Err(format!(
                    "{}: {o:?}, the model expects {want:?} ({errors:?}), after\n  {}",
                    s.name,
                    tail()
                ));
            }
        }
        if let Op::Eval(r) = &op {
            let label = &m.runs[*r].label;
            if sides
                .iter()
                .any(|s| s.evals[label].1 != sides[0].evals[label].1)
            {
                return Err(format!(
                    "the backends evaluate outputs differently: {}",
                    tail()
                ));
            }
        }
        let kind = format!("{op:?}");
        let kind = kind.split('(').next().unwrap();
        *TALLY
            .lock()
            .unwrap()
            .entry(format!("{kind} {:?}", outs[0]))
            .or_default() += 1;
        advance(&mut m, &op, &outs[0]);
        settle(&mut m, sides, &op, &outs[0])
            .await
            .map_err(|e| format!("{e}, after\n  {}", tail()))?;
        for s in sides.iter_mut() {
            s.check(&m)
                .await
                .map_err(|e| format!("{}: {e}, after\n  {}", s.name, tail()))?;
        }
        if std::env::var_os("OXID_TEST_STATE_MODEL_TRACE").is_some() {
            let serials: Vec<i64> = sides.iter().map(|s| s.serial).collect();
            let kind = format!("{op:?}");
            eprintln!(
                "{step}: {} -> {:?} serials {serials:?}",
                &kind[..kind.len().min(90)],
                outs[0]
            );
        }
        if sides.len() > 1 {
            // An import that adds nothing raises the serial on SQLite only.
            if matches!(op, Op::Import(..)) {
                sides.iter_mut().for_each(|s| s.bumped = false);
            }
            let a = sides[0].dump().await;
            let b = sides[1].dump().await;
            if a != b {
                let only_a: Vec<&String> = a.iter().filter(|l| !b.contains(l)).collect();
                let only_b: Vec<&String> = b.iter().filter(|l| !a.contains(l)).collect();
                return Err(format!(
                    "the dumps differ: {} only {only_a:#?}, {} only {only_b:#?}, after\n  {}",
                    sides[0].name,
                    sides[1].name,
                    tail()
                ));
            }
        }
    }
    Ok(())
}

async fn sqlite(dir: &Path) -> (Arc<dyn StateBackend>, Raw) {
    let path = dir.join("oxid.db");
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    (Arc::new(b), Raw::Sqlite(path))
}

/// #47 and #81: generated cases on SQLite, and in lockstep on PostgreSQL when
/// `OXID_TEST_PG_URL` is set (under CI it must be: see `common::pg_url`), every dump compared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn state_backends_keep_the_model() {
    setup();
    let dir = tempfile::tempdir().unwrap();
    let pg = common::pg_url().map(|url| PgSchema::new(&url, "model"));
    let (sb, sraw) = sqlite(dir.path()).await;
    let pgb: Option<(Arc<dyn StateBackend>, sqlx::PgPool)> = match &pg {
        Some(s) => Some((Arc::new(s.backend().await), s.pool().await)),
        None => None,
    };
    let steps = env_num("OXID_TEST_STATE_MODEL_STEPS", 50);
    let mut failures = Vec::new();
    let started = std::time::Instant::now();
    let seeds = seeds(12);
    for seed in &seeds {
        let name = format!("c{seed}");
        let mut sides = vec![Side::new("sqlite", sb.clone(), clone_raw(&sraw), &name).await];
        if let Some((b, pool)) = &pgb {
            sides.push(Side::new("postgres", b.clone(), Raw::Pg(pool.clone()), &name).await);
        }
        if let Err(e) = case(*seed, steps, &mut sides).await {
            failures.push(format!("seed {seed}: {e}"));
        }
    }
    eprintln!(
        "{} cases of {steps} steps on {} in {:?}",
        seeds.len(),
        if pg.is_some() {
            "SQLite and PostgreSQL"
        } else {
            "SQLite"
        },
        started.elapsed()
    );
    eprintln!("steps: {:?}", TALLY.lock().unwrap());
    report(failures);
}

fn clone_raw(r: &Raw) -> Raw {
    match r {
        Raw::Sqlite(p) => Raw::Sqlite(p.clone()),
        Raw::Pg(p) => Raw::Pg(p.clone()),
    }
}

/// #47, the re-encryption fence (#56): while a key change holds a batch between its read and
/// its write, its lease may run out (or not) and another run try to write a row. The row the
/// other run wrote stays as written; the key change fails when its lease went, and a resumed
/// one then finishes with every row as the model has it. PostgreSQL only: SQLite writes a
/// batch in the transaction that read it (`sqlite_reseal_fence_test` covers its fence).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_key_change_interleavings() {
    setup();
    let Some(url) = common::pg_url() else { return };
    let schema = PgSchema::new(&url, "reseal");
    let pool = schema.pool().await;
    let mut failures = Vec::new();
    for seed in seeds(4) {
        if let Err(e) = interleaving(seed, &schema, &pool).await {
            failures.push(format!("seed {seed}: {e}"));
        }
    }
    report(failures);
}

async fn interleaving(seed: u64, schema: &PgSchema, pool: &sqlx::PgPool) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(seed ^ 0x6b6579);
    let b: Arc<dyn StateBackend> = Arc::new(schema.backend().await);
    let name = format!("k{seed}");
    let mut side = Side::new("postgres", b.clone(), Raw::Pg(pool.clone()), &name).await;
    let ws = side.ws.clone();
    let mut m = Model::default();
    m.outputs.insert("seed".into(), ("\"x\"".into(), false));
    // Rows written by a first run.
    let writer = MRun {
        label: "w".into(),
        locks: vec![WS.into()],
        live: true,
        abandoned: false,
        done: false,
        ops: Vec::new(),
        evaled: false,
    };
    m.runs.push(writer);
    let n = rng.gen_range(1..=ADDRS.len());
    let first = Op::Begin(0, vec![WS.into()]);
    side.apply(&m, &first).await;
    let writes: Vec<W> = (0..n)
        .map(|i| W::Put {
            addr: ADDRS[i].into(),
            stale: false,
            id: format!("i-{i}"),
            v: 1,
            taint: false,
        })
        .collect();
    let commit = Op::Commit(0, writes, true);
    if side.apply(&m, &commit).await != Outcome::Ok {
        return Err("setup commit failed".into());
    }
    settle(
        &mut m,
        std::slice::from_mut(&mut side),
        &commit,
        &Outcome::Ok,
    )
    .await?;
    side.apply(&m, &Op::Complete(0)).await;
    advance(&mut m, &Op::Complete(0), &Outcome::Ok);

    // Another run (another process: its own connection), connected beforehand.
    let other_b: Arc<dyn StateBackend> = Arc::new(schema.backend().await);
    let mut other = Side {
        name: "other",
        b: other_b,
        raw: Raw::Pg(pool.clone()),
        ws: ws.clone(),
        run_ids: HashMap::new(),
        lock_ids: HashMap::new(),
        evals: HashMap::new(),
        seen: HashMap::new(),
        serial: 0,
        versions: side.versions.clone(),
        bumped: false,
        dumped: BTreeMap::new(),
        lost_end: Default::default(),
        moved_away: Default::default(),
    };
    // The key change, paused between its first batch's read and write. On a thread and
    // runtime of its own, as another process: the pause blocks its thread.
    let _one = KEY_CHANGE.lock().await;
    let (url, name) = (schema.url.clone(), schema.name.clone());
    let kws = ws.clone();
    let change = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let b = PostgresBackend::connect(&url, &name).await?;
            oxid::state::keys::enable(&b, &kws, None).await
        })
    });
    let held =
        format!("SELECT CAST(count(*) AS TEXT) FROM resource_locks WHERE workspace_id = '{ws}'");
    let start = std::time::Instant::now();
    while side.raw.rows(&held).await[0][0].as_deref() == Some("0") {
        if start.elapsed().as_secs() > 20 {
            return Err("the key change never took its lock".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // Its read is done well before this, its write a second after the read.
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let expired = rng.gen_bool(0.6);
    if expired {
        side.raw.expire(&ws, process_holder()).await;
    }
    let addr = ADDRS[rng.gen_range(0..n)].to_string();
    m.runs.push(MRun {
        label: "o".into(),
        locks: Vec::new(),
        live: true,
        abandoned: false,
        done: false,
        ops: Vec::new(),
        evaled: false,
    });
    let begin = Op::Begin(1, vec![addr.clone()]);
    let got = other.apply(&m, &begin).await;
    let want = if expired {
        Outcome::Ok
    } else {
        Outcome::LockHeld
    };
    if got != want {
        return Err(format!("the other run's lock: {got:?}, expected {want:?}"));
    }
    if got == Outcome::Ok {
        m.runs[1].locks = vec![addr.clone()];
        let id = m.rows[&addr]["id"].as_str().unwrap().to_string();
        let put = Op::Commit(
            1,
            vec![W::Put {
                addr: addr.clone(),
                stale: false,
                id,
                v: 2,
                taint: false,
            }],
            false,
        );
        let out = other.apply(&m, &put).await;
        if out != Outcome::Ok {
            return Err(format!("the other run's write: {out:?}"));
        }
        settle(&mut m, std::slice::from_mut(&mut other), &put, &out).await?;
        side.versions = other.versions.clone();
        other.apply(&m, &Op::Complete(1)).await;
    }
    let changed = tokio::task::spawn_blocking(move || change.join().unwrap())
        .await
        .unwrap();
    // What is stored now, read by a new process.
    let fresh = |side: &Side| Side {
        name: "reader",
        b: side.b.clone(),
        raw: Raw::Pg(pool.clone()),
        ws: side.ws.clone(),
        run_ids: HashMap::new(),
        lock_ids: HashMap::new(),
        evals: HashMap::new(),
        seen: HashMap::new(),
        serial: 0,
        versions: side.versions.clone(),
        bumped: false,
        dumped: BTreeMap::new(),
        lost_end: Default::default(),
        moved_away: Default::default(),
    };
    let mut reader = fresh(&side);
    reader.b = Arc::new(schema.backend().await);
    reader.check(&m).await?;
    if changed.is_ok() == expired {
        return Err(format!(
            "lease {}: the key change ended {:?}",
            if expired { "lost" } else { "kept" },
            changed.map(|r| r.rows).map_err(|e| format!("{e:#}"))
        ));
    }
    if !expired {
        return Ok(());
    }
    // Resumed with nothing in between: it finishes, and every row is still the model's.
    oxid::state::keys::enable(&*reader.b, &ws, None)
        .await
        .map_err(|e| format!("the resumed key change: {e:#}"))?;
    let sealed = side
        .raw
        .rows(&format!(
            "SELECT CAST(count(*) AS TEXT) FROM resources WHERE workspace_id = '{ws}'
               AND strpos(attributes_json::text, 'oxenc:1:') = 0"
        ))
        .await;
    if sealed[0][0].as_deref() != Some("0") {
        return Err(format!("rows left unsealed: {sealed:?}"));
    }
    let mut reader = fresh(&side);
    reader.b = Arc::new(schema.backend().await);
    reader.check(&m).await?;
    Ok(())
}

// ─── New bugs the differential found (ignored until fixed) ────────────────────

/// SQLite lets a crashed run be completed, and the crash disappears from run history:
/// `complete_run` updates the row whatever its status. PostgreSQL completes only a running run
/// (#120). Found by `state_backends_keep_the_model` (seed 9): a run whose lease expired and was
/// reclaimed ends `failed` on SQLite and stays `crashed` on PostgreSQL.
#[tokio::test]
#[ignore = "new bug: SQLite complete_run overwrites a crashed run (PostgreSQL refuses, #120)"]
async fn sqlite_keeps_a_crashed_run_crashed() {
    let dir = tempfile::tempdir().unwrap();
    let (b, _) = sqlite(dir.path()).await;
    let ws = b.create_workspace("ws").await.unwrap();
    let prov = RunProvenance {
        holder: "gone".into(),
        ..Default::default()
    };
    let run = b.start_run(&ws, "apply", 0, &prov).await.unwrap();
    b.release_holder(&ws, "gone").await.unwrap();
    let completed = b.complete_run(&run, "succeeded", 0, 0, None, None).await;
    let status = &b.get_runs(&ws, &[run]).await.unwrap()[0].status;
    assert!(completed.is_err() && status == "crashed", "{status}");
}

/// SQLite records an import's history rows without the import's run (`insert_history(..,
/// None)` in `import_tfstate`); PostgreSQL records the run, as both do for sync. Found by
/// `state_backends_keep_the_model` (seed 1).
#[tokio::test]
#[ignore = "new bug: SQLite import_tfstate drops run_id from its history rows"]
async fn sqlite_import_history_names_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let (b, raw) = sqlite(dir.path()).await;
    let ws = b.create_workspace("ws").await.unwrap();
    let holder = "importer";
    b.acquire_locks(&ws, &[WS.to_string()], holder, TTL)
        .await
        .unwrap();
    let prov = RunProvenance {
        holder: holder.into(),
        ..Default::default()
    };
    let run = b.start_run(&ws, "import", 0, &prov).await.unwrap();
    let rows = [("aws_instance.a".to_string(), attrs("i-1", 1))];
    let state = tfstate("l-import", 1, &rows, &BTreeMap::new(), &[]);
    b.import_tfstate(&ws, &state, Some(&run), holder)
        .await
        .unwrap();
    let q = "SELECT run_id FROM resource_history WHERE action = 'import'";
    assert_eq!(raw.rows(q).await, vec![vec![Some(run)]]);
}

/// On SQLite a sync leaves the update and delete journal rows that crashed runs left at the
/// addresses it writes; PostgreSQL ends them, as a commit there does on both (#118), so plans
/// stop reporting a pending update the sync reconciled. (A move, `move_resources`, differs the
/// same way.) Found by `state_backends_keep_the_model` (seed 1126).
#[tokio::test]
#[ignore = "new bug: SQLite sync_tfstate and move_resources keep crashed runs' journal rows"]
async fn sqlite_sync_ends_crashed_runs_journal_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (b, raw) = sqlite(dir.path()).await;
    let ws = b.create_workspace("ws").await.unwrap();
    let all = [WS.to_string()];
    let gone = "gone";
    b.acquire_locks(&ws, &all, gone, TTL).await.unwrap();
    let prov = |holder: &str| RunProvenance {
        holder: holder.into(),
        ..Default::default()
    };
    let run = b.start_run(&ws, "apply", 1, &prov(gone)).await.unwrap();
    let op = PendingOp {
        id: "op-1".into(),
        workspace_id: ws.clone(),
        run_id: Some(run),
        address: "aws_instance.a".into(),
        action: "update".into(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    b.add_pending_op(&op, gone).await.unwrap();
    b.release_holder(&ws, gone).await.unwrap();
    let syncer = "syncer";
    b.acquire_locks(&ws, &all, syncer, TTL).await.unwrap();
    let sync = b.start_run(&ws, "sync", 0, &prov(syncer)).await.unwrap();
    let rows = [("aws_instance.a".to_string(), attrs("i-1", 1))];
    let state = tfstate("l-sync", 1, &rows, &BTreeMap::new(), &[]);
    b.sync_tfstate(&ws, &state, Some(&sync), syncer)
        .await
        .unwrap();
    let left = raw.rows("SELECT action FROM pending_ops").await;
    assert!(left.is_empty(), "{left:?}");
}
