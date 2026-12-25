//! The stale-branch guard's verdict (`src/revision.rs`) against an oracle (#50). Random commit
//! graphs (work on branches, merges, squash merges, rebases with fresh commit times, reverts to
//! older states, same-second commits, branches never fetched) are kept in memory with what each
//! commit integrated, viewed as a full, depth-1 or partial clone with low history limits, and
//! the verdict is computed through `revision::History` without git. A smaller set is written
//! as real repositories and cloned, and git's verdict must equal the model's.
//!
//! Cases come from seeded `rand` (a dev-dependency already, so no property-testing crate is
//! added); failing seeds are appended to `tests/fixtures/revision/seeds.txt`, which every run
//! replays first. `OXID_TEST_MODEL_CASES` sets the number of generated cases (10000),
//! `OXID_TEST_MODEL_SEED` the first seed (0).

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::process::Command;

use oxid::revision::{guard_with, Checker, Current, History, Item, Kind, Verdict};
use oxid::state::models::{Revision, RunWriter};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use sha2::{Digest, Sha256};

// ─── The model ───

#[derive(Clone, Debug)]
struct Commit {
    parents: Vec<usize>,
    /// The configuration: one file per change id (`infra/c<id>.tf`); 0 is always there.
    cfg: BTreeSet<u32>,
    /// A file outside the configuration (`other/o.txt`).
    other: u32,
    time: i64,
    /// Itself and its ancestors.
    ancestors: BTreeSet<usize>,
    /// The commits whose changes it holds: its ancestors, and what it squashed or rebased.
    seen: BTreeSet<usize>,
}

#[derive(Clone, Debug)]
struct Graph {
    commits: Vec<Commit>,
    /// The writer's commit and its run's start.
    w: usize,
    written: i64,
    /// This run's commit.
    c: usize,
}

fn id(i: usize) -> String {
    format!("{:040x}", i + 1)
}

fn index(s: &str) -> Option<usize> {
    usize::from_str_radix(s, 16).ok()?.checked_sub(1)
}

fn cfg_file(x: u32) -> (String, String) {
    (format!("infra/c{x}.tf"), format!("# {x}\n"))
}

/// The configuration hash oxid gives these files (21.4 step 6).
fn cfg_hash(cfg: &BTreeSet<u32>) -> String {
    let mut files: Vec<(String, String)> = cfg.iter().map(|x| cfg_file(*x)).collect();
    files.sort();
    let mut h = Sha256::new();
    for (path, data) in files {
        h.update(path.as_bytes());
        h.update([0]);
        h.update((data.len() as u64).to_le_bytes());
        h.update(data.as_bytes());
    }
    hex::encode(h.finalize())
}

fn tree(c: &Commit) -> String {
    let mut h = Sha256::new();
    h.update(cfg_hash(&c.cfg));
    h.update(c.other.to_le_bytes());
    hex::encode(h.finalize())[..40].to_string()
}

/// One change merged three ways: what changed on one side since `base` wins.
fn three_way<T: Ord + Copy>(base: &BTreeSet<T>, a: &BTreeSet<T>, b: &BTreeSet<T>) -> BTreeSet<T> {
    (base.iter().chain(a).chain(b))
        .copied()
        .filter(|x| {
            let (ia, ib, i0) = (a.contains(x), b.contains(x), base.contains(x));
            // The side that changed it, else the other (the same when neither did).
            if ia != i0 {
                ia
            } else {
                ib
            }
        })
        .collect()
}

struct Gen {
    rng: StdRng,
    commits: Vec<Commit>,
    heads: Vec<usize>,
    clock: i64,
    next: u32,
}

impl Gen {
    fn tick(&mut self) -> i64 {
        // The same second as the last event, or a later one.
        self.clock += self.rng.gen_range(0..=2);
        self.clock
    }

    fn push(
        &mut self,
        parents: Vec<usize>,
        cfg: BTreeSet<u32>,
        other: u32,
        also: &[usize],
    ) -> usize {
        let i = self.commits.len();
        let mut ancestors = BTreeSet::from([i]);
        let mut seen = BTreeSet::from([i]);
        for p in &parents {
            ancestors.extend(&self.commits[*p].ancestors);
            seen.extend(&self.commits[*p].seen);
        }
        for a in also {
            seen.extend(&self.commits[*a].seen);
        }
        let time = self.tick();
        self.commits.push(Commit {
            parents,
            cfg,
            other,
            time,
            ancestors,
            seen,
        });
        i
    }

    fn merge_base(&self, a: usize, b: usize) -> usize {
        let common = self.commits[a]
            .ancestors
            .intersection(&self.commits[b].ancestors);
        *common.max().expect("one root")
    }

    fn work(&mut self, branch: usize) {
        let head = self.heads[branch];
        let h = self.commits[head].clone();
        let mut cfg = h.cfg.clone();
        let mut other = h.other;
        match self.rng.gen_range(0..10) {
            0..=4 => {
                cfg.insert(self.next);
                self.next += 1;
            }
            5 | 6 => {
                let removable: Vec<u32> = cfg.iter().copied().filter(|x| *x != 0).collect();
                match removable.is_empty() {
                    true => other = self.rng.gen(),
                    false => {
                        cfg.remove(&removable[self.rng.gen_range(0..removable.len())]);
                    }
                }
            }
            7 | 8 => other = self.rng.gen_range(0..4),
            // A revert to an older state of the configuration.
            _ => {
                let older: Vec<usize> =
                    h.ancestors.iter().copied().filter(|a| *a != head).collect();
                match older.is_empty() {
                    true => other = self.rng.gen_range(0..4),
                    false => {
                        cfg = self.commits[older[self.rng.gen_range(0..older.len())]]
                            .cfg
                            .clone()
                    }
                }
            }
        }
        self.heads[branch] = self.push(vec![head], cfg, other, &[]);
    }

    /// `a`'s head merged into `b` as a merge commit (`squash` false) or one squashed commit.
    fn merge(&mut self, a: usize, b: usize, squash: bool) {
        let (ha, hb) = (self.heads[a], self.heads[b]);
        if self.commits[hb].ancestors.contains(&ha) {
            return;
        }
        let base = self.merge_base(ha, hb);
        let (ca, cb, c0) = (&self.commits[ha], &self.commits[hb], &self.commits[base]);
        let cfg = three_way(&c0.cfg, &ca.cfg, &cb.cfg);
        let other = if ca.other == c0.other {
            cb.other
        } else {
            ca.other
        };
        self.heads[b] = match squash {
            false => self.push(vec![hb, ha], cfg, other, &[]),
            true => self.push(vec![hb], cfg, other, &[ha]),
        };
    }

    /// `a`'s commits since it left `b`, replayed onto `b` with fresh times (merges dropped).
    fn rebase(&mut self, a: usize, b: usize) {
        let (ha, hb) = (self.heads[a], self.heads[b]);
        let own: Vec<usize> = (self.commits[ha].ancestors)
            .difference(&self.commits[hb].ancestors)
            .copied()
            .filter(|i| self.commits[*i].parents.len() == 1)
            .collect();
        let mut tip = hb;
        for o in own {
            let (oc, pc) = (&self.commits[o], &self.commits[self.commits[o].parents[0]]);
            let added: Vec<u32> = oc.cfg.difference(&pc.cfg).copied().collect();
            let removed: Vec<u32> = pc.cfg.difference(&oc.cfg).copied().collect();
            let mut cfg = self.commits[tip].cfg.clone();
            cfg.extend(added);
            for r in removed {
                cfg.remove(&r);
            }
            let other = match oc.other == pc.other {
                true => self.commits[tip].other,
                false => oc.other,
            };
            tip = self.push(vec![tip], cfg, other, &[o]);
        }
        self.heads[a] = tip;
    }
}

fn generate(seed: u64, max_steps: usize) -> Graph {
    let mut g = Gen {
        rng: StdRng::seed_from_u64(seed),
        commits: Vec::new(),
        heads: Vec::new(),
        clock: 1_700_000_000,
        next: 1,
    };
    let root = g.push(vec![], BTreeSet::from([0]), 0, &[]);
    g.heads.push(root);
    let steps = g.rng.gen_range(2..=max_steps);
    let apply_at = g.rng.gen_range(1..steps);
    let mut writer = None;
    for step in 0..steps {
        if step == apply_at {
            let w = g.heads[g.rng.gen_range(0..g.heads.len())];
            // The run starts at or after its commit, and every later commit is no older.
            let written = g.tick().max(g.commits[w].time);
            writer = Some((w, written));
        }
        let n = g.heads.len();
        let (a, b) = (g.rng.gen_range(0..n), g.rng.gen_range(0..n));
        match g.rng.gen_range(0..20) {
            0..=8 => g.work(a),
            9..=11 if n < 4 => {
                let from = g.heads[a];
                let older: Vec<usize> = g.commits[from].ancestors.iter().copied().collect();
                let start = older[g.rng.gen_range(0..older.len())];
                g.heads.push(start);
                let new = g.heads.len() - 1;
                g.work(new);
            }
            12..=14 if a != b => g.merge(a, b, false),
            15..=17 if a != b => g.merge(a, b, true),
            18 | 19 if a != b => g.rebase(a, b),
            _ => g.work(a),
        }
    }
    let (w, written) = writer.expect("an apply");
    let c = g.heads[g.rng.gen_range(0..g.heads.len())];
    Graph {
        commits: g.commits,
        w,
        written,
        c,
    }
}

// ─── A clone of it ───

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// Every commit of C's history, and W's with `fetched`.
    Full {
        fetched: bool,
    },
    Shallow,
    /// `--filter=blob:none`: every commit, no blobs of older commits; a promisor remote, and
    /// `extensions.partialClone` with `ext` (git 2.50 sets only the former).
    Partial {
        fetched: bool,
        ext: bool,
    },
}

struct View<'g> {
    g: &'g Graph,
    clone: Shape,
    partial: bool,
    promisor: bool,
    present: BTreeSet<usize>,
    limit: usize,
    window: usize,
}

impl<'g> View<'g> {
    fn new(g: &'g Graph, clone: Shape, limit: usize, window: usize) -> Self {
        let c = &g.commits[g.c];
        let mut present = match clone {
            Shape::Shallow => BTreeSet::from([g.c]),
            _ => c.ancestors.clone(),
        };
        if let Shape::Full { fetched: true } | Shape::Partial { fetched: true, .. } = clone {
            present.extend(&g.commits[g.w].ancestors);
        }
        View {
            g,
            clone,
            partial: matches!(clone, Shape::Partial { ext: true, .. }),
            promisor: matches!(clone, Shape::Partial { .. }),
            present,
            limit,
            window,
        }
    }

    fn get(&self, s: &str) -> Option<usize> {
        index(s).filter(|i| self.present.contains(i))
    }

    /// The parents here (a shallow clone's boundary has none).
    fn parents_here(&self, i: usize) -> Vec<usize> {
        (self.g.commits[i].parents.iter())
            .copied()
            .filter(|p| self.present.contains(p))
            .collect()
    }

    fn reach(&self, from: &[usize]) -> BTreeSet<usize> {
        let mut out = BTreeSet::new();
        let mut todo: Vec<usize> = from.to_vec();
        while let Some(i) = todo.pop() {
            if self.present.contains(&i) && out.insert(i) {
                todo.extend(self.parents_here(i));
            }
        }
        out
    }

    /// Newest first, as `git log` lists them.
    fn newest_first(&self, set: impl IntoIterator<Item = usize>) -> Vec<usize> {
        let mut v: Vec<usize> = set.into_iter().collect();
        v.sort_by_key(|i| std::cmp::Reverse((self.g.commits[*i].time, *i)));
        v
    }
}

#[async_trait::async_trait]
impl History for View<'_> {
    fn shallow(&self) -> bool {
        self.clone == Shape::Shallow
    }

    fn partial(&self) -> bool {
        self.partial
    }

    fn promisor(&self) -> bool {
        self.promisor
    }

    fn history_limit(&self) -> usize {
        self.limit
    }

    fn config_window(&self) -> usize {
        self.window
    }

    async fn parents(&self, c: &str) -> Option<Vec<String>> {
        let i = self.get(c)?;
        Some(self.g.commits[i].parents.iter().map(|p| id(*p)).collect())
    }

    async fn has_commit(&self, w: &str) -> bool {
        self.get(w).is_some()
    }

    async fn is_ancestor(&self, a: &str, b: &str) -> Option<bool> {
        let (a, b) = (self.get(a)?, self.get(b)?);
        Some(self.reach(&[b]).contains(&a))
    }

    async fn ancestor_trees(&self, w: &str, max: usize) -> Option<Vec<String>> {
        let i = self.get(w)?;
        // A root commit: git lists nothing.
        let parents = self.parents_here(i);
        let all = self.newest_first(self.reach(&parents));
        Some(
            all.iter()
                .take(max)
                .map(|i| tree(&self.g.commits[*i]))
                .collect(),
        )
    }

    async fn log(
        &self,
        c: &str,
        not: Option<&str>,
        max: usize,
    ) -> Option<Vec<(String, String, Option<i64>)>> {
        let c = self.get(c)?;
        let mut set = self.reach(&[c]);
        if let Some(not) = not {
            let not = self.get(not)?;
            for i in self.reach(&[not]) {
                set.remove(&i);
            }
        }
        let all = self.newest_first(set);
        Some(
            (all.iter().take(max))
                .map(|i| {
                    let k = &self.g.commits[*i];
                    (id(*i), tree(k), Some(k.time))
                })
                .collect(),
        )
    }

    /// git's default history simplification for `-- infra`: a commit with a parent of the
    /// same configuration is not shown and only that parent is followed.
    async fn config_log(&self, c: &str, max: usize) -> Option<Vec<(String, i64)>> {
        let c = self.get(c)?;
        let mut shown = BTreeSet::new();
        let mut visited = BTreeSet::new();
        let mut todo = vec![c];
        while let Some(i) = todo.pop() {
            if !visited.insert(i) {
                continue;
            }
            let k = &self.g.commits[i];
            let parents = self.parents_here(i);
            match parents.iter().find(|p| self.g.commits[**p].cfg == k.cfg) {
                Some(p) => todo.push(*p),
                None => {
                    shown.insert(i);
                    todo.extend(parents);
                }
            }
        }
        let all = self.newest_first(shown);
        Some(
            (all.iter().take(max))
                .map(|i| (id(*i), self.g.commits[*i].time))
                .collect(),
        )
    }

    async fn config_hashes(&self, commits: &[&str]) -> HashMap<String, Option<String>> {
        (commits.iter())
            .map(|c| {
                let hash = match (self.get(c), self.promisor) {
                    (Some(i), false) => Some(cfg_hash(&self.g.commits[i].cfg)),
                    _ => None,
                };
                (c.to_string(), hash)
            })
            .collect()
    }

    async fn commit_time(&self, c: &str) -> Option<i64> {
        Some(self.g.commits[self.get(c)?].time)
    }
}

fn current_of(g: &Graph) -> Current {
    let c = &g.commits[g.c];
    Current {
        revision: Revision {
            commit: Some(id(g.c)),
            dirty: Some(false),
            tree: Some(tree(c)),
            worktree: Some("here".into()),
            config_hash: Some(cfg_hash(&c.cfg)),
            run_id: None,
        },
        ..Current::default()
    }
}

fn writer_of(g: &Graph) -> Revision {
    let w = &g.commits[g.w];
    Revision {
        commit: Some(id(g.w)),
        dirty: Some(false),
        tree: Some(tree(w)),
        worktree: Some("there".into()),
        config_hash: Some(cfg_hash(&w.cfg)),
        run_id: Some("run-w".into()),
    }
}

async fn verdict(g: &Graph, view: &View<'_>) -> Verdict {
    let current = current_of(g);
    let w = writer_of(g);
    let mut checker = Checker::with_history(&current, Some(view));
    (checker.contains_hashed(
        w.commit.as_deref().unwrap(),
        w.tree.as_deref(),
        Some(g.written),
        w.config_hash.as_deref(),
    ))
    .await
}

// ─── The oracle ───

/// Why the verdict on `g` seen as `view` breaks a property, if it does.
async fn violation(g: &Graph, view: &View<'_>) -> Option<String> {
    let v = verdict(g, view).await;
    let (w, c) = (&g.commits[g.w], &g.commits[g.c]);
    let holds_w = c.seen.contains(&g.w);
    let exact = tree(c) == tree(w) || c.cfg == w.cfg;
    let w_here = view.present.contains(&g.w);
    // Contained without holding W's changes only by a tree or files match made after its run.
    if v == Verdict::Contained && !holds_w && !exact {
        let matched = (c.ancestors.iter()).any(|x| {
            let x = &g.commits[*x];
            (tree(x) == tree(w) || x.cfg == w.cfg) && x.time >= g.written
        });
        if !matched {
            return Some(format!(
                "{v:?} with no commit made since the run holding W's state"
            ));
        }
        // With W here, not when W put back a tree one of its ancestors had.
        let reverted = (w.ancestors.iter()).any(|a| *a != g.w && tree(&g.commits[*a]) == tree(w));
        if w_here && reverted {
            return Some(format!("{v:?} although W reverted to an ancestor's tree"));
        }
    }
    if let Verdict::Unknown(r) = v {
        if !matches!(
            r,
            "shallow" | "partial_clone" | "history_too_long" | "git_failed"
        ) {
            return Some(format!("Unknown for an undocumented reason {r}"));
        }
        // A missing writer in a clone that holds every commit is no ancestor (0.11.0's bug).
        if view.clone != Shape::Shallow && !w_here {
            return Some(format!("{v:?} for a writer missing from a whole history"));
        }
    }
    // What this clone can prove is contained.
    let provable = view.reach(&[g.c]).contains(&g.w) || c.parents.contains(&g.w);
    if provable && v != Verdict::Contained {
        return Some(format!(
            "{v:?} for a writer this clone shows is an ancestor"
        ));
    }
    // The guard: a removal passes only when contained; an update only when contained or, for
    // missing history, with a warning.
    let current = current_of(g);
    let at = chrono::DateTime::from_timestamp(g.written, 0)
        .unwrap()
        .to_rfc3339();
    let item = |kind| Item {
        address: "x.r".into(),
        action: "change",
        kind,
        writer: writer_of(g),
        run: Some(RunWriter {
            started_at: at.clone(),
            ..RunWriter::default()
        }),
        last_write: Some(at.clone()),
    };
    let out = guard_with(&current, Some(view), vec![item(Kind::Removal)]).await;
    if (v == Verdict::Contained) != out.refused.is_empty() {
        return Some(format!("a removal over {v:?} refused: {:?}", out.refused));
    }
    let out = guard_with(&current, Some(view), vec![item(Kind::Update)]).await;
    let passed = out.refused.is_empty();
    let missing = matches!(
        v,
        Verdict::Unknown("shallow" | "partial_clone" | "history_too_long")
    );
    if passed && v != Verdict::Contained && !(missing && out.warned.len() == 1) {
        return Some(format!("an update over {v:?} passed without a warning"));
    }
    None
}

/// Each clone shape, with the default limits and with low ones.
fn views(rng: &mut StdRng) -> Vec<(Shape, usize, usize)> {
    let low = |rng: &mut StdRng| (rng.gen_range(1..8), rng.gen_range(1..8));
    [
        Shape::Full { fetched: true },
        Shape::Full { fetched: false },
        Shape::Shallow,
        Shape::Partial {
            fetched: true,
            ext: true,
        },
        Shape::Partial {
            fetched: false,
            ext: true,
        },
        Shape::Partial {
            fetched: true,
            ext: false,
        },
        Shape::Partial {
            fetched: false,
            ext: false,
        },
    ]
    .into_iter()
    .flat_map(|clone| {
        let (l, w) = low(rng);
        [(clone, 2000, 100), (clone, l, w)]
    })
    .collect()
}

fn seeds_file() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/revision/seeds.txt")
}

/// The replayed seeds, then `cases` more from `OXID_TEST_MODEL_SEED` (0): the same cases on
/// every run unless it is set (a weekly job can set it to the date).
fn seeds(cases: u64) -> Vec<u64> {
    let saved = std::fs::read_to_string(seeds_file()).unwrap_or_default();
    let mut out: Vec<u64> = (saved.lines())
        .map(|l| l.split('#').next().unwrap_or("").trim())
        .filter_map(|l| l.parse().ok())
        .collect();
    let start: u64 = std::env::var("OXID_TEST_MODEL_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    out.extend((0..cases).map(|i| start.wrapping_add(i)));
    out
}

#[tokio::test]
async fn test_guard_verdicts_against_the_model() {
    let cases: u64 = std::env::var("OXID_TEST_MODEL_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    let mut failures = Vec::new();
    for seed in seeds(cases) {
        let g = generate(seed, 24);
        let mut rng = StdRng::seed_from_u64(seed ^ 0x5eed);
        for (clone, limit, window) in views(&mut rng) {
            let view = View::new(&g, clone, limit, window);
            if let Some(why) = violation(&g, &view).await {
                failures.push(format!(
                    "seed {seed}, {clone:?}, limits {limit}/{window}: {why}"
                ));
                break;
            }
        }
        if failures.len() >= 5 {
            break;
        }
    }
    if !failures.is_empty() {
        let mut saved = std::fs::read_to_string(seeds_file()).unwrap_or_default();
        for f in &failures {
            let seed = f.split(',').next().unwrap().trim_start_matches("seed ");
            if !saved.lines().any(|l| l.trim() == seed) {
                saved.push_str(&format!("{seed}\n"));
            }
        }
        let _ = std::fs::write(seeds_file(), saved);
        panic!(
            "the guard broke the model's properties (seeds saved to {}):\n{}",
            seeds_file().display(),
            failures.join("\n")
        );
    }
}

// ─── Parity with git ───

fn git(dir: &Path, args: &[&str], env: &[(&str, String)]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "protocol.file.allow=always",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let o = cmd.output().unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

/// `g` as a repository at `src`: each model commit by its index, made with `commit-tree`.
fn materialize(g: &Graph, src: &Path) -> Vec<String> {
    git(src, &["init", "-q", "-b", "main"], &[]);
    git(src, &["config", "uploadpack.allowFilter", "true"], &[]);
    let mut shas: Vec<String> = Vec::new();
    for k in &g.commits {
        for d in ["infra", "other"] {
            let _ = std::fs::remove_dir_all(src.join(d));
            std::fs::create_dir_all(src.join(d)).unwrap();
        }
        for x in &k.cfg {
            let (path, data) = cfg_file(*x);
            std::fs::write(src.join(path), data).unwrap();
        }
        std::fs::write(src.join("other/o.txt"), format!("{}\n", k.other)).unwrap();
        git(src, &["add", "-A", "."], &[]);
        let tree = git(src, &["write-tree"], &[]);
        let date = format!("@{} +0000", k.time);
        let env = [
            ("GIT_AUTHOR_DATE", date.clone()),
            ("GIT_COMMITTER_DATE", date),
        ];
        let mut args = vec!["commit-tree".to_string(), tree, "-m".into(), "m".into()];
        for p in &k.parents {
            args.extend(["-p".to_string(), shas[*p].clone()]);
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        shas.push(git(src, &args, &env));
    }
    git(src, &["update-ref", "refs/heads/c", &shas[g.c]], &[]);
    git(src, &["update-ref", "refs/heads/w", &shas[g.w]], &[]);
    shas
}

/// git's verdict, and the clone's (partial, promisor) flags as oxid detects them.
async fn real_verdict(
    g: &Graph,
    shas: &[String],
    src: &Path,
    root: &Path,
    clone: Shape,
) -> (Verdict, (bool, bool)) {
    let dest = root.join(format!("{clone:?}").replace([' ', '{', '}', ':'], ""));
    let url = format!("file://{}", src.display());
    let mut args = vec!["clone", "-q", "--single-branch", "--branch", "c"];
    match clone {
        Shape::Shallow => args.push("--depth=1"),
        Shape::Partial { .. } => args.push("--filter=blob:none"),
        Shape::Full { .. } => {}
    }
    args.extend([url.as_str(), dest.to_str().unwrap()]);
    git(root, &args, &[]);
    if let Shape::Full { fetched: true } | Shape::Partial { fetched: true, .. } = clone {
        git(&dest, &["fetch", "-q", "origin", "w"], &[]);
    }
    let current = oxid::revision::detect(&dest.join("infra"), &[], &[], false).await;
    assert_eq!(current.revision.commit.as_deref(), Some(shas[g.c].as_str()));
    let w = &g.commits[g.w];
    let w_tree = git(src, &["rev-parse", &format!("{}^{{tree}}", shas[g.w])], &[]);
    let repo = current.repo.as_ref().unwrap();
    let flags = (repo.partial, repo.promisor);
    let mut checker = Checker::new(&current);
    let v = (checker.contains_hashed(
        &shas[g.w],
        Some(&w_tree),
        Some(g.written),
        Some(&cfg_hash(&w.cfg)),
    ))
    .await;
    (v, flags)
}

/// A smaller set of graphs written as real repositories and cloned (full, depth 1, partial):
/// git's verdict is the model's.
#[tokio::test]
async fn test_model_matches_git() {
    let cases: u64 = std::env::var("OXID_TEST_MODEL_GIT_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(16);
    for seed in 0..cases {
        let g = generate(seed, 12);
        let root = tempfile::tempdir().unwrap();
        let src = root.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        let shas = materialize(&g, &src);
        for clone in [
            Shape::Full { fetched: true },
            Shape::Full { fetched: false },
            Shape::Shallow,
            Shape::Partial {
                fetched: true,
                ext: false,
            },
            Shape::Partial {
                fetched: false,
                ext: false,
            },
        ] {
            let (real, (partial, promisor)) =
                real_verdict(&g, &shas, &src, root.path(), clone).await;
            let mut view = View::new(&g, clone, 2000, 100);
            (view.partial, view.promisor) = (partial, promisor);
            let model = verdict(&g, &view).await;
            assert_eq!(
                real, model,
                "seed {seed}, {clone:?}: git and the model differ\n{g:?}"
            );
        }
    }
}
