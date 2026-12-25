//! Run provenance: who or what started this process, and the cloud identities its providers
//! were configured with (design 0006, sections 4 and 5).
//!
//! Capture reads only the environment variables named in this file, by exact name: it never
//! iterates the environment, reads no file, runs no subprocess and makes no network call. It
//! cannot fail: a value it cannot use leaves its field `None`. Every string it keeps goes
//! through [`sanitize`], so the values are attribution, never authentication.

use std::sync::{LazyLock, Mutex, OnceLock};

use regex::Regex;
use serde_json::{json, Map, Value};

use crate::state::models::{PlanMaker, RunProvenance};

/// Facts from the OS, passed in so `capture` stays pure.
#[derive(Debug, Clone, Default)]
pub struct OsFacts {
    pub uid: Option<u32>,
    pub hostname: Option<String>,
    pub tty: bool,
}

/// The result of capture. `warnings` are printed once a subscriber is installed.
#[derive(Debug, Clone, Default)]
pub struct Captured {
    pub provenance: RunProvenance,
    pub warnings: Vec<String>,
}

static CAPTURED: OnceLock<Captured> = OnceLock::new();
static EMPTY: LazyLock<Captured> = LazyLock::new(Captured::default);
/// This process's invocation id: shared by `init` and the provider user-agent tag, so providers
/// started before (or without) `init` still carry the id the run row records.
static INVOCATION_ID: LazyLock<String> = LazyLock::new(new_id);
static CLOUD: Mutex<Vec<Value>> = Mutex::new(Vec::new());

/// Byte caps of 4.4.
const CAP: usize = 256;
const REASON_CAP: usize = 512;
const RUN_CONTEXT_CAP: usize = 2048;
const RUN_CONTEXT_KEYS: usize = 32;

fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

// ─── Sanitizer (4.4) ───

/// Secret shapes. Token patterns are anchored at a token boundary and carry the vendor's
/// length, so ordinary values (`task-runner`, `sk-production-cluster-eu`) pass; a PEM header
/// and URL userinfo need no boundary.
static SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?:^|[^A-Za-z0-9])(?:",
        r"(?:AKIA|ASIA)[A-Z0-9]{16}",
        r"|gh[pousr]_[A-Za-z0-9]{36}",
        r"|github_pat_[A-Za-z0-9_]{22,}",
        r"|glpat-[A-Za-z0-9_-]{20,}",
        r"|xox[abprs]-[A-Za-z0-9-]{10,}",
        r"|ya29\.[A-Za-z0-9_-]{20,}",
        r"|sk-(?:proj-)?[A-Za-z0-9_]{20,}",
        r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.",
        r")",
        r"|-----BEGIN",
        // Userinfo, or any `@` after a scheme: a password may hold `/`.
        r"|:/{0,2}[^\s@]*@",
    ))
    // A constant pattern: covered by the sanitizer tests.
    .expect("secret pattern compiles")
});

enum Clean {
    Value(String),
    Empty,
    Secret,
}

/// Invisible format characters (zero-width, bidi controls, BOM, line and paragraph
/// separators): dropped like control characters, so they can neither hide a secret nor
/// reorder a terminal line.
fn is_format(c: char) -> bool {
    matches!(c,
        '\u{ad}' | '\u{61c}' | '\u{180e}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}'
        | '\u{2060}'..='\u{2064}' | '\u{2066}'..='\u{206f}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}')
}

/// 4.4 on one value. The secret check runs on the whole value, before the cap, so a secret
/// cut at the cap cannot slip through as a prefix; and twice, with control and format
/// characters dropped and as spaces, so dropping one can neither join a secret nor hide its
/// token boundary.
fn clean(value: &str, cap: usize) -> Clean {
    let drop = |c: char| c.is_control() || is_format(c);
    let cleaned: String = value.chars().filter(|&c| !drop(c)).collect();
    let spaced: String = value
        .chars()
        .map(|c| if drop(c) { ' ' } else { c })
        .collect();
    if SECRET.is_match(&cleaned) || SECRET.is_match(&spaced) {
        return Clean::Secret;
    }
    let mut s = cleaned.trim();
    if s.len() > cap {
        let mut end = cap;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s = s[..end].trim_end();
    }
    match s.is_empty() {
        true => Clean::Empty,
        false => Clean::Value(s.to_string()),
    }
}

/// A value with control characters (C0 including NUL, DEL, C1) removed, trimmed and capped at
/// `cap` bytes on a char boundary; `None` if it is empty or looks like a secret.
pub fn sanitize(value: &str, cap: usize) -> Option<String> {
    match clean(value, cap) {
        Clean::Value(s) => Some(s),
        Clean::Empty | Clean::Secret => None,
    }
}

// ─── Capture (4.1) ───

/// Field labels and refusals collected while capturing.
struct Ctx<'a> {
    env: &'a dyn Fn(&str) -> Option<String>,
    sources: Map<String, Value>,
    rejected: Vec<String>,
}

impl Ctx<'_> {
    /// Variable `name`, when set and not empty.
    fn raw(&self, name: &str) -> Option<String> {
        (self.env)(name).filter(|v| !v.is_empty())
    }

    /// `value` cleaned for `field`; a secret puts `field` into `rejected`.
    fn clean(&mut self, field: &str, value: &str, cap: usize) -> Option<String> {
        match clean(value, cap) {
            Clean::Value(s) => Some(s),
            Clean::Empty => None,
            Clean::Secret => {
                if !self.rejected.iter().any(|r| r == field) {
                    self.rejected.push(field.to_string());
                }
                None
            }
        }
    }

    /// As `clean`, but a value longer than the cap is dropped, not cut: a URL column never
    /// holds a partial URL.
    fn clean_url(&mut self, field: &str, value: &str) -> Option<String> {
        self.clean(field, value, usize::MAX)
            .filter(|s| s.len() <= CAP)
    }

    /// The first of `names` that is set, cleaned, and its name. A set variable whose value is
    /// refused leaves the field `None`: a lower source never stands in for it.
    fn first(&mut self, field: &str, names: &[&'static str]) -> Option<(String, &'static str)> {
        let (n, v) = names.iter().find_map(|&n| Some((n, self.raw(n)?)))?;
        Some((self.clean(field, &v, CAP)?, n))
    }

    /// As `first`, labelling `field` with the variable it came from.
    fn labelled(&mut self, field: &str, names: &[&'static str]) -> Option<String> {
        let (v, name) = self.first(field, names)?;
        self.source(field, format!("env:{name}"));
        Some(v)
    }

    fn source(&mut self, field: &str, label: String) {
        self.sources.insert(field.to_string(), Value::String(label));
    }
}

/// Capture provenance from `env` (a variable lookup), `os` and the `--reason` flag. Pure, and
/// never fails.
pub fn capture(
    env: impl Fn(&str) -> Option<String>,
    os: OsFacts,
    reason: Option<&str>,
) -> Captured {
    let mut cx = Ctx {
        env: &env,
        sources: Map::new(),
        rejected: Vec::new(),
    };
    let mut warnings = Vec::new();
    let mut details = Map::new();
    details.insert("v".into(), json!(1));

    let invocation_id = new_id();
    cx.source("invocation_id", "os".into());

    // os_user: self-asserted names, else the kernel's uid.
    let os_user = match cx.first("os_user", &["USER", "LOGNAME", "USERNAME"]) {
        Some((v, name)) => Some((v, format!("env:{name}"))),
        None => os.uid.map(|uid| (format!("uid:{uid}"), "os".to_string())),
    };
    if let Some((_, label)) = &os_user {
        cx.source("os_user", label.clone());
    }
    let hostname = os
        .hostname
        .as_deref()
        .and_then(|h| cx.clean("hostname", h, CAP));
    if hostname.is_some() {
        cx.source("hostname", "os".into());
    }
    details.insert("os".into(), json!(std::env::consts::OS));
    details.insert("arch".into(), json!(std::env::consts::ARCH));
    details.insert("uid".into(), json!(os.uid));
    details.insert("tty".into(), json!(os.tty));
    let sudo_user = cx.labelled("sudo_user", &["SUDO_USER"]);
    details.insert("sudo_user".into(), json!(sudo_user));

    let agent_id = cx.raw("OXID_AGENT_ID").and_then(|v| sanitize(&v, CAP));
    let agent = agent(&mut cx);
    let agent_session = cx.labelled(
        "agent_session",
        &["OXID_AGENT_SESSION", "CLAUDE_CODE_SESSION_ID"],
    );

    let ci = ci(&mut cx);
    // `CI` on its own, with no system detected: never a classification.
    let ci_generic = ci.is_none()
        && cx
            .raw("CI")
            .is_some_and(|v| !v.eq_ignore_ascii_case("false") && v != "0");
    details.insert("ci_generic".into(), json!(ci_generic));

    // actor: OXID_ACTOR, then the CI actor, then SUDO_USER, then the OS user. The first that
    // is set decides, so a refused value is never replaced by a weaker one.
    let ci_actor = ci.as_ref().map_or(&[][..], |c| c.system.actor);
    let env_label = |(v, n): (String, &str)| (v, format!("env:{n}"));
    let actor = if cx.raw("OXID_ACTOR").is_some() {
        cx.first("actor", &["OXID_ACTOR"]).map(env_label)
    } else if ci_actor.iter().any(|n| cx.raw(n).is_some()) {
        cx.first("actor", ci_actor).map(env_label)
    } else if cx.raw("SUDO_USER").is_some() {
        sudo_user.clone().map(|v| (v, "env:SUDO_USER".to_string()))
    } else {
        os_user.clone()
    };
    if let Some((_, label)) = &actor {
        cx.source("actor", label.clone());
    }

    // reason: the flag, then OXID_REASON.
    let (reason, label) = match reason {
        Some(r) => (cx.clean("reason", r, REASON_CAP), "flag:--reason"),
        None => (
            cx.raw("OXID_REASON")
                .and_then(|r| cx.clean("reason", &r, REASON_CAP)),
            "env:OXID_REASON",
        ),
    };
    if reason.is_some() {
        cx.source("reason", label.into());
    }

    if let Some(id) = cx.labelled("request_id", &["OXID_REQUEST_ID"]) {
        details.insert("request_id".into(), json!(id));
    }
    if let Some(raw) = cx.raw("OXID_RUN_CONTEXT") {
        let refused = cx.rejected.len();
        match run_context(&mut cx, &raw) {
            Ok(ctx) => {
                cx.source("run_context", "env:OXID_RUN_CONTEXT".into());
                details.insert("run_context".into(), Value::Object(ctx));
            }
            Err(why) => {
                // Nothing of the object is kept, so nothing of it was refused either.
                cx.rejected.truncate(refused);
                warnings.push(format!("OXID_RUN_CONTEXT ignored: {why}"));
            }
        }
    }

    let trace_id = cx.raw("TRACEPARENT").and_then(|t| traceparent_id(&t));
    if trace_id.is_some() {
        cx.source("trace_id", "env:TRACEPARENT".into());
    }

    let initiator_kind = if agent.is_some() {
        "agent"
    } else if ci.is_some() {
        "ci"
    } else if os.tty {
        "human"
    } else {
        "unknown"
    };

    let (ci_system, ci_run_url, vcs_commit) = match ci {
        Some(c) => {
            details.insert("ci".into(), Value::Object(c.details));
            (Some(c.system.name.to_string()), c.run_url, c.commit)
        }
        None => (None, None, None),
    };
    // Recorded on the run: agent mode turned off while an agent runtime is detected (#104).
    if agent_id.is_none()
        && agent.is_some()
        && std::env::var("OXID_AGENT_DETECT").is_ok_and(|v| v == "0")
    {
        details.insert("agent_mode".into(), json!("off (OXID_AGENT_DETECT=0)"));
    }
    if !cx.rejected.is_empty() {
        details.insert("rejected".into(), json!(cx.rejected));
    }
    details.insert("sources".into(), Value::Object(cx.sources));

    Captured {
        provenance: RunProvenance {
            holder: String::new(),
            agent_id,
            invocation_id: Some(invocation_id),
            initiator_kind: Some(initiator_kind.into()),
            actor_source: actor.as_ref().map(|(_, l)| l.clone()),
            actor: actor.map(|(v, _)| v),
            os_user: os_user.map(|(v, _)| v),
            hostname,
            agent,
            agent_session,
            ci_system,
            ci_run_url,
            vcs_commit,
            reason,
            plan_sha256: None,
            trace_id,
            oxid_version: Some(env!("CARGO_PKG_VERSION").into()),
            details: Some(Value::Object(details)),
            cloud_identities: None,
            revision: Default::default(),
            allow_stale: None,
        },
        warnings,
    }
}

/// 4.2: `OXID_AGENT_ID`, then `AI_AGENT` (their values), then a marker with evidence (a fixed
/// name). `CI` is never a marker: Cursor's agent shell sets it.
fn agent(cx: &mut Ctx) -> Option<String> {
    const NAMED: &[&str] = &["OXID_AGENT_ID", "AI_AGENT"];
    if NAMED.iter().any(|n| cx.raw(n).is_some()) {
        return cx.labelled("agent", NAMED);
    }
    // (variable, required value or any, name)
    const MARKERS: &[(&str, Option<&str>, &str)] = &[
        ("CLAUDECODE", Some("1"), "claude-code"),
        ("GEMINI_CLI", Some("1"), "gemini-cli"),
        // Cursor documents the variable, not its value.
        ("CURSOR_AGENT", None, "cursor"),
        // `seatbelt` under Codex's macOS sandbox; unset under full access.
        ("CODEX_SANDBOX", None, "codex"),
    ];
    MARKERS.iter().find_map(|&(var, want, name)| {
        let v = cx.raw(var)?;
        want.is_none_or(|w| v == w).then(|| {
            cx.source("agent", format!("env:{var}"));
            name.to_string()
        })
    })
}

// ─── CI systems (4.3) ───

/// Where a system's run link comes from.
enum RunLink {
    /// The first set URL variable.
    Url(&'static [&'static str]),
    /// No URL: a run id, kept in `details.ci.run_id`.
    RunId(&'static str),
    GitHub,
    Azure,
}

struct CiSystem {
    name: &'static str,
    /// All set; the first must also be `true` (any case) when `is_true`.
    marker: &'static [&'static str],
    is_true: bool,
    link: RunLink,
    commit: &'static str,
    actor: &'static [&'static str],
    /// `details.ci` keys and their variables.
    details: &'static [(&'static str, &'static str)],
}

/// Table order is precedence. No email variable and no token is ever named here.
const CI_SYSTEMS: &[CiSystem] = &[
    CiSystem {
        name: "github_actions",
        marker: &["GITHUB_ACTIONS"],
        is_true: true,
        link: RunLink::GitHub,
        commit: "GITHUB_SHA",
        actor: &["GITHUB_TRIGGERING_ACTOR", "GITHUB_ACTOR"],
        details: &[
            ("run_id", "GITHUB_RUN_ID"),
            ("run_attempt", "GITHUB_RUN_ATTEMPT"),
            ("workflow", "GITHUB_WORKFLOW_REF"),
            ("job", "GITHUB_JOB"),
            ("repo", "GITHUB_REPOSITORY"),
            ("ref", "GITHUB_REF"),
            ("event", "GITHUB_EVENT_NAME"),
            ("actor", "GITHUB_ACTOR"),
            ("triggering_actor", "GITHUB_TRIGGERING_ACTOR"),
        ],
    },
    CiSystem {
        name: "gitlab_ci",
        marker: &["GITLAB_CI"],
        is_true: true,
        link: RunLink::Url(&["CI_JOB_URL", "CI_PIPELINE_URL"]),
        commit: "CI_COMMIT_SHA",
        actor: &["GITLAB_USER_LOGIN"],
        details: &[
            ("pipeline_id", "CI_PIPELINE_ID"),
            ("job_id", "CI_JOB_ID"),
            ("job", "CI_JOB_NAME"),
            ("repo", "CI_PROJECT_PATH"),
            ("ref", "CI_COMMIT_REF_NAME"),
            ("pr", "CI_MERGE_REQUEST_IID"),
            ("event", "CI_PIPELINE_SOURCE"),
        ],
    },
    CiSystem {
        name: "jenkins",
        marker: &["JENKINS_URL"],
        is_true: false,
        link: RunLink::Url(&["BUILD_URL"]),
        commit: "GIT_COMMIT",
        actor: &["BUILD_USER_ID"],
        details: &[
            ("job", "JOB_NAME"),
            ("build_number", "BUILD_NUMBER"),
            ("ref", "GIT_BRANCH"),
            ("pr", "CHANGE_ID"),
        ],
    },
    CiSystem {
        name: "circleci",
        marker: &["CIRCLECI"],
        is_true: true,
        link: RunLink::Url(&["CIRCLE_BUILD_URL"]),
        commit: "CIRCLE_SHA1",
        actor: &["CIRCLE_USERNAME"],
        details: &[
            ("job", "CIRCLE_JOB"),
            ("workflow_id", "CIRCLE_WORKFLOW_ID"),
            ("repo", "CIRCLE_PROJECT_REPONAME"),
            ("branch", "CIRCLE_BRANCH"),
            ("pr", "CIRCLE_PULL_REQUEST"),
        ],
    },
    CiSystem {
        name: "buildkite",
        marker: &["BUILDKITE"],
        is_true: true,
        link: RunLink::Url(&["BUILDKITE_BUILD_URL"]),
        commit: "BUILDKITE_COMMIT",
        actor: &["BUILDKITE_BUILD_CREATOR"],
        details: &[
            ("pipeline", "BUILDKITE_PIPELINE_SLUG"),
            ("job_id", "BUILDKITE_JOB_ID"),
            ("branch", "BUILDKITE_BRANCH"),
            ("pr", "BUILDKITE_PULL_REQUEST"),
            ("event", "BUILDKITE_SOURCE"),
        ],
    },
    CiSystem {
        name: "azure_pipelines",
        marker: &["TF_BUILD"],
        is_true: true,
        link: RunLink::Azure,
        commit: "BUILD_SOURCEVERSION",
        actor: &["BUILD_REQUESTEDFOR"],
        details: &[
            ("run_id", "BUILD_BUILDID"),
            ("definition", "BUILD_DEFINITIONNAME"),
            ("job", "SYSTEM_JOBDISPLAYNAME"),
            ("branch", "BUILD_SOURCEBRANCH"),
            ("pr", "SYSTEM_PULLREQUEST_PULLREQUESTNUMBER"),
            ("pr", "SYSTEM_PULLREQUEST_PULLREQUESTID"),
            ("event", "BUILD_REASON"),
        ],
    },
    CiSystem {
        name: "bitbucket",
        marker: &["BITBUCKET_BUILD_NUMBER"],
        is_true: false,
        link: RunLink::RunId("BITBUCKET_PIPELINE_UUID"),
        commit: "BITBUCKET_COMMIT",
        actor: &[],
        details: &[
            ("actor_uuid", "BITBUCKET_STEP_TRIGGERER_UUID"),
            ("repo", "BITBUCKET_REPO_FULL_NAME"),
            ("branch", "BITBUCKET_BRANCH"),
            ("pr", "BITBUCKET_PR_ID"),
        ],
    },
    CiSystem {
        name: "codebuild",
        marker: &["CODEBUILD_BUILD_ID"],
        is_true: false,
        link: RunLink::Url(&["CODEBUILD_BUILD_URL"]),
        commit: "CODEBUILD_RESOLVED_SOURCE_VERSION",
        actor: &["CODEBUILD_INITIATOR"],
        details: &[
            ("run_id", "CODEBUILD_BUILD_ID"),
            ("event", "CODEBUILD_WEBHOOK_EVENT"),
            ("trigger", "CODEBUILD_WEBHOOK_TRIGGER"),
        ],
    },
    CiSystem {
        name: "atlantis",
        marker: &[
            "BASE_REPO_OWNER",
            "BASE_REPO_NAME",
            "PULL_NUM",
            "HEAD_COMMIT",
        ],
        is_true: false,
        link: RunLink::Url(&["PULL_URL"]),
        commit: "HEAD_COMMIT",
        actor: &["USER_NAME"],
        details: &[
            ("pr", "PULL_NUM"),
            ("project", "PROJECT_NAME"),
            ("pull_author", "PULL_AUTHOR"),
        ],
    },
    // The only TF_VAR_* names ever read, by exact name.
    CiSystem {
        name: "spacelift",
        marker: &["TF_VAR_spacelift_run_id"],
        is_true: false,
        link: RunLink::RunId("TF_VAR_spacelift_run_id"),
        commit: "TF_VAR_spacelift_commit_sha",
        actor: &[],
        details: &[
            ("stack", "TF_VAR_spacelift_stack_id"),
            ("branch", "TF_VAR_spacelift_commit_branch"),
            ("trigger", "TF_VAR_spacelift_run_trigger"),
            ("run_type", "TF_VAR_spacelift_run_type"),
        ],
    },
    CiSystem {
        name: "env0",
        marker: &["ENV0_ENVIRONMENT_ID"],
        is_true: false,
        link: RunLink::RunId("ENV0_DEPLOYMENT_LOG_ID"),
        commit: "ENV0_COMMIT_HASH",
        actor: &["ENV0_DEPLOYER_NAME"],
        details: &[("deployment_type", "ENV0_DEPLOYMENT_TYPE")],
    },
];

struct Ci {
    system: &'static CiSystem,
    run_url: Option<String>,
    commit: Option<String>,
    details: Map<String, Value>,
}

/// The first CI system whose marker is set, with its fields.
fn ci(cx: &mut Ctx) -> Option<Ci> {
    let system = CI_SYSTEMS.iter().find(|s| {
        s.marker.iter().all(|m| cx.raw(m).is_some())
            && (!s.is_true
                || cx
                    .raw(s.marker[0])
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")))
    })?;
    let marker = format!("env:{}", system.marker[0]);
    cx.source("ci_system", marker);

    let mut details = Map::new();
    for &(key, var) in system.details {
        if details.contains_key(key) {
            continue;
        }
        let Some(v) = cx.raw(var) else { continue };
        // Buildkite says `false` when the build is not for a pull request.
        if key == "pr" && v == "false" {
            continue;
        }
        if let Some(v) = cx.clean(&format!("ci.{key}"), &v, CAP) {
            details.insert(key.into(), json!(v));
        }
    }
    // CodeBuild's build id is `<project>:<uuid>`.
    if system.name == "codebuild" {
        let project = details
            .get("run_id")
            .and_then(|r| r.as_str()?.split_once(':'))
            .map(|(p, _)| p.to_string())
            .filter(|p| !p.is_empty());
        if let Some(p) = project {
            details.insert("project".into(), json!(p));
        }
    }
    // GitHub's PR number: from `refs/pull/N/merge`.
    if system.name == "github_actions" {
        let pr = details
            .get("ref")
            .and_then(|r| {
                r.as_str()?
                    .strip_prefix("refs/pull/")?
                    .strip_suffix("/merge")
            })
            .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            .map(String::from);
        if let Some(pr) = pr {
            details.insert("pr".into(), json!(pr));
        }
    }

    let run_url = match system.link {
        RunLink::Url(names) => names.iter().find_map(|&n| {
            let v = cx.raw(n)?;
            Some((cx.clean_url("ci_run_url", &v)?, n))
        }),
        RunLink::RunId(var) => {
            if let Some(id) = cx.raw(var).and_then(|v| cx.clean("ci.run_id", &v, CAP)) {
                details.insert("run_id".into(), json!(id));
            }
            None
        }
        RunLink::GitHub => {
            let parts: Option<Vec<String>> = [
                "GITHUB_SERVER_URL",
                "GITHUB_REPOSITORY",
                "GITHUB_RUN_ID",
                "GITHUB_RUN_ATTEMPT",
            ]
            .iter()
            .map(|n| cx.raw(n))
            .collect();
            parts.and_then(|p| {
                let url = format!(
                    "{}/{}/actions/runs/{}/attempts/{}",
                    p[0].trim_end_matches('/'),
                    p[1],
                    p[2],
                    p[3]
                );
                Some((cx.clean_url("ci_run_url", &url)?, "GITHUB_RUN_ID"))
            })
        }
        RunLink::Azure => {
            let parts: Option<Vec<String>> = [
                "SYSTEM_COLLECTIONURI",
                "SYSTEM_TEAMPROJECT",
                "BUILD_BUILDID",
            ]
            .iter()
            .map(|n| cx.raw(n))
            .collect();
            parts.and_then(|p| {
                // Encoding could move a token boundary: check the project as given.
                cx.clean("ci_run_url", &p[1], usize::MAX)?;
                let url = format!(
                    "{}/{}/_build/results?buildId={}",
                    p[0].trim_end_matches('/'),
                    percent_encode(&p[1]),
                    p[2]
                );
                Some((cx.clean_url("ci_run_url", &url)?, "BUILD_BUILDID"))
            })
        }
    };
    let run_url = run_url.map(|(url, var)| {
        cx.source("ci_run_url", format!("env:{var}"));
        url
    });
    let commit = cx.labelled("vcs_commit", &[system.commit]);
    Some(Ci {
        system,
        run_url,
        commit,
        details,
    })
}

/// RFC 3986 percent-encoding of everything but unreserved characters.
fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

// ─── OXID_RUN_CONTEXT and TRACEPARENT ───

/// A flat JSON object of scalars with strict keys; the reason it was refused otherwise. The
/// reason never quotes the value.
fn run_context(cx: &mut Ctx, raw: &str) -> Result<Map<String, Value>, &'static str> {
    static KEY: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_.-]{1,64}$").expect("key pattern compiles"));
    let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(raw) else {
        return Err("not a JSON object");
    };
    if obj.len() > RUN_CONTEXT_KEYS {
        return Err("more than 32 keys");
    }
    let mut out = Map::new();
    for (k, v) in obj {
        if !KEY.is_match(&k) {
            return Err("a key is not 1 to 64 of A-Z a-z 0-9 _ . -");
        }
        if SECRET.is_match(&k) {
            return Err("a key looks like a secret");
        }
        let v = match v {
            Value::String(s) => json!(cx.clean("run_context", &s, CAP)),
            Value::Array(_) | Value::Object(_) => return Err("a value is not a scalar"),
            scalar => scalar,
        };
        out.insert(k, v);
    }
    match serde_json::to_string(&out).map_or(usize::MAX, |s| s.len()) {
        n if n > RUN_CONTEXT_CAP => Err("larger than 2 KiB"),
        _ => Ok(out),
    }
}

/// The trace id of a W3C `traceparent` (`00-<32 hex>-<16 hex>-<2 hex>`, lowercase, ids not all
/// zero); `None` for anything else.
fn traceparent_id(t: &str) -> Option<String> {
    let hex = |s: &str, n: usize| {
        s.len() == n && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    };
    if t.len() != 55 {
        return None;
    }
    let p: Vec<&str> = t.split('-').collect();
    let [version, trace, span, flags] = p[..] else {
        return None;
    };
    let ok = version == "00"
        && hex(trace, 32)
        && hex(span, 16)
        && hex(flags, 2)
        && trace.bytes().any(|b| b != b'0')
        && span.bytes().any(|b| b != b'0');
    ok.then(|| trace.to_string())
}

// ─── Process state ───

/// Capture once from the process; later calls return the first capture.
pub fn init(reason: Option<&str>) -> &'static Captured {
    CAPTURED.get_or_init(|| {
        use std::io::IsTerminal;
        #[cfg(unix)]
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = Some(unsafe { libc::geteuid() });
        #[cfg(not(unix))]
        let uid = None;
        let os = OsFacts {
            uid,
            // `lock::hostname`'s fallback is no hostname.
            hostname: Some(crate::state::lock::hostname()).filter(|h| h != "unknown"),
            tty: std::io::stdin().is_terminal(),
        };
        let mut c = capture(|k| std::env::var(k).ok(), os, reason);
        c.provenance.invocation_id = Some(INVOCATION_ID.clone());
        c.provenance.holder = crate::state::lock::process_holder().to_string();
        c
    })
}

/// This process's capture, or an empty one before `init` (which this never calls, so a later
/// `init` still takes `--reason`).
pub fn current() -> &'static Captured {
    CAPTURED.get().unwrap_or(&EMPTY)
}

/// This process's invocation id (32 hex), the same before and after `init`.
pub fn invocation_id() -> &'static str {
    &INVOCATION_ID
}

// ─── Cloud identities (5.1) ───

/// Record the identity a provider instance is configured with, from its evaluated
/// configuration. A restarted instance replaces its earlier entry.
pub fn record_cloud(instance: &str, source: &str, config: &serde_json::Value) {
    let entry = cloud_identity(instance, source, config, |k| std::env::var(k).ok());
    let mut list = CLOUD.lock().unwrap_or_else(|p| p.into_inner());
    list.retain(|e| e.get("config") != entry.get("config"));
    list.push(entry);
    // Instances start concurrently: keep the stored order the same on every run.
    list.sort_by(|a, b| a["config"].as_str().cmp(&b["config"].as_str()));
}

/// A saved plan's cloud identities, which this apply's providers must match.
static EXPECTED_CLOUD: Mutex<Option<Value>> = Mutex::new(None);

/// The cloud identities a saved plan was made with (`None`: nothing to match).
pub fn expect_cloud(identities: Option<Value>) {
    *EXPECTED_CLOUD.lock().unwrap_or_else(|p| p.into_inner()) = identities;
}

/// `-allow-other-identity`: a mismatch is warned, not refused.
static OTHER_IDENTITY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn allow_other_identity(allowed: bool) {
    OTHER_IDENTITY.store(allowed, std::sync::atomic::Ordering::Relaxed);
}

pub fn other_identity_allowed() -> bool {
    OTHER_IDENTITY.load(std::sync::atomic::Ordering::Relaxed)
}

/// Refused (`saved_plan_mismatch`) when a provider instance this apply configured has another
/// cloud identity than when the saved plan was made, unless `-allow-other-identity` (then
/// warned): called once the providers are configured, before anything is changed.
pub fn check_cloud() -> anyhow::Result<()> {
    let expected = EXPECTED_CLOUD
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let Some(planned) = expected else {
        return Ok(());
    };
    let now = cloud_identities().unwrap_or(Value::Array(Vec::new()));
    match cloud_mismatch(&planned, &now) {
        None => Ok(()),
        Some(why) if other_identity_allowed() => {
            use colored::Colorize;
            eprintln!(
                "{} -allow-other-identity: {why}; applying the saved plan anyway.",
                "warning:".yellow().bold()
            );
            Ok(())
        }
        Some(why) => Err(crate::state::error::Refused::error(
            "saved_plan_mismatch",
            format!(
                "Saved plan is stale: {why}. Apply it with the credentials and environment it \
                 was made with, plan again, or (a human) pass -allow-other-identity, recorded in \
                 the run."
            ),
        )),
    }
}

/// Why `now` (cloud identities, as [`cloud_identities`] lists them) differs from `planned`
/// for a provider instance in both: the first such instance, naming the fields. Only the
/// account (project, subscription), region and tenant are compared, each only when both sides
/// know it: a value set on one side only (a role's derived account in one runner, exported keys
/// in the other) or unknown when planned (`unknown`) proves no other identity. The principal
/// and profile are compared only when the account is not known on both sides (two profiles,
/// with no account oxid can see, may be two accounts); with the account known on both, a
/// read-only plan role and an apply role of one account pass. Instances in only one list are
/// not compared. Pure.
pub fn cloud_mismatch(planned: &Value, now: &Value) -> Option<String> {
    const COMPARED: [&str; 3] = ["account", "region", "tenant"];
    let unknown = |e: &Value| -> Vec<String> {
        (e.get("unknown")
            .and_then(Value::as_array)
            .into_iter()
            .flatten())
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
    };
    let list = |v: &Value| v.as_array().cloned().unwrap_or_default();
    for p in list(planned) {
        let Some(n) = list(now)
            .into_iter()
            .find(|n| n.get("config") == p.get("config"))
        else {
            continue;
        };
        let skip = [unknown(&p), unknown(&n)].concat();
        let known = |e: &Value, k: &str| {
            !skip.iter().any(|s| s == k) && e.get(k).and_then(Value::as_str).is_some()
        };
        let account_known = known(&p, "account") && known(&n, "account");
        let fields: &[&str] = if account_known {
            &COMPARED
        } else {
            &["account", "region", "tenant", "principal", "profile"]
        };
        let differ: Vec<String> = (fields.iter())
            .filter(|k| !skip.iter().any(|s| s == *k))
            .filter_map(|k| {
                match (
                    p.get(*k).and_then(Value::as_str),
                    n.get(*k).and_then(Value::as_str),
                ) {
                    (Some(a), Some(b)) if a != b => {
                        Some(format!("{k} {a:?} when planned, {b:?} now"))
                    }
                    _ => None,
                }
            })
            .collect();
        if differ.is_empty() {
            continue;
        }
        let config = p.get("config").and_then(Value::as_str).unwrap_or("?");
        return Some(format!(
            "provider {config} is configured for another cloud identity ({})",
            differ.join("; ")
        ));
    }
    None
}

/// The cloud identities recorded so far, ordered by `config`.
pub fn cloud_identities() -> Option<serde_json::Value> {
    let list = CLOUD.lock().unwrap_or_else(|p| p.into_inner());
    (!list.is_empty()).then(|| Value::Array(list.clone()))
}

/// One identity entry: the allowlisted, non-credential configuration attributes of `source`,
/// with env fallbacks from `env` when the attribute is null. Pure.
pub fn cloud_identity(
    instance: &str,
    source: &str,
    config: &Value,
    env: impl Fn(&str) -> Option<String>,
) -> Value {
    // A config string: known (no NUL, so never the unknown sentinel) and sanitized.
    let string = |v: &Value| -> Option<String> {
        let s = v.as_str()?;
        if s.contains('\0') {
            return None;
        }
        sanitize(s, CAP)
    };
    let from_env = |names: &[&str]| -> Option<(String, String)> {
        names.iter().find_map(|&n| {
            let v = env(n).filter(|v| !v.is_empty())?;
            Some((sanitize(&v, CAP)?, format!("env:{n}")))
        })
    };
    // The configured value; env only when the attribute is null. An unknown or refused value
    // stays unrecorded rather than replaced by env, which may not be what the provider uses.
    let pick = |v: Option<&Value>, names: &[&str]| match non_null(v) {
        Some(v) => string(v).map(|s| (s, "config".to_string())),
        None => from_env(names),
    };
    let attr = |a: &str, names: &[&str]| pick(config.get(a), names);
    // Unknown until apply (from a resource or a data source not read yet): the sentinel is a
    // string with a NUL. Recorded as `unknown`, so a saved plan's apply does not compare it.
    let unknown = |v: Option<&Value>| {
        non_null(v).is_some_and(|v| v.as_str().is_some_and(|s| s.contains('\0')))
    };
    let mut unknowns: Vec<&str> = Vec::new();

    let kind = source.rsplit('/').take(2).collect::<Vec<_>>();
    let mut fields: Vec<(&str, Option<(String, String)>)> = Vec::new();
    match kind[..] {
        ["aws", "hashicorp"] => {
            let role = non_null(block(config, "assume_role", "role_arn")).or(block(
                config,
                "assume_role_with_web_identity",
                "role_arn",
            ));
            let principal = pick(role, &["AWS_ROLE_ARN"]);
            let account = config
                .get("allowed_account_ids")
                .and_then(|a| a.as_array())
                .filter(|a| a.len() == 1)
                .and_then(|a| string(a.first()?))
                .map(|v| (v, "config".to_string()))
                .or_else(|| {
                    let arn = &principal.as_ref()?.0;
                    arn_account(arn).map(|a| (a, "derived".to_string()))
                });
            let ids = config.get("allowed_account_ids");
            let ids_unknown = unknown(ids)
                || (ids.and_then(Value::as_array))
                    .is_some_and(|a| a.iter().any(|v| unknown(Some(v))));
            if unknown(config.get("region")) {
                unknowns.push("region");
            }
            if ids_unknown || (account.is_none() && unknown(role)) {
                unknowns.push("account");
            }
            if unknown(role) {
                unknowns.push("principal");
            }
            fields.push((
                "region",
                attr("region", &["AWS_REGION", "AWS_DEFAULT_REGION"]),
            ));
            fields.push(("account", account));
            fields.push(("principal", principal));
            fields.push(("profile", attr("profile", &["AWS_PROFILE"])));
        }
        ["google" | "google-beta", "hashicorp"] => {
            for (attr, field) in [("project", "account"), ("region", "region")] {
                if unknown(config.get(attr)) {
                    unknowns.push(field);
                }
            }
            fields.push((
                "account",
                attr(
                    "project",
                    &[
                        "GOOGLE_PROJECT",
                        "GOOGLE_CLOUD_PROJECT",
                        "CLOUDSDK_CORE_PROJECT",
                    ],
                ),
            ));
            fields.push(("region", attr("region", &["GOOGLE_REGION"])));
            fields.push((
                "principal",
                attr(
                    "impersonate_service_account",
                    &["GOOGLE_IMPERSONATE_SERVICE_ACCOUNT"],
                ),
            ));
        }
        ["azurerm", "hashicorp"] => {
            for (attr, field) in [("subscription_id", "account"), ("tenant_id", "tenant")] {
                if unknown(config.get(attr)) {
                    unknowns.push(field);
                }
            }
            fields.push(("account", attr("subscription_id", &["ARM_SUBSCRIPTION_ID"])));
            fields.push(("tenant", attr("tenant_id", &["ARM_TENANT_ID"])));
            fields.push(("principal", attr("client_id", &["ARM_CLIENT_ID"])));
        }
        _ => {}
    }
    let mut entry = Map::new();
    entry.insert("provider".into(), json!(sanitize(source, CAP)));
    entry.insert("config".into(), json!(sanitize(instance, CAP)));
    let mut sources = Map::new();
    for (name, value) in fields {
        if let Some((v, label)) = value {
            entry.insert(name.into(), json!(v));
            sources.insert(name.into(), json!(label));
        }
    }
    if !sources.is_empty() {
        entry.insert("sources".into(), Value::Object(sources));
    }
    if !unknowns.is_empty() {
        entry.insert("unknown".into(), json!(unknowns));
    }
    Value::Object(entry)
}

fn non_null(v: Option<&Value>) -> Option<&Value> {
    v.filter(|v| !v.is_null())
}

/// A nested block's attribute: the block is a list of one, or an object.
fn block<'a>(config: &'a Value, name: &str, attr: &str) -> Option<&'a Value> {
    let b = config.get(name)?;
    b.as_array().map_or(Some(b), |a| a.first())?.get(attr)
}

/// The account of `arn:<partition>:iam::<12 digits>:...`.
fn arn_account(arn: &str) -> Option<String> {
    let mut p = arn.splitn(6, ':');
    let (arn_, _partition, service, region, account) =
        (p.next()?, p.next()?, p.next()?, p.next()?, p.next()?);
    let ok = arn_ == "arn"
        && service == "iam"
        && region.is_empty()
        && account.len() == 12
        && account.bytes().all(|b| b.is_ascii_digit())
        && p.next().is_some();
    ok.then(|| account.to_string())
}

// ─── Provider environment (5.3, 5.4) ───

/// Collector header variables: they often carry API keys, and providers never need them.
const OTLP_HEADERS: [&str; 4] = [
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
];

/// Collector endpoint variables: removed only when they hold credentials (URL userinfo).
const OTLP_ENDPOINTS: [&str; 4] = [
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
];

/// Whether `url` may carry a credential: userinfo (`https://user:pass@host`, or
/// `user:pass@host`, which a URL parser reads as a scheme and a path; any `@` counts), or a
/// query or fragment (`?token=…`).
fn may_hold_credentials(url: &str) -> bool {
    url.contains(['@', '?', '#'])
}

/// Whether `name` is one of oxid's own secrets, which no provider or provisioner receives: every
/// `OXID_STATE_*` (passphrases, the encryption block, 0.10's pgcrypto key), `TF_ENCRYPTION` (it
/// can hold a passphrase), the database URLs, every `OXID_*PASSWORD*` and the state backends'
/// own credentials ([`BACKEND_ONLY_SECRETS`]). `PG*` stays: the
/// `postgresql` provider reads it. A provisioner that needs one names it in `environment`.
pub fn is_oxid_secret_var(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    upper.starts_with("OXID_STATE_")
        || matches!(
            upper.as_str(),
            "TF_ENCRYPTION" | "OXID_DATABASE_URL" | "OXID_QUERY_DATABASE_URL"
        )
        || (upper.starts_with("OXID_") && upper.contains("PASSWORD"))
        || BACKEND_ONLY_SECRETS.contains(&upper.as_str())
}

/// Credentials only a state backend reads (`pg`, `http`, `azurerm`, `gcs`), never a provider.
const BACKEND_ONLY_SECRETS: [&str; 6] = [
    "PG_CONN_STR",
    "TF_HTTP_PASSWORD",
    "TF_HTTP_USERNAME",
    "ARM_ACCESS_KEY",
    "ARM_SAS_TOKEN",
    "GOOGLE_BACKEND_CREDENTIALS",
];

/// A provider's environment changes, from the variable lookup `get`: the variables to set,
/// and the names to remove (the collector headers, endpoints that may hold credentials, and
/// oxid's own secrets of this process's environment, see [`is_oxid_secret_var`]). The
/// user-agent tag is appended to the user's own value (unless it already holds it, or
/// `OXID_NO_USER_AGENT_TAG=1`); nothing else is changed.
pub fn child_env(get: impl Fn(&str) -> Option<String>) -> (Vec<(String, String)>, Vec<String>) {
    let mut set = Vec::new();
    if get("OXID_NO_USER_AGENT_TAG").as_deref() != Some("1") {
        let token = format!("oxid-invocation/{}", invocation_id());
        // The AWS and Google providers both append it; Google also appends its own
        // GOOGLE_TERRAFORM_USERAGENT_EXTENSION, so tagging that too sent the token twice.
        let name = "TF_APPEND_USER_AGENT";
        let value = match get(name) {
            Some(v) if v.contains(&token) => None,
            Some(v) if !v.trim().is_empty() => Some(format!("{v} {token}")),
            _ => Some(token.clone()),
        };
        if let Some(value) = value {
            set.push((name.to_string(), value));
        }
    }
    let endpoints = OTLP_ENDPOINTS
        .into_iter()
        .filter(|n| get(n).is_some_and(|v| may_hold_credentials(&v)));
    let remove = OTLP_HEADERS.into_iter().chain(endpoints).map(String::from);
    // Also the TF_VAR_ of a variable the state's key provider reads (`passphrase = var.x`).
    let key_vars = crate::state::keys::key_variable_envs();
    let secrets = std::env::vars_os()
        .filter_map(|(k, _)| k.into_string().ok())
        .filter(|k| is_oxid_secret_var(k) || key_vars.contains(k));
    (set, remove.chain(secrets).collect())
}

/// A plan file's `made_by`, with every field sanitized: the file can be rewritten by anyone
/// who can write it.
pub fn sanitize_plan_maker(maker: PlanMaker) -> PlanMaker {
    let s = |v: Option<String>| v.and_then(|v| sanitize(&v, CAP));
    PlanMaker {
        invocation_id: s(maker.invocation_id),
        initiator_kind: s(maker.initiator_kind)
            .filter(|k| matches!(k.as_str(), "human" | "agent" | "ci" | "unknown")),
        actor: s(maker.actor),
        actor_source: s(maker.actor_source),
        agent: s(maker.agent),
        ci_system: s(maker.ci_system),
        ci_run_url: maker
            .ci_run_url
            .and_then(|v| sanitize(&v, usize::MAX))
            .filter(|v| v.len() <= CAP),
        vcs_commit: s(maker.vcs_commit),
        reason: maker.reason.and_then(|v| sanitize(&v, REASON_CAP)),
        trace_id: s(maker.trace_id),
    }
}
