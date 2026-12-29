//! Design 0010, 6.1 (track R): `backends::remote::dependencies` reads what an HCP workspace
//! depends on with GET only, against a local mock of the HCP API (never a real organization):
//! execution mode, agent pool, variables without their values, variable sets (two pages), and
//! the source workspaces of inbound run triggers.

#[path = "common/stub.rs"]
mod stub;

use oxid::state::backends::remote::{dependencies, HcpVariable};
use stub::Stub;

/// A non-sensitive variable's value, which the vars answer carries.
const PLAIN_CANARY: &str = "PLAIN-VALUE-0XID";
/// A sensitive variable's value (HCP answers null; the mock sends it to be sure).
const SENSITIVE_CANARY: &str = "SENSITIVE-VALUE-0XID";

fn mock() -> Stub {
    Stub::start(|r| {
        if r.method != "GET" {
            return (405, "text/plain", "WRITE ATTEMPT".into());
        }
        if r.header("authorization") != Some("Bearer tok") {
            return (401, "application/json", "{}".into());
        }
        let api = "application/vnd.api+json";
        let path = r.path.split('?').next().unwrap_or("");
        let page2 = r.path.contains("page%5Bnumber%5D=2");
        match path {
            "/api/v2/organizations/org/workspaces/app" => (
                200,
                api,
                r#"{"data":{"id":"ws-1","attributes":{"name":"app","execution-mode":"agent"},"relationships":{"agent-pool":{"data":{"id":"apool-7","type":"agent-pools"}}}}}"#.into(),
            ),
            "/api/v2/workspaces/ws-1/vars" => (
                200,
                api,
                format!(
                    r#"{{"data":[{{"id":"var-1","type":"vars","attributes":{{"key":"region","value":"{PLAIN_CANARY}","category":"terraform","hcl":false,"sensitive":false}}}},{{"id":"var-2","type":"vars","attributes":{{"key":"AWS_SECRET_ACCESS_KEY","value":"{SENSITIVE_CANARY}","category":"env","hcl":false,"sensitive":true}}}}]}}"#
                ),
            ),
            "/api/v2/workspaces/ws-1/varsets" if !page2 => (
                200,
                api,
                r#"{"data":[{"id":"varset-1","attributes":{"name":"aws-creds"}}],"meta":{"pagination":{"current-page":1,"next-page":2}}}"#.into(),
            ),
            "/api/v2/workspaces/ws-1/varsets" => (
                200,
                api,
                r#"{"data":[{"id":"varset-2","attributes":{"name":"tags"}}],"meta":{"pagination":{"current-page":2,"next-page":null}}}"#.into(),
            ),
            "/api/v2/workspaces/ws-1/run-triggers" if r.path.contains("inbound") => (
                200,
                api,
                r#"{"data":[{"id":"rt-1","attributes":{"workspace-name":"app","sourceable-name":"network"}}]}"#.into(),
            ),
            _ => (404, "application/json", "{}".into()),
        }
    })
}

fn settings(stub: &Stub, token: &str) -> oxid::state::backends::Settings {
    serde_json::json!({
        "hostname": format!("127.0.0.1:{}", stub.port), "organization": "org",
        "token": token, "workspaces": { "name": "app" },
    })
    .as_object()
    .unwrap()
    .clone()
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn hcp_dependencies_get_only_and_never_a_value() {
    std::env::set_var("OXID_TEST_PLAIN_HTTP", "1");
    std::env::remove_var("TF_WORKSPACE");
    let stub = mock();
    let deps = block_on(dependencies("cloud", &settings(&stub, "tok"), "default")).unwrap();
    assert_eq!(deps.organization, "org");
    assert_eq!(deps.workspace, "app");
    assert_eq!(deps.execution_mode.as_deref(), Some("agent"));
    assert_eq!(deps.agent_pool_id.as_deref(), Some("apool-7"));
    assert_eq!(
        deps.variables,
        [
            HcpVariable {
                name: "region".into(),
                category: "terraform".into(),
                hcl: false,
                sensitive: false,
            },
            HcpVariable {
                name: "AWS_SECRET_ACCESS_KEY".into(),
                category: "env".into(),
                hcl: false,
                sensitive: true,
            },
        ]
    );
    assert_eq!(deps.variable_sets, ["aws-creds", "tags"]);
    assert_eq!(deps.run_triggers, ["network"]);
    // Neither value is kept: not in the result, as shown or as JSON.
    let shown = format!("{deps:?} {}", serde_json::to_string(&deps).unwrap());
    for canary in [PLAIN_CANARY, SENSITIVE_CANARY] {
        assert!(!shown.contains(canary), "{shown}");
    }
    let requests = stub.requests();
    assert!(requests.iter().all(|r| r.method == "GET"), "{requests:?}");
    assert!(
        (requests.iter()).any(|r| r.path.contains("run-triggers")
            && r.path.contains("filter%5Brun-trigger%5D%5Btype%5D=inbound")),
        "{requests:?}"
    );
    // A token that may not read the workspace: an error naming the status, not the token.
    let e = block_on(dependencies(
        "cloud",
        &settings(&stub, "tok-SECRET-0XID"),
        "default",
    ))
    .unwrap_err();
    let e = format!("{e:#}");
    assert!(e.contains("401") && !e.contains("SECRET"), "{e}");
}
