//! `oxid init` installs modules (design 0002, T8): registry discovery and downloads, git,
//! https archives, the `modules.json` manifest and Oxid's pins, against a local HTTP server
//! and local git repositories (no internet; the one `#[ignore]`d test at the bottom uses the
//! public registry). The local fetches need the debug-only `OXID_TEST_FAULT=allow-local:modules`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use oxid::config::module_source::parse_source;

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// One request the test server saw: path with query, and its Authorization header.
#[derive(Clone, Debug)]
struct Seen {
    path: String,
    auth: Option<String>,
}

type Reply = (u16, Vec<(String, String)>, Vec<u8>);
type Routes = Arc<Mutex<HashMap<String, Reply>>>;

/// A plain HTTP server on 127.0.0.1 answering from `routes` (path without query) and
/// recording every request.
struct Server {
    port: u16,
    routes: Routes,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    fn start() -> Server {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let routes: Routes = Default::default();
        let seen: Arc<Mutex<Vec<Seen>>> = Default::default();
        let (r, s) = (routes.clone(), seen.clone());
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(mut sock) = sock else { continue };
                let mut req = Vec::new();
                let mut buf = [0u8; 4096];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                    match sock.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&buf[..n]),
                    }
                }
                let text = String::from_utf8_lossy(&req).to_string();
                let path = text.split(' ').nth(1).unwrap_or("").to_string();
                let auth = text
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    .map(|l| l["authorization:".len()..].trim().to_string());
                s.lock().unwrap().push(Seen {
                    path: path.clone(),
                    auth,
                });
                let key = path.split('?').next().unwrap_or("").to_string();
                let (status, headers, body) = r.lock().unwrap().get(&key).cloned().unwrap_or((
                    404,
                    vec![],
                    b"not found".to_vec(),
                ));
                let mut head = format!("HTTP/1.1 {status} X\r\nConnection: close\r\n");
                if !headers.iter().any(|(k, _)| k == "Content-Length") {
                    head.push_str(&format!("Content-Length: {}\r\n", body.len()));
                }
                for (k, v) in headers {
                    head.push_str(&format!("{k}: {v}\r\n"));
                }
                head.push_str("\r\n");
                let _ = sock.write_all(head.as_bytes());
                let _ = sock.write_all(&body);
            }
        });
        Server { port, routes, seen }
    }

    fn host(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    fn route(&self, path: &str, status: u16, headers: &[(&str, &str)], body: &[u8]) {
        let headers = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        self.routes
            .lock()
            .unwrap()
            .insert(path.to_string(), (status, headers, body.to_vec()));
    }

    fn json(&self, path: &str, body: &str) {
        self.route(
            path,
            200,
            &[("Content-Type", "application/json")],
            body.as_bytes(),
        );
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// A registry at this server: `/.well-known/terraform.json` with `modules_v1` and the
    /// versions of `ns/name/system`.
    fn registry(&self, modules_v1: &str, module: &str, versions: &[&str]) {
        self.json(
            "/.well-known/terraform.json",
            &format!(r#"{{"modules.v1":"{modules_v1}"}}"#),
        );
        let list: Vec<String> = versions
            .iter()
            .map(|v| format!(r#"{{"version":"{v}"}}"#))
            .collect();
        let base = match modules_v1.strip_prefix("http://") {
            Some(abs) => format!("/{}", abs.split_once('/').unwrap().1),
            None => modules_v1.to_string(),
        };
        self.json(
            &format!("{base}{module}/versions"),
            &format!(r#"{{"modules":[{{"versions":[{}]}}]}}"#, list.join(",")),
        );
    }
}

/// A test project: a temporary working directory with an isolated HOME and git config.
struct Project {
    dir: tempfile::TempDir,
    home: tempfile::TempDir,
}

impl Project {
    fn new(main_tf: &str) -> Project {
        let p = Project {
            dir: tempfile::tempdir().unwrap(),
            home: tempfile::tempdir().unwrap(),
        };
        p.write("main.tf", main_tf);
        std::fs::write(p.home.path().join(".gitconfig"), "").unwrap();
        p
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn write(&self, rel: &str, text: &str) {
        let path = self.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn read(&self, rel: &str) -> String {
        std::fs::read_to_string(self.path().join(rel)).unwrap()
    }

    fn oxid(&self, args: &[&str]) -> assert_cmd::Command {
        let mut cmd = assert_cmd::Command::cargo_bin("oxid").unwrap();
        cmd.current_dir(self.path())
            .args(args)
            .env("HOME", self.home.path())
            .env("GIT_CONFIG_GLOBAL", self.home.path().join(".gitconfig"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("OXID_TEST_FAULT", "allow-local:modules")
            .env_remove("TF_CLI_CONFIG_FILE")
            .env_remove("NETRC")
            .env_remove("XDG_CONFIG_HOME");
        for (k, _) in std::env::vars() {
            if k.starts_with("TF_TOKEN_") {
                cmd.env_remove(k);
            }
        }
        cmd
    }

    /// `oxid init`: its output, failing the test if it fails.
    fn init_ok(&self, args: &[&str]) -> String {
        let mut all = vec!["init"];
        all.extend(args);
        let out = self.oxid(&all).output().unwrap();
        let text = output_text(&out);
        assert!(out.status.success(), "oxid init failed:\n{text}");
        text
    }

    /// `oxid init`'s error output, failing the test if it succeeds.
    fn init_err(&self) -> String {
        let out = self.oxid(&["init"]).output().unwrap();
        let text = output_text(&out);
        assert!(!out.status.success(), "oxid init succeeded:\n{text}");
        text
    }

    fn manifest(&self) -> serde_json::Value {
        serde_json::from_str(&self.read(".terraform/modules/modules.json")).unwrap()
    }

    fn lock(&self) -> serde_json::Value {
        serde_json::from_str(&self.read(".oxid/modules.lock.json")).unwrap()
    }
}

fn output_text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args([
            "-c",
            "protocol.file.allow=always",
            "-c",
            "init.defaultBranch=main",
        ])
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {}", output_text(&out));
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A git repository holding `files`, committed on `main`; returns it.
fn git_repo(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q"]);
    commit(dir.path(), files, "first");
    dir
}

fn commit(repo: &Path, files: &[(&str, &str)], message: &str) -> String {
    for (rel, text) in files {
        let path = repo.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git(repo, &["rev-parse", "HEAD"])
}

fn file_url(dir: &Path) -> String {
    let path = dir.canonicalize().unwrap().display().to_string();
    // Windows: `file:///C:/...`, without the `\\?\` prefix canonicalize adds.
    let path = path.trim_start_matches(r"\\?\").replace('\\', "/");
    match path.starts_with('/') {
        true => format!("file://{path}"),
        false => format!("file:///{path}"),
    }
}

const CHILD: &str = r#"variable "name" {
  type    = string
  default = "x"
}

output "name" {
  value = var.name
}
"#;

fn tar_gz(entries: &[(&str, tar::EntryType, &[u8], Option<&str>)]) -> Vec<u8> {
    let enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut b = tar::Builder::new(enc);
    for (name, ty, data, link) in entries {
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(*ty);
        h.set_size(data.len() as u64);
        h.set_mode(0o644);
        if let Some(l) = link {
            h.set_link_name(l).unwrap();
        }
        // set_path refuses `..` and absolute paths: write the raw name.
        let raw = &mut h.as_old_mut().name;
        raw[..name.len()].copy_from_slice(name.as_bytes());
        h.set_cksum();
        b.append(&h, *data).unwrap();
    }
    b.into_inner().unwrap().finish().unwrap()
}

fn zip_of(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, data) in entries {
        w.start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        w.write_all(data).unwrap();
    }
    w.finish().unwrap().into_inner()
}

fn registry_main(host: &str, version: &str) -> String {
    format!("module \"m\" {{\n  source  = \"{host}/acme/m/null\"\n  version = \"{version}\"\n}}\n")
}

// ─── Registry ────────────────────────────────────────────────────────────────

/// Relative `modules.v1`, a `204` with `X-Terraform-Get`, version selection, an annotated tag
/// peeled to its commit, the manifest in Terraform's format, and no `.git` left behind.
#[test]
fn test_registry_module_installs_from_204_and_annotated_tag() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    git(repo.path(), &["tag", "-a", "v1.1.0", "-m", "release"]);
    let commit_id = git(repo.path(), &["rev-parse", "v1.1.0^{commit}"]);
    let tag_object = git(repo.path(), &["rev-parse", "v1.1.0"]);
    assert_ne!(commit_id, tag_object);

    let server = Server::start();
    server.registry("/v1/modules/", "acme/m/null", &["1.0.0", "1.1.0", "2.0.0"]);
    let location = format!("git::{}?ref=v1.1.0", file_url(repo.path()));
    server.route(
        "/v1/modules/acme/m/null/1.1.0/download",
        204,
        &[("X-Terraform-Get", &location)],
        b"",
    );

    let p = Project::new(&registry_main(&server.host(), "~> 1.0"));
    p.init_ok(&[]);
    assert_eq!(
        p.read(".terraform/modules/modules.json"),
        format!(
            r#"{{"Modules":[{{"Key":"","Source":"","Dir":"."}},{{"Key":"m","Source":"{}/acme/m/null","Version":"1.1.0","Dir":".terraform/modules/m"}}]}}"#,
            server.host()
        )
    );
    assert_eq!(p.read(".terraform/modules/m/main.tf"), CHILD);
    assert!(!p.path().join(".terraform/modules/m/.git").exists());
    let lock = p.lock();
    assert_eq!(lock["modules"]["m"]["commit"], commit_id.as_str());
    assert_eq!(lock["modules"]["m"]["version"], "1.1.0");
    assert!(lock["modules"]["m"]["h1"]
        .as_str()
        .unwrap()
        .starts_with("h1:"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(p.path().join(".oxid/modules.lock.json"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // The tree loads (module refusal switched off): validate reads it without fetching.
    p.oxid(&["validate"]).assert().success();
}

/// A registry listing a moving major tag (`2`, as cloudposse's) before `2.0.0`: `version =
/// "2.0.0"` (or `"v2.0.0"`, as OpenTofu reads it) installs the 2.0.0 release, not the tag that
/// follows the latest 2.x.
#[test]
fn test_registry_exact_version_beats_floating_major_tag() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    git(repo.path(), &["tag", "v2.0.0"]);
    let release = git(repo.path(), &["rev-parse", "v2.0.0^{commit}"]);
    commit(repo.path(), &[("extra.tf", "# 2.1.0\n")], "2.1.0");
    git(repo.path(), &["tag", "v2"]);

    let server = Server::start();
    server.registry("/v1/modules/", "acme/m/null", &["0", "2", "2.1.0", "2.0.0"]);
    for (version, tag) in [
        ("0", "v2"),
        ("2", "v2"),
        ("2.1.0", "v2"),
        ("2.0.0", "v2.0.0"),
    ] {
        let location = format!("git::{}?ref={tag}", file_url(repo.path()));
        server.route(
            &format!("/v1/modules/acme/m/null/{version}/download"),
            204,
            &[("X-Terraform-Get", &location)],
            b"",
        );
    }

    // A `v` prefix is go-version's: `v2.0.0` is 2.0.0, never the floating tag `0`.
    for constraint in [
        "2.0.0",
        "= 2.0.0",
        "2",
        "< 2.1",
        "v2.0.0",
        "= v2.0.0",
        "~> v2.0.0",
    ] {
        let p = Project::new(&registry_main(&server.host(), constraint));
        p.init_ok(&[]);
        let lock = p.lock();
        assert_eq!(lock["modules"]["m"]["version"], "2.0.0", "{constraint}");
        assert_eq!(
            lock["modules"]["m"]["commit"],
            release.as_str(),
            "{constraint}"
        );
        assert!(!p.path().join(".terraform/modules/m/extra.tf").exists());
    }
}

/// An absolute `modules.v1`, a `200` with a JSON location relative to the download URL, a
/// registry `//subdir` appended to the location's, and a child calling a registry module and a
/// local path inside the package, installed recursively.
#[test]
fn test_registry_200_relative_location_subdirs_and_nested_modules() {
    let server = Server::start();
    let host = server.host();
    let modules_v1 = format!("http://{host}/api/modules/");
    server.registry(&modules_v1, "acme/m/null", &["1.0.0"]);
    server.registry(&modules_v1, "acme/leaf/null", &["0.1.0", "0.2.0"]);
    let parent = format!(
        "module \"leaf\" {{\n  source  = \"{host}/acme/leaf/null\"\n  version = \"0.1.0\"\n}}\n\
         module \"local\" {{\n  source = \"../shared\"\n}}\n"
    );
    let archive = tar_gz(&[
        (
            "pkg/modules/x/main.tf",
            tar::EntryType::Regular,
            parent.as_bytes(),
            None,
        ),
        (
            "pkg/modules/shared/main.tf",
            tar::EntryType::Regular,
            CHILD.as_bytes(),
            None,
        ),
    ]);
    server.route("/files/m.tar.gz", 200, &[], &archive);
    server.json(
        "/api/modules/acme/m/null/1.0.0/download",
        r#"{"location":"../../../../../../files/m.tar.gz//pkg"}"#,
    );
    let leaf = zip_of(&[("main.tf", CHILD.as_bytes())]);
    server.route("/files/leaf.zip", 200, &[], &leaf);
    server.route(
        "/api/modules/acme/leaf/null/0.1.0/download",
        204,
        &[("X-Terraform-Get", "/files/leaf.zip")],
        b"",
    );

    let p = Project::new(&format!(
        "module \"m\" {{\n  source  = \"{host}/acme/m/null//modules/x\"\n  version = \"1.0.0\"\n}}\n"
    ));
    p.init_ok(&[]);
    let m = p.manifest();
    let records: Vec<(String, String, String)> = m["Modules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["Key"].as_str().unwrap().to_string(),
                r["Source"].as_str().unwrap().to_string(),
                r["Dir"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        records,
        vec![
            ("".into(), "".into(), ".".into()),
            (
                "m".into(),
                format!("{host}/acme/m/null//modules/x"),
                ".terraform/modules/m/pkg/modules/x".into()
            ),
            (
                "m.leaf".into(),
                format!("{host}/acme/leaf/null"),
                ".terraform/modules/m.leaf".into()
            ),
            (
                "m.local".into(),
                "../shared".into(),
                ".terraform/modules/m/pkg/modules/shared".into()
            ),
        ]
    );
    assert_eq!(p.read(".terraform/modules/m.leaf/main.tf"), CHILD);
    assert_eq!(p.lock()["modules"]["m"]["subdir"], "pkg/modules/x");
    p.oxid(&["validate"]).assert().success();
}

/// Tokens from the CLI configuration go to the registry host's API only: not to an archive on
/// another host, and never into output, the manifest or the lock.
#[test]
fn test_registry_token_sent_only_to_registry_host() {
    let registry = Server::start();
    let files = Server::start();
    registry.registry("/v1/modules/", "acme/m/null", &["1.0.0"]);
    files.route(
        "/m.zip",
        200,
        &[],
        &zip_of(&[("main.tf", CHILD.as_bytes())]),
    );
    let archive = format!("http://localhost:{}/m.zip", files.port);
    registry.route(
        "/v1/modules/acme/m/null/1.0.0/download",
        204,
        &[("X-Terraform-Get", &archive)],
        b"",
    );

    let p = Project::new(&registry_main(&registry.host(), "1.0.0"));
    let rc = p.home.path().join("oxid.tfrc");
    std::fs::write(
        &rc,
        format!(
            "credentials \"{}\" {{\n  token = \"s3cret-token\"\n}}\n",
            registry.host()
        ),
    )
    .unwrap();
    let out = p
        .oxid(&["init"])
        .env("TF_CLI_CONFIG_FILE", &rc)
        .output()
        .unwrap();
    let text = output_text(&out);
    assert!(out.status.success(), "{text}");
    assert!(!text.contains("s3cret"), "{text}");
    let seen = registry.seen();
    assert!(!seen.is_empty());
    assert!(
        seen.iter()
            .all(|s| s.auth.as_deref() == Some("Bearer s3cret-token")),
        "{seen:?}"
    );
    assert!(
        files.seen().iter().all(|s| s.auth.is_none()),
        "{:?}",
        files.seen()
    );
    for f in [".terraform/modules/modules.json", ".oxid/modules.lock.json"] {
        assert!(!p.read(f).contains("s3cret"), "{f}");
    }
}

/// Pins hold until `-upgrade`; a changed constraint reinstalls without it; an installed tree
/// that still matches its pin is not fetched again.
#[test]
fn test_pins_upgrade_and_changed_constraint() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    git(repo.path(), &["tag", "v1.1.0"]);
    commit(repo.path(), &[("v12.tf", "")], "1.2");
    git(repo.path(), &["tag", "v1.2.0"]);
    commit(repo.path(), &[("v2.tf", "")], "2.0");
    git(repo.path(), &["tag", "v2.0.0"]);
    let server = Server::start();
    for v in ["1.1.0", "1.2.0", "2.0.0"] {
        let location = format!("git::{}?ref=v{v}", file_url(repo.path()));
        server.route(
            &format!("/v1/modules/acme/m/null/{v}/download"),
            204,
            &[("X-Terraform-Get", &location)],
            b"",
        );
    }
    server.registry("/v1/modules/", "acme/m/null", &["1.1.0"]);
    let p = Project::new(&registry_main(&server.host(), "~> 1.0"));
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["m"]["version"], "1.1.0");

    // 1.2.0 appears: the pin holds, and nothing is downloaded again.
    server.registry("/v1/modules/", "acme/m/null", &["1.1.0", "1.2.0", "2.0.0"]);
    let before = server.seen().len();
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["m"]["version"], "1.1.0");
    assert_eq!(
        server.seen().len(),
        before,
        "an intact install is not fetched"
    );

    p.init_ok(&["-upgrade"]);
    assert_eq!(p.lock()["modules"]["m"]["version"], "1.2.0");
    assert!(p.path().join(".terraform/modules/m/v12.tf").exists());

    // A constraint the pin no longer meets reinstalls without -upgrade.
    p.write("main.tf", &registry_main(&server.host(), ">= 2.0"));
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["m"]["version"], "2.0.0");
    assert_eq!(p.manifest()["Modules"][1]["Version"], "2.0.0");
}

/// A registry location or `X-Terraform-Get` that names a refused form or another registry is
/// refused like a configured source (a relative path is resolved against the URL, as in
/// OpenTofu).
#[test]
fn test_registry_locations_go_through_the_refusals() {
    for (location, expect) in [
        ("file:///etc", "file:"),
        (
            "s3::https://bucket.s3.amazonaws.com/m.zip",
            "s3:: sources are not supported",
        ),
        (
            "git::git://example.com/r.git",
            "git:// protocol is not supported",
        ),
        ("hashicorp/consul/aws", "not a git or https package"),
    ] {
        let server = Server::start();
        server.registry("/v1/modules/", "acme/m/null", &["1.0.0"]);
        server.route(
            "/v1/modules/acme/m/null/1.0.0/download",
            204,
            &[("X-Terraform-Get", location)],
            b"",
        );
        let p = Project::new(&registry_main(&server.host(), "1.0.0"));
        let e = p.init_err();
        assert!(e.contains(expect), "{location}: {e}");
        assert!(!p.path().join(".terraform/modules/m").exists());
    }

    // The same through an https URL's X-Terraform-Get.
    let server = Server::start();
    server.route("/m", 200, &[("X-Terraform-Get", "file:///etc")], b"");
    let p = Project::new(&format!(
        "module \"m\" {{\n  source = \"http://{}/m\"\n}}\n",
        server.host()
    ));
    let e = p.init_err();
    assert!(e.contains("file:"), "{e}");
    assert!(
        server.seen().iter().any(|s| s.path == "/m?terraform-get=1"),
        "{:?}",
        server.seen()
    );
}

/// As go-getter: the `//subdir` an `X-Terraform-Get` answer names becomes the package root, and
/// the configured `//subdir` is the module's directory inside it.
#[test]
fn test_terraform_get_subdir_is_the_package_root() {
    let server = Server::start();
    let archive = zip_of(&[("top.tf", b""), ("inner/outer/main.tf", CHILD.as_bytes())]);
    server.route("/a.zip", 200, &[], &archive);
    let location = format!("http://{}/a.zip//inner", server.host());
    server.route("/m", 200, &[("X-Terraform-Get", &location)], b"");
    let p = Project::new(&format!(
        "module \"m\" {{\n  source = \"http://{}/m//outer\"\n}}\n",
        server.host()
    ));
    p.init_ok(&[]);
    assert_eq!(
        p.manifest()["Modules"][1]["Dir"],
        ".terraform/modules/m/outer"
    );
    assert_eq!(p.read(".terraform/modules/m/outer/main.tf"), CHILD);
    assert!(!p.path().join(".terraform/modules/m/top.tf").exists());
    p.oxid(&["validate"]).assert().success();
}

// ─── Source forms ────────────────────────────────────────────────────────────

#[test]
fn test_refused_source_forms() {
    for (source, expect) in [
        (
            "s3::https://s3.amazonaws.com/b/m.zip",
            "s3:: sources are not supported",
        ),
        (
            "gcs::https://www.googleapis.com/storage/v1/b/m",
            "gcs:: sources are not supported",
        ),
        ("hg::https://example.com/r", "Mercurial"),
        ("bitbucket.org/o/r", "Bitbucket shorthand"),
        ("http://example.com/m.zip", "plain http://"),
        ("git::http://example.com/r.git", "plain http://"),
        ("git::git://example.com/r.git", "git:// protocol"),
        ("git://example.com/r.git", "git::https://"),
        ("file:///tmp/m", "file:"),
        ("file::/tmp/m", "file:: sources are not supported"),
        ("git::file:///tmp/r", "git::file://"),
        ("git::ext::sh -c touch% /tmp/pwned", "whitespace"),
        ("git::ext::sh%20-c%20id", "git::ext://"),
        ("/abs/path", "absolute paths"),
        ("git::https://example.com/r.git?sshkey=abc", "sshkey"),
        (
            "git::https://example.com/r.git?ref=-uupload-pack=touch",
            "invalid git ref",
        ),
        ("git::ssh://-oProxyCommand=x/r", "invalid host"),
        ("git::ssh://-oProxyCommand=x@h/r.git", "invalid user name"),
        (
            "git::ssh://a%20-oProxyCommand=x@h/r.git",
            "invalid user name",
        ),
        ("https://example.com/m.tar.bz2", "only .zip and .tar.gz"),
        ("https://example.com/m.tar.xz", "only .zip and .tar.gz"),
        (
            "https://user:pw@example.com/m.zip",
            "credentials in the URL",
        ),
        (
            "git::https://u:tok@example.com/r.git",
            "credentials in the URL",
        ),
        ("https://example.com/m.zip?checksum=md5:abc", "sha256"),
        ("oci::example.com/m", "OCI"),
        ("github.com/o/r//../x", "outside of the module package"),
        ("gitlab.com/o/r", "not a supported module source"),
        ("modules/x", "not a supported module source"),
    ] {
        let e = format!("{:#}", parse_source(source).expect_err(source));
        assert!(e.contains(expect), "{source}: {e}");
    }
}

#[test]
fn test_accepted_source_forms() {
    for (source, normalized) in [
        ("./m", "./m"),
        // As OpenTofu 1.11.5 writes them in modules.json.
        ("../", "./.."),
        ("../../m/", "../../m"),
        (".\\m\\n", "./m/n"),
        (
            "hashicorp/consul/aws",
            "registry.opentofu.org/hashicorp/consul/aws",
        ),
        (
            "app.terraform.io/acme/m/aws//sub",
            "app.terraform.io/acme/m/aws//sub",
        ),
        (
            "github.com/o/r?ref=v1",
            "git::https://github.com/o/r.git?ref=v1",
        ),
        (
            "git@github.com:o/r.git",
            "git::ssh://git@github.com/o/r.git",
        ),
        (
            "git::ssh://git@example.com/r.git?ref=v1&depth=1",
            "git::ssh://git@example.com/r.git?ref=v1&depth=1",
        ),
    ] {
        assert_eq!(parse_source(source).unwrap().to_string(), normalized);
    }
    let sum = "a".repeat(64);
    let s = format!("https://example.com/m.tgz//sub?checksum=sha256:{sum}");
    assert_eq!(parse_source(&s).unwrap().to_string(), s);
}

// ─── git ─────────────────────────────────────────────────────────────────────

/// A commit the server will not serve by id (protocol v0, no allow-reachable) is found by
/// fetching every branch and tag; a git source with a branch ref keeps its pinned commit until
/// -upgrade, even when the installed directory is gone.
#[test]
fn test_git_sha_fallback_and_branch_pin() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    let first = git(repo.path(), &["rev-parse", "HEAD"]);
    commit(repo.path(), &[("second.tf", "")], "second");

    let p = Project::new(&format!(
        "module \"g\" {{\n  source = \"git::{}?ref={first}\"\n}}\n",
        file_url(repo.path())
    ));
    std::fs::write(
        p.home.path().join(".gitconfig"),
        "[protocol]\n\tversion = 0\n",
    )
    .unwrap();
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["g"]["commit"], first.as_str());
    assert!(!p.path().join(".terraform/modules/g/second.tf").exists());

    // A branch: pinned to the commit it had at install.
    p.write(
        "main.tf",
        &format!(
            "module \"g\" {{\n  source = \"git::{}?ref=main\"\n}}\n",
            file_url(repo.path())
        ),
    );
    p.init_ok(&[]);
    let pinned = p.lock()["modules"]["g"]["commit"]
        .as_str()
        .unwrap()
        .to_string();
    let third = commit(repo.path(), &[("third.tf", "")], "third");
    std::fs::remove_dir_all(p.path().join(".terraform/modules/g")).unwrap();
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["g"]["commit"], pinned.as_str());
    assert!(!p.path().join(".terraform/modules/g/third.tf").exists());
    p.init_ok(&["-upgrade"]);
    assert_eq!(p.lock()["modules"]["g"]["commit"], third.as_str());
    assert!(p.path().join(".terraform/modules/g/third.tf").exists());
}

/// A `core.fsmonitor` command in the user's git config does not run when a module is fetched.
#[cfg(unix)]
#[test]
fn test_git_fetch_runs_no_fsmonitor() {
    use std::os::unix::fs::PermissionsExt;
    let repo = git_repo(&[("main.tf", CHILD)]);
    let p = Project::new(&format!(
        "module \"g\" {{\n  source = \"git::{}\"\n}}\n",
        file_url(repo.path())
    ));
    let marker = p.home.path().join("fsmonitor-ran");
    let hook = p.home.path().join("hook.sh");
    std::fs::write(
        &hook,
        format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        p.home.path().join(".gitconfig"),
        format!("[core]\n\tfsmonitor = {}\n", hook.display()),
    )
    .unwrap();
    p.init_ok(&[]);
    assert!(p.path().join(".terraform/modules/g/main.tf").exists());
    assert!(!marker.exists(), "the configured fsmonitor ran");
}

#[cfg(unix)]
#[test]
fn test_git_escaping_symlink_refused() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    std::os::unix::fs::symlink("../../../../etc/passwd", repo.path().join("evil")).unwrap();
    commit(repo.path(), &[], "evil");
    let p = Project::new(&format!(
        "module \"g\" {{\n  source = \"git::{}\"\n}}\n",
        file_url(repo.path())
    ));
    let e = p.init_err();
    assert!(e.contains("symlink evil points outside"), "{e}");
    assert!(!p.path().join(".terraform/modules/g").exists());
}

/// A `//subdir` reached through a symlink in the fetched tree must not move, or later delete,
/// a directory outside it.
#[cfg(unix)]
#[test]
fn test_terraform_get_subdir_through_escaping_symlink_refused() {
    let victim = tempfile::tempdir().unwrap();
    std::fs::create_dir(victim.path().join("target")).unwrap();
    std::fs::write(victim.path().join("target/keep.tf"), CHILD).unwrap();
    let repo = git_repo(&[("main.tf", CHILD)]);
    std::os::unix::fs::symlink(victim.path(), repo.path().join("a")).unwrap();
    commit(repo.path(), &[], "evil");
    let server = Server::start();
    let location = format!("git::{}//a/target", file_url(repo.path()));
    server.route("/m", 200, &[("X-Terraform-Get", &location)], b"");
    let p = Project::new(&format!(
        "module \"m\" {{\n  source = \"http://{}/m\"\n}}\n",
        server.host()
    ));
    let e = p.init_err();
    assert!(e.contains("outside"), "{e}");
    assert_eq!(
        std::fs::read_to_string(victim.path().join("target/keep.tf")).unwrap(),
        CHILD
    );
    assert!(!p.path().join(".terraform/modules/m").exists());
}

/// #180: the same on Windows, with a directory symlink committed (a junction cannot be): the
/// fetch fails and the directory it names survives, whether git checks it out as a link or as
/// a file.
#[cfg(windows)]
#[test]
fn test_terraform_get_subdir_through_escaping_link_refused_on_windows() {
    let victim = tempfile::tempdir().unwrap();
    std::fs::create_dir(victim.path().join("target")).unwrap();
    std::fs::write(victim.path().join("target/keep.tf"), CHILD).unwrap();
    let repo = git_repo(&[("main.tf", CHILD)]);
    if std::os::windows::fs::symlink_dir(victim.path(), repo.path().join("a")).is_err() {
        eprintln!("skipped: creating a directory symlink needs Developer Mode or admin");
        return;
    }
    git(repo.path(), &["-c", "core.symlinks=true", "add", "-A"]);
    git(repo.path(), &["commit", "-q", "-m", "evil"]);
    let server = Server::start();
    let location = format!("git::{}//a/target", file_url(repo.path()));
    server.route("/m", 200, &[("X-Terraform-Get", &location)], b"");
    let p = Project::new(&format!(
        "module \"m\" {{\n  source = \"http://{}/m\"\n}}\n",
        server.host()
    ));
    p.init_err();
    assert_eq!(
        std::fs::read_to_string(victim.path().join("target/keep.tf")).unwrap(),
        CHILD
    );
    assert!(!p.path().join(".terraform/modules/m").exists());
}

/// Submodules may not use file://, ext:: or git:// transports, even when the user's git
/// configuration allows file://.
#[test]
fn test_git_submodule_transports_refused() {
    let inner = git_repo(&[("x.tf", "")]);
    for (url, global) in [
        (
            file_url(inner.path()),
            "[protocol \"file\"]\n\tallow = always\n",
        ),
        (
            "ext::sh -c touch% /tmp/oxid-pwned".to_string(),
            "[protocol]\n\tallow = always\n",
        ),
        ("git://127.0.0.1:1/r.git".to_string(), ""),
    ] {
        let repo = git_repo(&[("main.tf", CHILD)]);
        std::fs::write(
            repo.path().join(".gitmodules"),
            format!("[submodule \"s\"]\n\tpath = s\n\turl = {url}\n"),
        )
        .unwrap();
        // Register the gitlink without fetching.
        let head = git(inner.path(), &["rev-parse", "HEAD"]);
        git(
            repo.path(),
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("160000,{head},s"),
            ],
        );
        git(repo.path(), &["add", ".gitmodules"]);
        git(repo.path(), &["commit", "-q", "-m", "submodule"]);
        let p = Project::new(&format!(
            "module \"g\" {{\n  source = \"git::{}\"\n}}\n",
            file_url(repo.path())
        ));
        std::fs::write(p.home.path().join(".gitconfig"), global).unwrap();
        let e = p.init_err();
        assert!(e.contains("git submodule failed"), "{url}: {e}");
        assert!(e.contains("not allowed"), "{url}: {e}");
        assert!(!Path::new("/tmp/oxid-pwned").exists());
    }
}

#[test]
fn test_git_missing_from_path() {
    let empty = tempfile::tempdir().unwrap();
    let p = Project::new("module \"g\" {\n  source = \"git::https://example.com/r.git\"\n}\n");
    let out = p
        .oxid(&["init"])
        .env("PATH", empty.path())
        .output()
        .unwrap();
    let e = output_text(&out);
    assert!(!out.status.success());
    assert!(e.contains("git is not installed"), "{e}");
    assert!(e.contains("registry modules"), "{e}");
}

// ─── Archives ────────────────────────────────────────────────────────────────

/// Serve `archive` as `m.<ext>` and run init on it: the error.
fn archive_error(archive: Vec<u8>, ext: &str) -> String {
    let server = Server::start();
    server.route(&format!("/m.{ext}"), 200, &[], &archive);
    let p = Project::new(&format!(
        "module \"a\" {{\n  source = \"http://{}/m.{ext}\"\n}}\n",
        server.host()
    ));
    let e = p.init_err();
    assert!(!p.path().join(".terraform/modules/a").exists(), "{e}");
    e
}

#[test]
fn test_archive_entries_refused() {
    use tar::EntryType::*;
    let file = |n: &'static str| (n, Regular, &b"x"[..], None);
    for (entries, expect) in [
        (vec![file("../evil.tf")], "leads outside"),
        (vec![file("a/../../evil.tf")], "leads outside"),
        (vec![file("/etc/evil.tf")], "absolute path"),
        (
            vec![("l", Symlink, &b""[..], Some("../../etc"))],
            "points outside",
        ),
        (
            vec![("l", Symlink, &b""[..], Some("/etc"))],
            "not a relative path",
        ),
        (
            vec![file("main.tf"), ("h", Link, &b""[..], Some("main.tf"))],
            "hard links",
        ),
        (
            vec![("dev", Char, &b""[..], None)],
            "hard links and devices",
        ),
        (
            vec![("fifo", Fifo, &b""[..], None)],
            "hard links and devices",
        ),
        (vec![file("Main.tf"), file("main.tf")], "appears twice"),
        // Inside only while the package sits in its temporary directory (`…/package`).
        (
            vec![
                file("x.tf"),
                ("evil.tf", Symlink, &b""[..], Some("../package/x.tf")),
            ],
            "points outside",
        ),
        // A chain: `d/s` points at the root, `d/x` would reach above it through `d/s/..`.
        // Windows copies a symlink's file, and refuses one that names a directory first.
        (
            vec![
                file("d/f.tf"),
                ("d/s", Symlink, &b""[..], Some("..")),
                ("d/x", Symlink, &b""[..], Some("s/../..")),
            ],
            if cfg!(windows) {
                "must name a file"
            } else {
                "points outside"
            },
        ),
        // Nothing is written through a symlink.
        (
            vec![
                ("l", Symlink, &b""[..], Some(".")),
                ("l/x", Symlink, &b""[..], Some(".")),
            ],
            if cfg!(windows) {
                "must name a file"
            } else {
                "inside another symlink"
            },
        ),
    ] {
        let e = archive_error(tar_gz(&entries), "tar.gz");
        assert!(
            e.contains(expect),
            "{entries:?}: {e}",
            entries = entries.iter().map(|e| e.0).collect::<Vec<_>>()
        );
    }
    let e = archive_error(zip_of(&[("../evil.tf", b"x")]), "zip");
    assert!(e.contains("leads outside"), "{e}");
}

#[test]
fn test_archive_checksum_and_caps() {
    let good = zip_of(&[("main.tf", CHILD.as_bytes())]);
    let server = Server::start();
    server.route("/m.zip", 200, &[], &good);
    let wrong = "0".repeat(64);
    let p = Project::new(&format!(
        "module \"a\" {{\n  source = \"http://{}/m.zip?checksum=sha256:{wrong}\"\n}}\n",
        server.host()
    ));
    let e = p.init_err();
    assert!(e.contains("checksum mismatch"), "{e}");
    let sum = oxid::provider::registry::sha256_hex(&good);
    p.write(
        "main.tf",
        &format!(
            "module \"a\" {{\n  source = \"http://{}/m.zip?checksum=sha256:{sum}\"\n}}\n",
            server.host()
        ),
    );
    p.init_ok(&[]);
    assert_eq!(p.lock()["modules"]["a"]["sha256"], sum.as_str());

    // Too many entries (an archive bomb by count).
    let names: Vec<String> = (0..100_001).map(|i| format!("f{i}")).collect();
    let entries: Vec<_> = names
        .iter()
        .map(|n| (n.as_str(), tar::EntryType::Regular, &b""[..], None))
        .collect();
    let e = archive_error(tar_gz(&entries), "tgz");
    assert!(e.contains("more than 100000 entries"), "{e}");

    // A download over the cap is refused from its Content-Length, before it is read.
    let server = Server::start();
    server.route("/big.zip", 200, &[("Content-Length", "314572800")], b"");
    let p = Project::new(&format!(
        "module \"a\" {{\n  source = \"http://{}/big.zip\"\n}}\n",
        server.host()
    ));
    let e = p.init_err();
    assert!(e.contains("larger than 256 MiB"), "{e}");
}

/// An archive that changed since it was pinned is refused when it is fetched again without
/// -upgrade, and accepted with it.
#[test]
fn test_changed_archive_refused_until_upgrade() {
    let server = Server::start();
    server.route(
        "/m.zip",
        200,
        &[],
        &zip_of(&[("main.tf", CHILD.as_bytes())]),
    );
    let p = Project::new(&format!(
        "module \"a\" {{\n  source = \"http://{}/m.zip\"\n}}\n",
        server.host()
    ));
    p.init_ok(&[]);
    server.route(
        "/m.zip",
        200,
        &[],
        &zip_of(&[("main.tf", b"# changed upstream\n")]),
    );
    std::fs::remove_dir_all(p.path().join(".terraform/modules/a")).unwrap();
    let e = p.init_err();
    assert!(e.contains("changed since it was pinned"), "{e}");
    assert!(!p.path().join(".terraform/modules/a").exists());
    p.init_ok(&["-upgrade"]);
    assert_eq!(
        p.read(".terraform/modules/a/main.tf"),
        "# changed upstream\n"
    );
}

/// ~/.netrc logins go to downloads, never to registry API calls (which take tokens only).
#[test]
fn test_netrc_login_sent_to_downloads_only() {
    let server = Server::start();
    server.registry("/v1/modules/", "acme/m/null", &["1.0.0"]);
    server.route(
        "/m.zip",
        200,
        &[],
        &zip_of(&[("main.tf", CHILD.as_bytes())]),
    );
    server.route(
        "/v1/modules/acme/m/null/1.0.0/download",
        204,
        &[("X-Terraform-Get", "/m.zip")],
        b"",
    );
    let p = Project::new(&registry_main(&server.host(), "1.0.0"));
    let netrc = p.home.path().join("netrc");
    std::fs::write(
        &netrc,
        format!("machine {} login user password pw-secret\n", server.host()),
    )
    .unwrap();
    let out = p.oxid(&["init"]).env("NETRC", &netrc).output().unwrap();
    let text = output_text(&out);
    assert!(out.status.success(), "{text}");
    assert!(!text.contains("pw-secret"), "{text}");
    for seen in server.seen() {
        let want = (seen.path == "/m.zip").then_some("Basic dXNlcjpwdy1zZWNyZXQ=");
        assert_eq!(seen.auth.as_deref(), want, "{seen:?}");
    }
}

/// netrc's `default` login goes only to the host the configuration names: not to one a
/// registry's `X-Terraform-Get` answer names.
#[test]
fn test_netrc_default_login_only_for_configured_hosts() {
    let server = Server::start();
    let other = Server::start();
    server.registry("/v1/modules/", "acme/m/null", &["1.0.0"]);
    let zip = zip_of(&[("main.tf", CHILD.as_bytes())]);
    server.route("/m.zip", 200, &[], &zip);
    server.route("/direct.zip", 200, &[], &zip);
    server.route("/hop.zip", 200, &[], &zip);
    other.route("/away.zip", 200, &[], &zip);
    server.route(
        "/v1/modules/acme/m/null/1.0.0/download",
        204,
        &[("X-Terraform-Get", "/m.zip")],
        b"",
    );
    // A configured source whose answer leads back to its own host, and one leading elsewhere.
    server.route("/get", 200, &[("X-Terraform-Get", "/hop.zip")], b"");
    let away = format!("http://{}/away.zip", other.host());
    server.route("/leave", 200, &[("X-Terraform-Get", &away)], b"");
    let p = Project::new(&format!(
        "{}module \"d\" {{\n  source = \"http://{h}/direct.zip\"\n}}\n\
         module \"h\" {{\n  source = \"http://{h}/get\"\n}}\n\
         module \"l\" {{\n  source = \"http://{h}/leave\"\n}}\n",
        registry_main(&server.host(), "1.0.0"),
        h = server.host()
    ));
    let netrc = p.home.path().join("netrc");
    std::fs::write(&netrc, "default login user password pw-secret\n").unwrap();
    let out = p.oxid(&["init"]).env("NETRC", &netrc).output().unwrap();
    let text = output_text(&out);
    assert!(out.status.success(), "{text}");
    let login = Some("Basic dXNlcjpwdy1zZWNyZXQ=");
    for seen in server.seen() {
        let configured = ["/direct.zip", "/get", "/hop.zip", "/leave"];
        let want = configured
            .contains(&seen.path.split('?').next().unwrap())
            .then_some(login);
        assert_eq!(seen.auth.as_deref(), want.flatten(), "{seen:?}");
    }
    for seen in other.seen() {
        assert_eq!(seen.auth, None, "{seen:?}");
    }
    assert!(other.seen().iter().any(|s| s.path == "/away.zip"));
}

/// A module calling itself is a cycle, not an endless (or exponential) install.
#[test]
fn test_module_cycles_refused_by_init() {
    let p = Project::new("module \"a\" {\n  source = \"./m\"\n}\n");
    p.write(
        "m/main.tf",
        "module \"x\" {\n  source = \"./\"\n}\nmodule \"y\" {\n  source = \"./\"\n}\n",
    );
    let e = p.init_err();
    assert!(e.contains("module.a.module.x"), "{e}");
    assert!(e.contains("module cycle"), "{e}");
}

/// A zip expanding past 1 GiB is refused while it is extracted.
#[test]
fn test_archive_expansion_cap() {
    let one_mib = vec![0u8; 1 << 20];
    let seed = zip_of(&[("z", &one_mib)]);
    let mut src = zip::ZipArchive::new(std::io::Cursor::new(seed)).unwrap();
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for i in 0..1025 {
        w.raw_copy_file_rename(src.by_index(0).unwrap(), format!("z{i}"))
            .unwrap();
    }
    let bomb = w.finish().unwrap().into_inner();
    assert!(bomb.len() < 4 << 20);
    let e = archive_error(bomb, "zip");
    assert!(e.contains("expands to more than 1024 MiB"), "{e}");
}

// ─── Installed trees ─────────────────────────────────────────────────────────

/// Commands that load the configuration never fetch: a module that is not installed, or whose
/// tree changed since oxid init, is refused with "run oxid init".
#[test]
fn test_modified_or_missing_install_refused_by_load() {
    let repo = git_repo(&[("main.tf", CHILD)]);
    let p = Project::new(&format!(
        "module \"g\" {{\n  source = \"git::{}\"\n}}\n",
        file_url(repo.path())
    ));
    let not_installed = |p: &Project| {
        let out = p.oxid(&["validate"]).output().unwrap();
        let e = output_text(&out);
        assert!(!out.status.success(), "{e}");
        assert!(e.contains("module.g"), "{e}");
        assert!(
            e.contains("not installed (or changed since oxid init); run oxid init"),
            "{e}"
        );
    };
    not_installed(&p);
    p.init_ok(&[]);
    p.oxid(&["validate"]).assert().success();

    p.write(".terraform/modules/g/main.tf", "# changed\n");
    not_installed(&p);
    p.init_ok(&[]);
    p.oxid(&["validate"]).assert().success();

    p.write(".terraform/modules/g/extra.tf", "");
    not_installed(&p);
    p.init_ok(&[]);

    // Another tool's manifest is not trusted: a changed source is not installed.
    p.write(
        "main.tf",
        &format!(
            "module \"g\" {{\n  source = \"git::{}?ref=main\"\n}}\n",
            file_url(repo.path())
        ),
    );
    not_installed(&p);
}

/// A configuration with modules installs and then loads (`validate` reads the installed tree).
#[test]
fn test_init_installs_then_validate_loads_modules() {
    let p = Project::new("module \"l\" {\n  source = \"./m\"\n}\n");
    p.write("m/main.tf", CHILD);
    p.init_ok(&[]);
    assert_eq!(
        p.read(".terraform/modules/modules.json"),
        r#"{"Modules":[{"Key":"","Source":"","Dir":"."},{"Key":"l","Source":"./m","Dir":"m"}]}"#
    );
    let out = p.oxid(&["validate"]).output().unwrap();
    assert!(out.status.success(), "{}", output_text(&out));
}

#[cfg(unix)]
#[test]
fn test_modules_dir_symlink_refused() {
    let p = Project::new("module \"l\" {\n  source = \"./m\"\n}\n");
    p.write("m/main.tf", CHILD);
    let elsewhere = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), p.path().join(".terraform")).unwrap();
    let e = p.init_err();
    assert!(e.contains(".terraform is a symlink"), "{e}");
    assert_eq!(std::fs::read_dir(elsewhere.path()).unwrap().count(), 0);
}

// ─── Public registry (network) ──────────────────────────────────────────────

/// Download only (no apply): terraform-aws-modules/vpc/aws 6.9.0 from registry.opentofu.org
/// resolves to tag v6.9.0's commit de96717f.
#[test]
#[ignore = "network: registry.opentofu.org and github.com"]
fn test_public_registry_vpc_module() {
    let p = Project::new(
        "module \"vpc\" {\n  source  = \"terraform-aws-modules/vpc/aws\"\n  version = \"6.9.0\"\n}\n",
    );
    let out = p.oxid(&["init"]).output().unwrap();
    // Providers may not be downloadable here; the modules must be installed either way.
    let _ = output_text(&out);
    assert_eq!(
        p.read(".terraform/modules/modules.json"),
        r#"{"Modules":[{"Key":"","Source":"","Dir":"."},{"Key":"vpc","Source":"registry.opentofu.org/terraform-aws-modules/vpc/aws","Version":"6.9.0","Dir":".terraform/modules/vpc"}]}"#
    );
    assert!(p.lock()["modules"]["vpc"]["commit"]
        .as_str()
        .unwrap()
        .starts_with("de96717f"));
    assert!(p.path().join(".terraform/modules/vpc/main.tf").exists());
}
