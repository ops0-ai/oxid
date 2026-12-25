//! `remote-exec` and `file` provisioners and `connection` blocks over SSH (design 0008, 3.3),
//! through the oxid binary with `terraform_data` (built in). The SSH scenarios run against
//! `linuxserver/openssh-server` in docker: a target and a bastion on one docker network, with
//! password, key, certificate and agent logins. Their expected text was compared with
//! `tofu apply` 1.11.5 on the same configurations. They are skipped without docker or
//! `ssh-keygen`; the containers and their network are removed at the end.

#![cfg(all(unix, feature = "postgres"))]

mod common;
#[path = "common/project.rs"]
mod project;

use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};

use project::{fails, ok, Db, Project};

const TARGET: &str = "oxid-0111-t5-ssh";
const BASTION: &str = "oxid-0111-t5-bastion";
const NETWORK: &str = "oxid-0111-t5-net";
/// Pinned: a new image cannot change what the test sees.
const IMAGE: &str = "linuxserver/openssh-server@sha256:a4fbc36e47f31ff1c2283d010e71f8b6579e546b4cba90dde14610eeb710dc05";
const PASSWORD: &str = "t5-Secret-pw";

/// `program args`: its standard output when it succeeds.
fn run(program: &str, args: &[&str]) -> Option<String> {
    let o = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .ok()?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).into_owned())
}

#[track_caller]
fn must(program: &str, args: &[&str]) -> String {
    run(program, args).unwrap_or_else(|| panic!("{program} {args:?} failed"))
}

/// A shell command in the target container: its output, or `None` when it fails.
fn on_target(script: &str) -> Option<String> {
    run("docker", &["exec", TARGET, "sh", "-c", script])
}

/// The two SSH servers and the keys that log in to them; removed when dropped.
struct Lab {
    keys: tempfile::TempDir,
    target_port: u16,
    bastion_port: u16,
    /// The target's ed25519 host key, and the bastion's (a wrong key for the target).
    target_key: String,
    bastion_key: String,
}

impl Lab {
    fn key(&self, name: &str) -> String {
        self.keys.path().join(name).display().to_string()
    }

    /// A `connection` block's arguments logging in to the target with the password.
    fn password_login(&self) -> String {
        format!(
            "host = \"127.0.0.1\"\n    port = {}\n    user = \"oxid\"\n    password = \"{PASSWORD}\"",
            self.target_port
        )
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        let _ = run("docker", &["rm", "-f", TARGET, BASTION]);
        let _ = run("docker", &["network", "rm", NETWORK]);
    }
}

/// The host port docker published for `name`'s port 2222.
fn published_port(name: &str) -> u16 {
    let out = must("docker", &["port", name, "2222/tcp"]);
    let line = out.lines().find(|l| l.starts_with("127.0.0.1:")).unwrap();
    line.rsplit(':').next().unwrap().trim().parse().unwrap()
}

/// Wait until the server on `port` sends its SSH banner.
fn wait_for_ssh(port: u16) {
    for _ in 0..120 {
        if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(2)));
            let mut buf = [0u8; 4];
            if s.read_exact(&mut buf).is_ok() && &buf == b"SSH-" {
                return;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    panic!("no SSH server on port {port}");
}

/// The ed25519 host key of the server on `port`, as `ssh-ed25519 AAAA...`.
fn host_key(port: u16) -> String {
    let out = must(
        "ssh-keyscan",
        &["-t", "ed25519", "-p", &port.to_string(), "127.0.0.1"],
    );
    let line = out.lines().find(|l| l.contains("ssh-ed25519")).unwrap();
    line.split_whitespace()
        .skip(1)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Start both servers (or `None`, skipped, without docker or the OpenSSH tools).
fn lab() -> Option<Lab> {
    if run("docker", &["info"]).is_none() {
        common::skip_without_linux_containers("docker unavailable");
        return None;
    }
    if run("ssh-keygen", &["-?"]).is_none() && !Path::new("/usr/bin/ssh-keygen").exists() {
        common::skip("ssh-keygen not found");
        return None;
    }
    // Without the image (and no registry to pull it from) the lab is skipped locally; under
    // CI, and once it is there, any failure fails the test.
    if run("docker", &["image", "inspect", IMAGE]).is_none()
        && run("docker", &["pull", IMAGE]).is_none()
    {
        common::skip(&format!("{IMAGE} not available"));
        return None;
    }
    let keys = tempfile::tempdir().unwrap();
    let k = |n: &str| keys.path().join(n).display().to_string();
    for (name, kind) in [
        ("id_ed25519", "ed25519"),
        ("id_rsa", "rsa"),
        ("id_cert", "ed25519"),
        ("id_cert_rsa", "rsa"),
        ("ca", "ed25519"),
    ] {
        must(
            "ssh-keygen",
            &["-q", "-t", kind, "-N", "", "-C", name, "-f", &k(name)],
        );
    }
    // `id_cert` and `id_cert_rsa` log in only with their certificates: their keys are not
    // authorized.
    for key in ["id_cert.pub", "id_cert_rsa.pub"] {
        must(
            "ssh-keygen",
            &["-q", "-s", &k("ca"), "-I", "oxid-t5", "-n", "oxid", &k(key)],
        );
    }
    let authorized = format!(
        "{}\n{}",
        std::fs::read_to_string(k("id_ed25519.pub")).unwrap().trim(),
        std::fs::read_to_string(k("id_rsa.pub")).unwrap().trim()
    );
    let _ = run("docker", &["rm", "-f", TARGET, BASTION]);
    let _ = run("docker", &["network", "create", NETWORK]);
    for name in [TARGET, BASTION] {
        let public_key = format!("PUBLIC_KEY={authorized}");
        let password = format!("USER_PASSWORD={PASSWORD}");
        must(
            "docker",
            &[
                "run",
                "-d",
                "--name",
                name,
                "--network",
                NETWORK,
                "-p",
                "127.0.0.1::2222",
                "-e",
                "PUID=1000",
                "-e",
                "PGID=1000",
                "-e",
                "USER_NAME=oxid",
                "-e",
                "PASSWORD_ACCESS=true",
                "-e",
                &password,
                "-e",
                &public_key,
                IMAGE,
            ],
        );
    }
    let mut lab = Lab {
        keys,
        target_port: 0,
        bastion_port: 0,
        target_key: String::new(),
        bastion_key: String::new(),
    };
    // The image writes its sshd_config at start: trust the CA on the target, let the bastion
    // forward TCP (off in the image), then restart both.
    for name in [TARGET, BASTION] {
        let ready = (0..120).any(|_| {
            let found = run(
                "docker",
                &["exec", name, "test", "-f", "/config/sshd/sshd_config"],
            );
            found.is_some() || {
                std::thread::sleep(std::time::Duration::from_millis(500));
                false
            }
        });
        assert!(ready, "{name} did not write its sshd_config");
    }
    let mut copy = Command::new("docker")
        .args(["exec", "-i", TARGET, "sh", "-c", "cat > /config/ca.pub"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let ca = std::fs::read(lab.key("ca.pub")).unwrap();
    copy.stdin.take().unwrap().write_all(&ca).unwrap();
    assert!(copy.wait().unwrap().success());
    must(
        "docker",
        &[
            "exec",
            TARGET,
            "sh",
            "-c",
            "echo 'TrustedUserCAKeys /config/ca.pub' >> /config/sshd/sshd_config",
        ],
    );
    must(
        "docker",
        &[
            "exec",
            BASTION,
            "sed",
            "-i",
            "s/^AllowTcpForwarding no/AllowTcpForwarding yes/",
            "/config/sshd/sshd_config",
        ],
    );
    must("docker", &["restart", TARGET, BASTION]);
    lab.target_port = published_port(TARGET);
    lab.bastion_port = published_port(BASTION);
    wait_for_ssh(lab.target_port);
    wait_for_ssh(lab.bastion_port);
    lab.target_key = host_key(lab.target_port);
    lab.bastion_key = host_key(lab.bastion_port);
    Some(lab)
}

/// `oxid args` in `p`, without the caller's SSH agent unless `env` names one.
fn oxid(p: &Project, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = p.cmd(args, &[]);
    cmd.env_remove("SSH_AUTH_SOCK").envs(env.iter().copied());
    cmd.output().unwrap()
}

fn apply(p: &Project, env: &[(&str, &str)]) -> Output {
    oxid(p, &["apply", "-auto-approve"], env)
}

/// An initialized project holding `config`, with the scripts and the directory the scenarios
/// upload.
fn project(db: &Db, config: &str) -> Project {
    let p = Project::new(db, config);
    std::fs::create_dir_all(p.join("dir/sub")).unwrap();
    p.write("dir/a.txt", "one\n");
    p.write("dir/sub/b.txt", "two\n");
    p.write("s1.sh", "echo from-script $1\nexit 0\n");
    p.write("s2.sh", "#!/bin/sh\necho second >&2\n");
    ok(oxid(&p, &["init"], &[]));
    p
}

/// `address status` of every resource row, sorted.
fn statuses(p: &Project) -> Vec<String> {
    let mut all: Vec<String> = (p.query("SELECT address || ' ' || status FROM resources"))
        .into_iter()
        .flatten()
        .collect();
    all.sort();
    all
}

/// The lines `address (provisioner): ...` of `out`, their prefix removed.
fn lines_of(out: &str, prefix: &str) -> Vec<String> {
    (out.lines())
        .filter_map(|l| l.strip_prefix(prefix))
        .map(str::to_string)
        .collect()
}

/// A fresh directory name on the target.
fn remote_dir() -> String {
    format!("/tmp/t5-{}", uuid::Uuid::new_v4().simple())
}

/// Scripts, inline commands and uploads of a file, `content` and a directory with and without
/// its trailing slash, with a password login; the output as OpenTofu prints it.
fn uploads_and_scripts(lab: &Lab) {
    let d = remote_dir();
    let p = project(
        &Db::Sqlite,
        &format!(
            r#"
resource "terraform_data" "a" {{
  connection {{
    {login}
  }}
  provisioner "remote-exec" {{
    inline = ["mkdir -p {d}/flat", "echo hello", "echo err >&2"]
  }}
  provisioner "remote-exec" {{
    scripts = ["s1.sh", "s2.sh"]
  }}
  provisioner "remote-exec" {{
    script = "s1.sh"
  }}
  provisioner "file" {{
    source      = "dir"
    destination = "{d}/nested"
  }}
  provisioner "file" {{
    source      = "dir/"
    destination = "{d}/flat"
  }}
  provisioner "file" {{
    content     = "hi there"
    destination = "{d}/c.txt"
  }}
  provisioner "file" {{
    source      = "dir/a.txt"
    destination = "{d}/copy.txt"
  }}
  provisioner "remote-exec" {{
    inline = ["echo mode-$(stat -c %a \"$0\")"]
  }}
  provisioner "remote-exec" {{
    inline = ["cd {d} && find . | sort", "cat c.txt"]
  }}
}}
"#,
            login = lab.password_login()
        ),
    );
    let out = ok(apply(&p, &[]));
    let shown = lines_of(&out, "terraform_data.a (remote-exec): ");
    let first: Vec<&str> = shown.iter().take(12).map(String::as_str).collect();
    assert_eq!(
        first,
        [
            "Connecting to remote host via SSH...",
            "  Host: 127.0.0.1",
            "  User: oxid",
            "  Password: true",
            "  Private key: false",
            "  Certificate: false",
            "  SSH Agent: false",
            "  Checking Host Key: false",
            "  Target Platform: unix",
            "Connected!",
            "hello",
            "err",
        ],
        "{out}"
    );
    // The uploaded script is owner-only, and the unpinned host is warned about once.
    assert!(shown.iter().any(|l| l == "mode-700"), "{out}");
    assert_eq!(
        out.matches("warning: connection to 127.0.0.1: host_key is not set")
            .count(),
        1,
        "{out}"
    );
    for line in ["from-script", "second"] {
        assert!(shown.iter().any(|l| l == line), "{line}: {out}");
    }
    let listing: Vec<&str> = (shown.iter())
        .map(String::as_str)
        .filter(|l| l.starts_with('.'))
        .collect();
    assert_eq!(
        listing,
        [
            ".",
            "./c.txt",
            "./copy.txt",
            "./flat",
            "./flat/a.txt",
            "./flat/sub",
            "./flat/sub/b.txt",
            "./nested",
            "./nested/a.txt",
            "./nested/sub",
            "./nested/sub/b.txt",
        ],
        "{out}"
    );
    assert_eq!(shown.last().map(String::as_str), Some("hi there"), "{out}");
    assert!(
        out.contains("terraform_data.a: Provisioning with 'file'..."),
        "{out}"
    );
    // `file` connects without the `Connecting` lines, as OpenTofu.
    assert!(!out.contains("(file):"), "{out}");
    assert_eq!(
        on_target(&format!("cat {d}/nested/sub/b.txt {d}/copy.txt")).as_deref(),
        Some("two\none\n")
    );
    assert_eq!(statuses(&p), ["terraform_data.a created"]);
    // Each script was emptied after it succeeded, as OpenTofu does (this runs first).
    assert_eq!(
        on_target("find /tmp -maxdepth 1 -name 'terraform_*.sh' -size +0").as_deref(),
        Some("")
    );
}

/// `on_failure = continue` goes on; `fail` stops the provisioners and leaves the object
/// tainted, with OpenTofu's text.
fn failures(lab: &Lab, db: &Db) {
    let d = remote_dir();
    let login = lab.password_login();
    let p = project(
        db,
        &format!(
            r#"
resource "terraform_data" "c" {{
  connection {{
    {login}
  }}
  provisioner "remote-exec" {{
    on_failure = continue
    inline     = ["exit 4"]
  }}
  provisioner "remote-exec" {{
    inline = ["touch {d}-after"]
  }}
}}
# A script path with a space and a shell character (one quoted word) and a script killed by
# a signal (Go's exit text).
resource "terraform_data" "sig" {{
  connection {{
    {login}
    script_path = "{d} a;b_%RAND%.sh"
  }}
  provisioner "remote-exec" {{
    on_failure = continue
    inline     = ["kill -TERM $$"]
  }}
}}
resource "terraform_data" "f" {{
  depends_on = [terraform_data.c]
  connection {{
    {login}
  }}
  provisioner "remote-exec" {{
    inline = ["echo failing", "exit 3"]
  }}
  provisioner "remote-exec" {{
    inline = ["touch {d}-never"]
  }}
}}
"#
        ),
    );
    let out = fails(apply(&p, &[]));
    assert!(
        out.contains(
            "terraform_data.c: remote-exec provisioner error: error executing \"/tmp/terraform_"
        ),
        "{out}"
    );
    assert!(
        out.contains("Process exited with status 4 (on_failure = continue: the apply goes on)"),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.f (remote-exec): failing"),
        "{out}"
    );
    assert!(
        out.contains(
            "terraform_data.f: remote-exec provisioner error: error executing \"/tmp/terraform_"
        ),
        "{out}"
    );
    assert!(out.contains("Process exited with status 3"), "{out}");
    assert!(on_target(&format!("test -f {d}-after")).is_some());
    assert!(on_target(&format!("test -f {d}-never")).is_none());
    assert_eq!(
        statuses(&p),
        [
            "terraform_data.c created",
            "terraform_data.f tainted",
            "terraform_data.sig created"
        ]
    );
    assert!(
        out.contains(&format!(
            "terraform_data.sig: remote-exec provisioner error: error executing \"{d} a;b_"
        )),
        "{out}"
    );
    // 143 = 128 + SIGTERM, whether the server reports the signal or its shell's status.
    assert!(out.contains("Process exited with status 143"), "{out}");
    // The script ran under its quoted name; nothing ran as `b_...`.
    assert_eq!(
        on_target(&format!("ls {d}' 'a\\;b_*.sh | wc -l")).map(|n| n.trim().to_string()),
        Some("1".to_string())
    );
}

/// A destroy-time `remote-exec` reads `self` and runs before the delete; the resource's
/// connection is used (merged with the provisioner's `user`).
fn destroy_time(lab: &Lab) {
    let p = project(
        &Db::Sqlite,
        &format!(
            r#"
resource "terraform_data" "d" {{
  connection {{
    host     = "127.0.0.1"
    port     = {port}
    user     = "nobody"
    password = "{PASSWORD}"
  }}
  provisioner "remote-exec" {{
    when   = destroy
    inline = ["echo bye ${{self.id}}"]
    connection {{
      user = "oxid"
    }}
  }}
}}
"#,
            port = lab.target_port
        ),
    );
    ok(apply(&p, &[]));
    let id = p
        .query("SELECT json_extract(attributes_json, '$.id') FROM resources")
        .into_iter()
        .flatten()
        .next()
        .unwrap();
    let out = ok(oxid(&p, &["destroy", "-auto-approve"], &[]));
    assert!(
        out.contains(&format!("terraform_data.d (remote-exec): bye {id}")),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.d (remote-exec):   User: oxid"),
        "{out}"
    );
    before(&out, "(remote-exec): bye", "Destruction complete");
    assert!(statuses(&p).is_empty());
}

#[track_caller]
fn before(text: &str, earlier: &str, later: &str) {
    let (a, b) = (text.find(earlier), text.find(later));
    assert!(
        a.is_some() && b.is_some() && a < b,
        "{earlier:?} not before {later:?}:\n{text}"
    );
}

/// `host_key` pins the target's key: the right one connects (an ed25519 key, though the server
/// prefers another type), a wrong one is refused until `timeout` and nothing runs.
fn host_keys(lab: &Lab) {
    let d = remote_dir();
    let p = project(
        &Db::Sqlite,
        &format!(
            r#"
resource "terraform_data" "good" {{
  connection {{
    host        = "127.0.0.1"
    port        = {port}
    user        = "oxid"
    private_key = file("{key}")
    host_key    = "{good}"
  }}
  provisioner "remote-exec" {{
    inline = ["echo keyed"]
  }}
}}
resource "terraform_data" "bad" {{
  connection {{
    host     = "127.0.0.1"
    port     = {port}
    user     = "oxid"
    password = "{PASSWORD}"
    host_key = "{bad}"
    timeout  = "3s"
  }}
  provisioner "remote-exec" {{
    inline = ["touch {d}-bad"]
  }}
}}
# The target pinned, a bastion without `bastion_host_key`: the bastion is checked against
# `host_key` (as OpenTofu), so a bastion with another key never gets the password.
resource "terraform_data" "jump" {{
  connection {{
    host         = "{TARGET}"
    port         = 2222
    user         = "oxid"
    password     = "{PASSWORD}"
    host_key     = "{good}"
    bastion_host = "127.0.0.1"
    bastion_port = {bastion_port}
    timeout      = "3s"
  }}
  provisioner "remote-exec" {{
    inline = ["touch {d}-jump"]
  }}
}}
"#,
            port = lab.target_port,
            key = lab.key("id_ed25519"),
            good = lab.target_key,
            bad = lab.bastion_key,
            bastion_port = lab.bastion_port,
        ),
    );
    let out = fails(apply(&p, &[]));
    assert!(
        out.contains("terraform_data.good (remote-exec): keyed"),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.good (remote-exec):   Checking Host Key: true"),
        "{out}"
    );
    assert!(!out.contains("is not set, so any host key"), "{out}");
    // The host, the key it presented and the pinned one, by type and SHA256 fingerprint.
    let fingerprint = |key: &str| {
        let key = russh::keys::parse_public_key_base64(key.split_whitespace().nth(1).unwrap());
        let key = key.unwrap();
        format!(
            "{} {}",
            key.algorithm().as_str(),
            key.fingerprint(russh::keys::HashAlg::Sha256)
        )
    };
    assert!(
        out.contains(&format!(
            "terraform_data.bad: remote-exec provisioner error: timeout - last error: SSH \
             authentication failed (oxid@127.0.0.1:{}): ssh: handshake failed: knownhosts: key \
             mismatch: 127.0.0.1 presented {}, host_key pins {}",
            lab.target_port,
            fingerprint(&lab.target_key),
            fingerprint(&lab.bastion_key),
        )),
        "{out}"
    );
    assert!(on_target(&format!("test -e {d}-bad")).is_none());
    assert!(
        out.contains(
            "terraform_data.jump: remote-exec provisioner error: timeout - last error: Error \
             connecting to bastion: ssh: handshake failed: knownhosts: key mismatch: 127.0.0.1 \
             presented ssh-ed25519 SHA256:"
        ),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.jump (remote-exec):   Checking Host Key: true"),
        "{out}"
    );
    assert!(on_target(&format!("test -e {d}-jump")).is_none());
    assert_eq!(
        statuses(&p),
        [
            "terraform_data.bad tainted",
            "terraform_data.good created",
            "terraform_data.jump tainted"
        ]
    );
}

/// Through the bastion (its password; the target by its docker name with an RSA key), with
/// the bastion's own `bastion_host_key`; certificate and agent logins on the target.
fn logins(lab: &Lab) {
    let agent_dir = tempfile::tempdir().unwrap();
    let sock = agent_dir.path().join("a.sock").display().to_string();
    let mut agent = Command::new("ssh-agent")
        .args(["-D", "-a", &sock])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..50 {
        if Path::new(&sock).exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let added = Command::new("ssh-add")
        .arg(lab.key("id_ed25519"))
        .env("SSH_AUTH_SOCK", &sock)
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(added.success());
    let p = project(
        &Db::Sqlite,
        &format!(
            r#"
resource "terraform_data" "jump" {{
  connection {{
    host              = "{TARGET}"
    port              = 2222
    user              = "oxid"
    private_key       = file("{rsa}")
    agent             = false
    bastion_host      = "127.0.0.1"
    bastion_port      = {bastion_port}
    bastion_password  = "{PASSWORD}"
    bastion_host_key  = "{bastion_key}"
  }}
  provisioner "remote-exec" {{
    inline = ["echo through-bastion"]
  }}
}}
resource "terraform_data" "cert" {{
  connection {{
    host        = "127.0.0.1"
    port        = {port}
    user        = "oxid"
    private_key = file("{cert_key}")
    certificate = file("{cert}")
    agent       = false
  }}
  provisioner "remote-exec" {{
    inline = ["echo by-certificate"]
  }}
}}
resource "terraform_data" "cert_rsa" {{
  connection {{
    host        = "127.0.0.1"
    port        = {port}
    user        = "oxid"
    private_key = file("{cert_rsa_key}")
    certificate = file("{cert_rsa}")
    agent       = false
  }}
  provisioner "remote-exec" {{
    inline = ["echo by-rsa-certificate"]
  }}
}}
resource "terraform_data" "agent" {{
  connection {{
    host = "127.0.0.1"
    port = {port}
    user = "oxid"
  }}
  provisioner "remote-exec" {{
    inline = ["echo by-agent"]
  }}
}}
"#,
            rsa = lab.key("id_rsa"),
            bastion_port = lab.bastion_port,
            bastion_key = lab.bastion_key,
            port = lab.target_port,
            cert_key = lab.key("id_cert"),
            cert = lab.key("id_cert-cert.pub"),
            cert_rsa_key = lab.key("id_cert_rsa"),
            cert_rsa = lab.key("id_cert_rsa-cert.pub"),
        ),
    );
    let out = apply(&p, &[("SSH_AUTH_SOCK", sock.as_str())]);
    let _ = agent.kill();
    let _ = agent.wait();
    let out = ok(out);
    // The bastion is pinned (`bastion_host_key`), the target behind it is not: warned.
    assert!(
        out.contains(&format!(
            "warning: connection to {TARGET}: host_key is not set"
        )),
        "{out}"
    );
    assert!(!out.contains("warning: bastion 127.0.0.1"), "{out}");
    let jump = lines_of(&out, "terraform_data.jump (remote-exec): ");
    let bastion: Vec<&str> = (jump.iter())
        .map(String::as_str)
        .skip_while(|l| *l != "Using configured bastion host...")
        .take(8)
        .collect();
    assert_eq!(
        bastion,
        [
            "Using configured bastion host...",
            "  Host: 127.0.0.1",
            "  User: oxid",
            "  Password: true",
            "  Private key: true",
            "  Certificate: false",
            "  SSH Agent: false",
            "  Checking Host Key: true",
        ],
        "{out}"
    );
    assert!(jump.iter().any(|l| l == "through-bastion"), "{out}");
    assert!(
        out.contains("terraform_data.cert (remote-exec):   Certificate: true"),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.cert (remote-exec): by-certificate")
            && out.contains("terraform_data.cert_rsa (remote-exec): by-rsa-certificate"),
        "{out}"
    );
    // `agent` unset with `SSH_AUTH_SOCK` set: the agent is used, as OpenTofu.
    assert!(
        out.contains("terraform_data.agent (remote-exec):   SSH Agent: true"),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.agent (remote-exec): by-agent"),
        "{out}"
    );
}

/// The connection's password, not marked sensitive, shows nowhere: not in the output, the
/// errors, the state, the journal or the logs.
fn secrets(lab: &Lab) {
    let p = project(
        &Db::Sqlite,
        &format!(
            r#"
variable "pw" {{
  default = "{PASSWORD}"
}}
resource "terraform_data" "s" {{
  connection {{
    host     = "127.0.0.1"
    port     = {port}
    user     = "oxid"
    password = var.pw
  }}
  provisioner "remote-exec" {{
    inline = ["echo said ${{var.pw}}", "exit 2"]
  }}
}}
"#,
            port = lab.target_port
        ),
    );
    let log = p.join(".oxid/trace.log").display().to_string();
    let out = fails(apply(
        &p,
        &[("TF_LOG", "TRACE"), ("TF_LOG_PATH", log.as_str())],
    ));
    assert!(
        std::fs::metadata(&log).is_ok_and(|m| m.len() > 0),
        "no log written"
    );
    assert!(
        out.contains("terraform_data.s (remote-exec): said (sensitive value)"),
        "{out}"
    );
    assert!(!out.contains(PASSWORD), "{out}");
    assert_eq!(statuses(&p), ["terraform_data.s tainted"]);
    let mut stack = vec![p.join(".oxid")];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap_or_default();
                let found = bytes
                    .windows(PASSWORD.len())
                    .any(|w| w == PASSWORD.as_bytes());
                assert!(!found, "the password is in {}", path.display());
            }
        }
    }
}

#[test]
fn test_ssh_provisioners_against_openssh_server() {
    let Some(lab) = lab() else {
        return;
    };
    uploads_and_scripts(&lab);
    failures(&lab, &Db::Sqlite);
    if let Some(db) = Db::pg() {
        failures(&lab, &db);
    }
    destroy_time(&lab);
    host_keys(&lab);
    logins(&lab);
    secrets(&lab);
}

/// What fails at apply before any server answers: no connection, a computed WinRM type and a
/// closed port (retried until `timeout`). Each object is created and left tainted, as OpenTofu
/// leaves it.
fn without_server(db: &Db) {
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let p = project(
        db,
        &format!(
            r#"
variable "kind" {{
  default = "winrm"
}}
resource "terraform_data" "none" {{
  provisioner "file" {{
    content     = "x"
    destination = "/tmp/x"
  }}
}}
resource "terraform_data" "winrm" {{
  connection {{
    type = var.kind
    host = "127.0.0.1"
  }}
  provisioner "remote-exec" {{
    inline = ["true"]
  }}
}}
resource "terraform_data" "closed" {{
  connection {{
    host    = "127.0.0.1"
    port    = {closed}
    timeout = "2s"
  }}
  provisioner "remote-exec" {{
    inline = ["true"]
  }}
}}
# A host key without its type: OpenTofu refuses it; 0.11 warns (refused from 0.12).
resource "terraform_data" "bare" {{
  connection {{
    host     = "127.0.0.1"
    port     = {closed}
    timeout  = "2s"
    host_key = "AAAAC3NzaC1lZDI1NTE5AAAAIKALyyvnwEzwqj1nu/1OnBBbRhKSQ+KDsn5dkVqywqVc"
  }}
  provisioner "remote-exec" {{
    inline = ["true"]
  }}
}}
"#
        ),
    );
    let out = fails(apply(&p, &[]));
    for expected in [
        "warning: connection to 127.0.0.1: a host_key without its key type (a bare base64 key) \
         is deprecated and refused from oxid 0.12",
        &format!(
            "terraform_data.bare: remote-exec provisioner error: timeout - last error: dial tcp \
             127.0.0.1:{closed}: "
        ),
        "terraform_data.none: file provisioner error: Missing connection configuration for \
         provisioner.",
        "terraform_data.winrm: remote-exec provisioner error: connection type 'winrm' is not \
         supported by oxid",
        &format!(
            "terraform_data.closed: remote-exec provisioner error: timeout - last error: dial tcp \
             127.0.0.1:{closed}: "
        ),
    ] {
        assert!(out.contains(expected), "{expected}\n{out}");
    }
    assert_eq!(
        statuses(&p),
        [
            "terraform_data.bare tainted",
            "terraform_data.closed tainted",
            "terraform_data.none tainted",
            "terraform_data.winrm tainted",
        ]
    );
}

#[test]
fn test_connection_errors_without_a_server_sqlite() {
    without_server(&Db::Sqlite);
}

#[test]
fn test_connection_errors_without_a_server_postgres() {
    if let Some(db) = Db::pg() {
        without_server(&db);
    }
}

/// A connection written as WinRM is refused by the plan that would use it, the resource's
/// `type` inherited by a provisioner that sets none; nothing is created.
#[test]
fn test_winrm_refused_at_plan() {
    let p = project(
        &Db::Sqlite,
        r#"
resource "terraform_data" "w" {
  connection {
    type = "winrm"
    host = "127.0.0.1"
  }
  provisioner "remote-exec" {
    inline = ["true"]
  }
  provisioner "local-exec" {
    command = "true"
  }
}
"#,
    );
    let out = fails(apply(&p, &[]));
    assert!(
        out.contains("terraform_data.w: provisioner \"remote-exec\" (WinRM) ("),
        "{out}"
    );
    assert!(out.contains("connect them with `type = \"ssh\"`"), "{out}");
    assert!(!out.contains("local-exec\" (WinRM)"), "{out}");
    assert!(statuses(&p).is_empty());
}

/// Arguments OpenTofu refuses when it validates are refused before any plan: an unknown
/// `connection` argument, two script kinds, `source` with `content`, no `destination` (by
/// `init` and `plan`, as they load the configuration).
#[test]
fn test_invalid_arguments_refused_before_plan() {
    for (body, expected) in [
        (
            "connection {\n  host = \"x\"\n  hots = \"y\"\n}\nprovisioner \"remote-exec\" {\n  inline = [\"true\"]\n}",
            "provisioner \"remote-exec\": connection: Unsupported argument: An argument named \"hots\" is not expected here.",
        ),
        (
            "provisioner \"remote-exec\" {\n  inline = [\"true\"]\n  script = \"s1.sh\"\n}",
            "Only one of \"inline\", \"script\", or \"scripts\" must be set",
        ),
        (
            "provisioner \"file\" {\n  source = \"a\"\n  content = \"b\"\n  destination = \"c\"\n}",
            "Cannot set both 'source' and 'content'",
        ),
        (
            "provisioner \"file\" {\n  content = \"b\"\n}",
            "The argument \"destination\" is required",
        ),
    ] {
        let config = format!("resource \"terraform_data\" \"a\" {{\n{body}\n}}\n");
        let p = Project::new(&Db::Sqlite, &config);
        for command in ["init", "plan"] {
            let out = fails(oxid(&p, &[command], &[]));
            assert!(out.contains(expected), "{command}: {expected}\n{out}");
        }
    }
    // Variables that may be null are not "both set": one of them is checked when it runs.
    let p = project(
        &Db::Sqlite,
        r#"
variable "content" {
  default = "x"
}
variable "source" {
  default = null
}
resource "terraform_data" "a" {
  provisioner "file" {
    content     = var.content
    source      = var.source
    destination = "/tmp/x"
  }
}
"#,
    );
    ok(oxid(&p, &["plan"], &[]));
}
