//! Reading state OpenTofu encrypted (design 0007 section 5.9). Every encrypted file here was
//! written by `tofu` 1.11.5 (`tests/fixtures/encryption/generate.sh`, passphrases below), and
//! each is compared with `tofu state pull` of it: oxid's decryption is never tested against
//! itself. The CLI tests run on SQLite and, with OXID_TEST_PG_URL, on PostgreSQL.

#[cfg(feature = "postgres")]
mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use oxid::state::remote::{prepare_remote_tfstate, prepare_tfstate};
use oxid::state::tofu_encryption::{decrypt, merge, parse, Target};
use serde_json::Value;

/// sha512.tfstate: pbkdf2 with its defaults (sha512, 600000 iterations, AES-256).
const P512: &str = "correct-horse-battery-staple";
/// sha256.tfstate: sha256, 200000 iterations, AES-128, metadata alias `custom`, aad [1, 2, 3].
const P256: &str = "another-long-passphrase";

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/encryption")
        .join(name)
}

fn read(name: &str) -> String {
    std::fs::read_to_string(fixture(name)).unwrap()
}

fn json(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// An `encryption` body reading the state with pbkdf2 `main` and aes_gcm `main`.
fn enc(passphrase: &str) -> String {
    format!(
        r#"key_provider "pbkdf2" "main" {{ passphrase = {passphrase} }}
method "aes_gcm" "main" {{ keys = key_provider.pbkdf2.main }}
state {{ method = method.aes_gcm.main }}
"#
    )
}

fn no_vars(_: &str) -> anyhow::Result<Option<String>> {
    Ok(None)
}

fn decrypt_with(state: &str, body: &str) -> anyhow::Result<String> {
    decrypt(&read(state), &parse(body)?, Target::State, &no_vars)
}

#[test]
fn decrypts_tofu_state_sha512_default_iterations() {
    let plain = decrypt_with("sha512.tfstate", &enc(&format!("\"{P512}\""))).unwrap();
    assert_eq!(json(&plain), json(&read("sha512.plain.json")));
}

#[test]
fn decrypts_tofu_state_sha256_custom_iterations_alias_and_aad() {
    let body = format!(
        r#"key_provider "pbkdf2" "main" {{
  passphrase               = "{P256}"
  hash_function            = "sha256"
  iterations               = 200000
  key_length               = 16
  encrypted_metadata_alias = "custom"
}}
method "aes_gcm" "main" {{
  keys = key_provider.pbkdf2.main
  aad  = [1, 2, 3]
}}
state {{ method = method.aes_gcm.main }}
"#
    );
    let plain = decrypt_with("sha256.tfstate", &body).unwrap();
    assert_eq!(json(&plain), json(&read("sha256.plain.json")));
    // The aad is authenticated: another one does not decrypt.
    let e = decrypt_with("sha256.tfstate", &body.replace("[1, 2, 3]", "[1, 2]")).unwrap_err();
    assert!(format!("{e:#}").contains("wrong passphrase"), "{e:#}");
}

#[test]
fn an_absurd_iteration_count_is_refused() {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD;
    let mut state = json(&read("sha512.tfstate"));
    let raw = state["meta"]["key_provider.pbkdf2.main"]
        .as_str()
        .unwrap()
        .to_string();
    let mut meta = json(std::str::from_utf8(&b64.decode(raw).unwrap()).unwrap());
    meta["iterations"] = 4_000_000_000u64.into();
    state["meta"]["key_provider.pbkdf2.main"] = b64.encode(meta.to_string()).into();
    let e = decrypt(
        &state.to_string(),
        &parse(&enc(&format!("\"{P512}\""))).unwrap(),
        Target::State,
        &no_vars,
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").contains("invalid number of iterations"),
        "{e:#}"
    );
}

#[test]
fn a_wrong_passphrase_is_refused() {
    let e = decrypt_with("sha512.tfstate", &enc("\"not-the-right-passphrase\""))
        .unwrap_err()
        .to_string();
    assert!(e.contains("no configured method decrypts it"), "{e}");
    assert!(
        e.contains("method.aes_gcm.main: decryption failed: wrong passphrase"),
        "{e}"
    );
}

#[test]
fn a_fallback_decrypts_state_written_with_the_old_key() {
    // Rotation: the new key provider `next` first, the one the state was written with after.
    let body = format!(
        r#"key_provider "pbkdf2" "main" {{ passphrase = "{P512}" }}
key_provider "pbkdf2" "next" {{ passphrase = "a-brand-new-passphrase" }}
method "aes_gcm" "main" {{ keys = key_provider.pbkdf2.main }}
method "aes_gcm" "next" {{ keys = key_provider.pbkdf2.next }}
method "unencrypted" "migrate" {{}}
state {{
  method = method.aes_gcm.next
  fallback {{
    method = method.unencrypted.migrate
    fallback {{ method = method.aes_gcm.main }}
  }}
}}
"#
    );
    let plain = decrypt_with("sha512.tfstate", &body).unwrap();
    assert_eq!(json(&plain), json(&read("sha512.plain.json")));
    // An unknown block is refused, not ignored.
    let e = decrypt_with("sha512.tfstate", &body.replace("fallback", "x_fallback")).unwrap_err();
    assert!(
        e.to_string().contains("unexpected block `x_fallback`"),
        "{e}"
    );
    // Without the fallback to `main`, `next` says why it failed.
    let only_next = body.replace(
        "method = method.unencrypted.migrate\n    fallback { method = method.aes_gcm.main }",
        "method = method.unencrypted.migrate",
    );
    let e = decrypt_with("sha512.tfstate", &only_next)
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("holds no metadata for key_provider.pbkdf2.next"),
        "{e}"
    );
}

#[test]
fn other_key_providers_and_methods_are_refused_by_name() {
    let body = r#"key_provider "azure_vault" "k" {
  vault_name = "v"
}
method "aes_gcm" "m" { keys = key_provider.azure_vault.k }
state { method = method.aes_gcm.m }
"#;
    let e = decrypt_with("sha512.tfstate", body)
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("does not support the azure_vault key provider")
            && e.contains("`tofu state pull | oxid import tfstate -`"),
        "{e}"
    );
    let body = "method \"external\" \"m\" {\n  encrypt_command = [\"x\"]\n}\nstate { method = method.external.m }\n";
    let e = decrypt_with("sha512.tfstate", body)
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("oxid cannot decrypt with the external method"),
        "{e}"
    );
    // A method the target names must be declared.
    let e = decrypt_with("sha512.tfstate", "state { method = method.aes_gcm.nope }\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("no method \"aes_gcm\" \"nope\""), "{e}");
}

#[test]
fn the_passphrase_is_a_literal_or_a_root_variable() {
    let cfg = parse(&enc("var.pass")).unwrap();
    let vars = |name: &str| Ok((name == "pass").then(|| P512.to_string()));
    let plain = decrypt(&read("sha512.tfstate"), &cfg, Target::State, &vars).unwrap();
    assert_eq!(json(&plain), json(&read("sha512.plain.json")));
    let e = decrypt(&read("sha512.tfstate"), &cfg, Target::State, &no_vars).unwrap_err();
    assert!(e.to_string().contains("var.pass has no value"), "{e}");
    for expr in ["local.pass", "\"${var.a}${var.b}\"", "upper(var.pass)"] {
        let e = decrypt_with("sha512.tfstate", &enc(expr))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("oxid evaluates only a literal or a root variable")
                && e.contains("TF_ENCRYPTION"),
            "{expr}: {e}"
        );
    }
    // `"${var.pass}"` is `var.pass`, in HCL and in JSON (OpenTofu's JSON strings are templates).
    let cfg = parse(&enc("\"${var.pass}\"")).unwrap();
    assert!(decrypt(&read("sha512.tfstate"), &cfg, Target::State, &vars).is_ok());
    let cfg = parse(
        r#"{"key_provider": {"pbkdf2": {"main": {"passphrase": "${var.pass}"}}},
"method": {"aes_gcm": {"main": {"keys": "key_provider.pbkdf2.main"}}},
"state": {"method": "method.aes_gcm.main"}}"#,
    )
    .unwrap();
    assert!(decrypt(&read("sha512.tfstate"), &cfg, Target::State, &vars).is_ok());
    let e = decrypt_with("sha512.tfstate", &enc("\"\"")).unwrap_err();
    assert!(format!("{e:#}").contains("no passphrase provided"), "{e:#}");
    // A syntax error does not quote the text, which holds the passphrase.
    let e =
        parse("key_provider \"pbkdf2\" \"main\" { passphrase = \"hunter2-secret-pass").unwrap_err();
    assert!(!format!("{e:#}").contains("hunter2"), "{e:#}");
    let e = parse(r#"{"key_provider": {"pbkdf2": {"main": {"passphrase": "hunter2%{x"}}}}"#)
        .unwrap_err();
    assert!(!format!("{e:#}").contains("hunter2"), "{e:#}");
    // A template of text only (`$${` escapes `${`) is a literal: tried, not refused.
    let e = decrypt_with("sha512.tfstate", &enc("\"not-it-$${x}-at-all\"")).unwrap_err();
    assert!(format!("{e:#}").contains("wrong passphrase"), "{e:#}");
}

#[test]
fn tf_encryption_merges_over_the_configuration_as_tofu_does() {
    // As generate.sh checks with tofu: the environment's passphrase replaces the block's for
    // the same key provider, and the block's method and target stay.
    let block = parse(&enc("\"a-wrong-passphrase-here\"")).unwrap();
    let env = parse(&format!(
        "key_provider \"pbkdf2\" \"main\" {{ passphrase = \"{P512}\" }}"
    ))
    .unwrap();
    let cfg = merge(Some(block.clone()), Some(env)).unwrap();
    let plain = decrypt(&read("sha512.tfstate"), &cfg, Target::State, &no_vars).unwrap();
    assert_eq!(json(&plain), json(&read("sha512.plain.json")));
    assert!(decrypt(&read("sha512.tfstate"), &block, Target::State, &no_vars).is_err());
    // The block's `encrypted_metadata_alias` stays (OpenTofu merges only the body).
    let block = parse(&enc(&format!("\"{P512}\""))).unwrap();
    let env =
        parse("key_provider \"pbkdf2\" \"main\" { encrypted_metadata_alias = \"other\" }").unwrap();
    let cfg = merge(Some(block), Some(env)).unwrap();
    assert!(decrypt(&read("sha512.tfstate"), &cfg, Target::State, &no_vars).is_ok());
    // A target in TF_ENCRYPTION without `method` has none (tofu refuses it too).
    let block = parse(&enc(&format!("\"{P512}\""))).unwrap();
    let env = parse("state {\n  enforced = true\n}\n").unwrap();
    let cfg = merge(Some(block), Some(env)).unwrap();
    assert!(cfg.state.as_ref().unwrap().enforced);
    assert!(decrypt(&read("sha512.tfstate"), &cfg, Target::State, &no_vars).is_err());
    // TF_ENCRYPTION alone, in JSON, as OpenTofu also reads it.
    let env = format!(
        r#"{{"key_provider": {{"pbkdf2": {{"main": {{"passphrase": "{P512}"}}}}}},
"method": {{"aes_gcm": {{"main": {{"keys": "key_provider.pbkdf2.main"}}}}}},
"state": {{"method": "method.aes_gcm.main"}}}}"#
    );
    let cfg = merge(None, Some(parse(&env).unwrap())).unwrap();
    let plain = decrypt(&read("sha512.tfstate"), &cfg, Target::State, &no_vars).unwrap();
    assert_eq!(json(&plain), json(&read("sha512.plain.json")));
}

#[test]
fn remote_state_reads_its_own_target() {
    let kp = format!(
        "key_provider \"pbkdf2\" \"main\" {{ passphrase = \"{P512}\" }}\nmethod \"aes_gcm\" \"main\" {{ keys = key_provider.pbkdf2.main }}\n"
    );
    let state = read("sha512.tfstate");
    // `state` does not read remote state.
    let cfg = parse(&format!("{kp}state {{ method = method.aes_gcm.main }}")).unwrap();
    let e = decrypt(&state, &cfg, Target::RemoteState(Some("r")), &no_vars).unwrap_err();
    assert!(e.to_string().contains("remote_state_data_sources"), "{e}");
    let named = parse(&format!(
        "{kp}remote_state_data_sources {{\n  remote_state_data_source \"r\" {{ method = method.aes_gcm.main }}\n}}"
    ))
    .unwrap();
    assert!(decrypt(&state, &named, Target::RemoteState(Some("r")), &no_vars).is_ok());
    assert!(decrypt(&state, &named, Target::RemoteState(Some("other")), &no_vars).is_err());
    let default = parse(&format!(
        "{kp}remote_state_data_sources {{\n  default {{ method = method.aes_gcm.main }}\n}}"
    ))
    .unwrap();
    assert!(decrypt(&state, &default, Target::RemoteState(None), &no_vars).is_ok());
}

#[test]
fn plain_state_is_read_as_it_is() {
    // Without an `encryption` block, plain text is read as it is.
    let plain = read("sha512.plain.json");
    assert_eq!(prepare_tfstate(plain.clone(), None).unwrap(), plain);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "output \"o\" { value = 1 }\n").unwrap();
    assert_eq!(
        prepare_tfstate(plain.clone(), Some(dir.path())).unwrap(),
        plain
    );
    // Encrypted state with nothing configured to read it is refused, not imported empty.
    let e = prepare_tfstate(read("sha512.tfstate"), Some(dir.path())).unwrap_err();
    assert!(
        e.to_string()
            .contains("no `encryption` block and no TF_ENCRYPTION"),
        "{e}"
    );
}

/// As tofu: plain state is refused where an `encryption` target applies, unless its method
/// chain has an `unencrypted` method, and always under `enforced`. Per target: `state`
/// (init, sync, import tfstate) and `remote_state_data_sources` (terraform_remote_state).
#[test]
fn plain_state_needs_an_unencrypted_method_where_a_target_applies() {
    let plain = read("sha512.plain.json");
    let kp = format!(
        "key_provider \"pbkdf2\" \"main\" {{ passphrase = \"{P512}\" }}\nmethod \"aes_gcm\" \"main\" {{ keys = key_provider.pbkdf2.main }}\nmethod \"unencrypted\" \"migrate\" {{}}\n"
    );
    let dir = |body: &str| {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(
            d.path().join("main.tf"),
            format!("terraform {{\n  encryption {{\n{kp}{body}\n  }}\n}}\n"),
        )
        .unwrap();
        d
    };
    let aes = "{\n method = method.aes_gcm.main\n}";
    let fallback =
        "{\n method = method.aes_gcm.main\n fallback {\n method = method.unencrypted.migrate\n }\n}";
    for (block, read_plain) in [
        (format!("state {aes}"), "state"),
        (format!("state {fallback}"), "state ok"),
        (
            "state {\n enforced = true\n method = method.aes_gcm.main\n}".to_string(),
            "state",
        ),
        (
            format!("remote_state_data_sources {{\n default {aes}\n}}"),
            "remote",
        ),
        (
            format!("remote_state_data_sources {{\n remote_state_data_source \"r\" {aes}\n}}"),
            "remote",
        ),
        (
            format!("remote_state_data_sources {{\n default {fallback}\n}}"),
            "remote ok",
        ),
    ] {
        let d = dir(&block);
        let state = prepare_tfstate(plain.clone(), Some(d.path()));
        let remote =
            prepare_remote_tfstate(plain.clone(), d.path(), "data.terraform_remote_state.r");
        let (refused, accepted) = match read_plain {
            "state" => (state, remote),
            "remote" => (remote, state),
            _ => {
                assert_eq!(state.unwrap(), plain, "{block}");
                assert_eq!(remote.unwrap(), plain, "{block}");
                continue;
            }
        };
        let e = refused.unwrap_err().to_string();
        assert!(
            e.contains("without an `unencrypted` method"),
            "{block}: {e}"
        );
        // The other target is not configured: its encryption is disabled, as in tofu.
        assert_eq!(accepted.unwrap(), plain, "{block}");
    }
    // `enforced` with an `unencrypted` fallback is a configuration error.
    let d = dir(&fallback.replacen("{\n", "state {\n enforced = true\n", 1));
    let e = prepare_tfstate(plain.clone(), Some(d.path())).unwrap_err();
    assert!(
        e.to_string().contains("Unencrypted method is forbidden"),
        "{e}"
    );
}

// ─── The CLI, on both backends ───────────────────────────────────────────────

fn oxid(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_STATE_ENCRYPTION_KEY")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .env_remove("TF_ENCRYPTION")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

const VARIABLE: &str = "variable \"pass\" {\n  type      = string\n  sensitive = true\n}\n";

/// A project with the fixtures' configuration plus `extra`, and the encrypted state at
/// `remote/s.tfstate` (outside the directory's own terraform.tfstate).
fn project(extra: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let main = std::fs::read_to_string(fixture("main.tf")).unwrap();
    std::fs::write(dir.path().join("main.tf"), format!("{main}\n{extra}")).unwrap();
    std::fs::create_dir(dir.path().join("remote")).unwrap();
    std::fs::copy(
        fixture("sha512.tfstate"),
        dir.path().join("remote/s.tfstate"),
    )
    .unwrap();
    dir
}

/// The database environment of one project: none for SQLite (its file is in the project), a
/// new schema for PostgreSQL.
type Db<'a> = &'a dyn Fn() -> Vec<(String, String)>;

/// A project and its database.
struct Project {
    dir: tempfile::TempDir,
    db: Vec<(String, String)>,
}

impl Project {
    fn new(extra: &str, db: Db) -> Self {
        let p = Project {
            dir: project(extra),
            db: db(),
        };
        ok(p.run(&["init"], &[]));
        p
    }

    fn run(&self, args: &[&str], extra: &[(&str, &str)]) -> Output {
        let mut e: Vec<(&str, &str)> = self
            .db
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        e.extend_from_slice(extra);
        oxid(self.dir.path(), args, &e)
    }

    fn addresses(&self) -> String {
        ok(self.run(&["state", "list"], &[]))
    }

    /// The addresses, read with `env`: the key an import was given also encrypts oxid's own
    /// state (0.11), so reading it back needs that key too.
    fn addresses_with(&self, env: &[(&str, &str)]) -> String {
        ok(self.run(&["state", "list"], env))
    }
}

const IMPORT: [&str; 3] = ["import", "tfstate", "remote/s.tfstate"];

/// Imports and remote state reads with TF_ENCRYPTION, the passphrase given every way it can be.
fn cli_cases(db: Db) {
    // Nothing configured: refused, nothing imported.
    let p = Project::new("", db);
    let out = fails(p.run(&IMPORT, &[]));
    assert!(
        out.contains("no `encryption` block and no TF_ENCRYPTION"),
        "{out}"
    );
    // A wrong passphrase: refused, nothing imported.
    let wrong = enc("\"not-the-right-passphrase\"");
    let out = fails(p.run(&IMPORT, &[("TF_ENCRYPTION", &wrong)]));
    assert!(out.contains("wrong passphrase"), "{out}");
    assert!(!p.addresses().contains("terraform_data"));

    // A literal passphrase.
    let literal = enc(&format!("\"{P512}\""));
    ok(p.run(&IMPORT, &[("TF_ENCRYPTION", &literal)]));
    let listed = p.addresses_with(&[("TF_ENCRYPTION", &literal)]);
    for a in [
        "terraform_data.a",
        "terraform_data.b[0]",
        "terraform_data.b[1]",
    ] {
        assert!(listed.contains(a), "{a}: {listed}");
    }
    let shown = ok(p.run(
        &["state", "show", "terraform_data.a"],
        &[("TF_ENCRYPTION", &literal)],
    ));
    // Without it, oxid's encrypted state is not read (encryption at rest, 0.11).
    let out = fails(p.run(&["state", "show", "terraform_data.a"], &[]));
    assert!(out.contains("no key is configured"), "{out}");
    assert!(shown.contains("hello"), "{shown}");

    // `var.pass` from -var and from TF_VAR_pass.
    let by_var = enc("var.pass");
    let p = Project::new(VARIABLE, db);
    let flag = format!("-var=pass={P512}");
    ok(p.run(
        &[&IMPORT[..], &[flag.as_str()]].concat(),
        &[("TF_ENCRYPTION", &by_var)],
    ));
    assert!(p
        .addresses_with(&[("TF_ENCRYPTION", &by_var), ("TF_VAR_pass", P512)])
        .contains("terraform_data.a"));
    let p = Project::new(VARIABLE, db);
    // (TF_ENCRYPTION in JSON here.)
    let json_by_var = r#"{"key_provider": {"pbkdf2": {"main": {"passphrase": "${var.pass}"}}},
"method": {"aes_gcm": {"main": {"keys": "key_provider.pbkdf2.main"}}},
"state": {"method": "method.aes_gcm.main"}}"#;
    ok(p.run(
        &IMPORT,
        &[("TF_ENCRYPTION", json_by_var), ("TF_VAR_pass", P512)],
    ));
    assert!(p
        .addresses_with(&[("TF_ENCRYPTION", json_by_var), ("TF_VAR_pass", P512)])
        .contains("terraform_data.a"));
    // A local is refused, naming the argument and the workaround.
    let p = Project::new("locals {\n  pass = \"x\"\n}\n", db);
    let out = fails(p.run(&IMPORT, &[("TF_ENCRYPTION", &enc("local.pass"))]));
    assert!(
        out.contains("`passphrase`") && out.contains("TF_ENCRYPTION"),
        "{out}"
    );

    // terraform_remote_state reading the encrypted local state (TF_ENCRYPTION's `default`).
    let p = Project::new(
        r#"data "terraform_remote_state" "r" {
  backend = "local"
  config  = { path = "remote/s.tfstate" }
}
output "remote_greeting" { value = data.terraform_remote_state.r.outputs.greeting }
"#,
        db,
    );
    let remote = format!(
        "key_provider \"pbkdf2\" \"main\" {{ passphrase = \"{P512}\" }}\n\
         method \"aes_gcm\" \"main\" {{ keys = key_provider.pbkdf2.main }}\n\
         remote_state_data_sources {{\n  default {{ method = method.aes_gcm.main }}\n}}\n"
    );
    let out = fails(p.run(&["apply", "--auto-approve"], &[]));
    assert!(out.contains("encrypted"), "{out}");
    ok(p.run(&["apply", "--auto-approve"], &[("TF_ENCRYPTION", &remote)]));
    let out = p.run(&["output", "-raw", "remote_greeting"], &[]);
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "hello");
}

#[test]
fn cli_imports_and_reads_encrypted_state_sqlite() {
    cli_cases(&Vec::new);
}

/// The configuration's own `encryption` block, its passphrase from `-var`, and TF_ENCRYPTION
/// replacing that passphrase (as tofu does, generate.sh).
#[test]
fn cli_imports_with_the_configuration_block() {
    let block = format!(
        "{VARIABLE}terraform {{\n  encryption {{\n{}  }}\n}}\n",
        enc("var.pass")
    );
    let p = Project::new(&block, &Vec::new);
    let flag = format!("-var=pass={P512}");
    ok(p.run(&[&IMPORT[..], &[flag.as_str()]].concat(), &[]));
    assert!(p
        .addresses_with(&[("TF_VAR_pass", P512)])
        .contains("terraform_data.a"));
    let p = Project::new(&block, &Vec::new);
    let env = format!("key_provider \"pbkdf2\" \"main\" {{ passphrase = \"{P512}\" }}");
    let wrong = "-var=pass=a-wrong-passphrase-here";
    ok(p.run(
        &[&IMPORT[..], &[wrong]].concat(),
        &[("TF_ENCRYPTION", &env)],
    ));
    assert!(p
        .addresses_with(&[("TF_ENCRYPTION", &env)])
        .contains("terraform_data.a"));
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn cli_imports_and_reads_encrypted_state_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schemas = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (u, s) = (url.clone(), schemas.clone());
    tokio::task::spawn_blocking(move || {
        cli_cases(&|| {
            let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            s.lock().unwrap().push(schema.clone());
            vec![
                ("OXID_DATABASE_URL".into(), u.clone()),
                ("OXID_DATABASE_SCHEMA".into(), schema),
                (
                    "OXID_STATE_ENCRYPTION_KEY".into(),
                    "tofu-encryption-test-key".into(),
                ),
            ]
        })
    })
    .await
    .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let schemas = schemas.lock().unwrap().clone();
    for schema in schemas {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
    }
}

/// `terraform_remote_state` reading encrypted state with the configuration's own block: its
/// `remote_state_data_sources`, by the data source's name, then `default` (as tofu does).
#[test]
fn remote_state_uses_the_configuration_block() {
    for target in [
        "remote_state_data_source \"r\" { method = method.aes_gcm.main }",
        "default { method = method.aes_gcm.main }",
    ] {
        let config = format!(
            r#"terraform {{
  encryption {{
    key_provider "pbkdf2" "main" {{ passphrase = "{P512}" }}
    method "aes_gcm" "main" {{ keys = key_provider.pbkdf2.main }}
    remote_state_data_sources {{
      {target}
    }}
  }}
}}
data "terraform_remote_state" "r" {{
  backend = "local"
  config  = {{ path = "remote/s.tfstate" }}
}}
output "remote_greeting" {{ value = data.terraform_remote_state.r.outputs.greeting }}
"#
        );
        let p = Project::new(&config, &Vec::new);
        ok(p.run(&["apply", "--auto-approve"], &[]));
        let out = p.run(&["output", "-raw", "remote_greeting"], &[]);
        assert!(out.status.success(), "{target}: {}", text(&out));
        assert_eq!(String::from_utf8_lossy(&out.stdout), "hello", "{target}");
    }
}
