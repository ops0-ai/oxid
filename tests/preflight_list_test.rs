//! `executor::preflight::lazy_refusals` (design 0009, section 8): each of the 14 constructs a
//! later plan or apply refuses, with its address and when, through the module tree; nothing for
//! a configuration that plans.

use oxid::executor::preflight::{lazy_refusals, LazyRefusal};

/// The configuration of `files` (relative path, content), loaded as `oxid validate` loads it.
fn refusals(files: &[(&str, &str)]) -> Vec<LazyRefusal> {
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let ws = oxid::config::loader::load_workspace(dir.path()).unwrap();
    lazy_refusals(&ws)
}

const ROWS: &str = r#"
variable "token" {
  type      = string
  ephemeral = true
  default   = "t"
}
ephemeral "random_password" "p" {
  length = 8
}
locals {
  pw   = ephemeral.random_password.p.result
  list = ["a"]
  gz   = base64gzip("x")
}

# 1 and 2
resource "terraform_data" "winrm" {
  connection {
    type = "winrm"
    host = "h"
  }
  provisioner "remote-exec" {
    inline = ["x"]
  }
  provisioner "file" {
    when        = destroy
    content     = "x"
    destination = "/tmp/x"
  }
}

# 3, 4 and 5
resource "terraform_data" "conn" {
  provisioner "file" {
    content     = "x"
    destination = "/tmp/x"
    connection {
      type = "telnet"
      host = "h"
    }
  }
  provisioner "remote-exec" {
    inline = ["x"]
    connection {
      host       = "h"
      proxy_host = "p"
    }
  }
  provisioner "remote-exec" {
    inline = ["x"]
    connection {
      host            = "h"
      target_platform = "plan9"
    }
  }
}

# 6
output "leak" {
  value = local.pw
}

# 7 (and 6 in the child)
module "child" {
  source = "./child"
  secret = var.token
}

# 8
resource "terraform_data" "fe" {
  for_each = toset([local.pw])
}

# 9
import {
  to = terraform_data.imp
  id = var.token
}
resource "terraform_data" "imp" {}

# 10
resource "terraform_data" "tc" {
  input = try(local.list...)
}

# 12, 13 and 14
data "terraform_remote_state" "consul" {
  backend = "consul"
  config = {
    path = "p"
  }
}
data "terraform_remote_state" "s3" {
  backend = "s3"
  config = {
    bucket     = "b"
    key        = "k"
    access_key = "AKID"
  }
}
data "terraform_remote_state" "loc" {
  backend = "local"
  config = {
    pth = "x"
  }
}
"#;

const CHILD: &str = r#"
variable "secret" {
  type = string
}
variable "eph" {
  type      = string
  ephemeral = true
  default   = "e"
}
output "o" {
  value = var.eph
}
"#;

#[test]
fn every_row_is_listed_with_its_address_and_when() {
    let found = refusals(&[("main.tf", ROWS), ("child/main.tf", CHILD)]);
    let has = |address: &str, summary: &str, when: &str| {
        assert!(
            found
                .iter()
                .any(|r| r.address == address && r.summary.contains(summary) && r.when == when),
            "{address}: {summary} ({when}) not in\n{found:#?}"
        );
    };
    has(
        "terraform_data.winrm",
        "provisioner \"remote-exec\" (WinRM): oxid runs",
        "plan",
    );
    has(
        "terraform_data.winrm",
        "provisioner \"file\" (WinRM) (when = destroy)",
        "plan",
    );
    has(
        "terraform_data.conn",
        "connection type 'telnet' not supported",
        "apply",
    );
    has("terraform_data.conn", "(`proxy_host`)", "apply");
    has("terraform_data.conn", "target_platform \"plan9\"", "apply");
    has(
        "output.leak",
        "Output does not allow ephemeral value",
        "plan",
    );
    has(
        "module.child.output.o",
        "Output does not allow ephemeral value",
        "plan",
    );
    has(
        "module.child",
        "the variable \"secret\" is ephemeral",
        "plan",
    );
    has(
        "terraform_data.fe",
        "Invalid for_each argument: ephemeral values",
        "plan",
    );
    has(
        "import to terraform_data.imp",
        "The import ID cannot be ephemeral",
        "plan",
    );
    has(
        "terraform_data.tc",
        "argument expansion (`...`) in try()",
        "plan",
    );
    has("local.gz", "base64gzip", "plan");
    has(
        "data.terraform_remote_state.consul",
        "the consul backend is not supported yet",
        "plan",
    );
    has(
        "data.terraform_remote_state.s3",
        "s3 backend setting \"access_key\" is not supported yet",
        "plan",
    );
    has(
        "data.terraform_remote_state.loc",
        "unsupported attribute \"pth\"",
        "plan",
    );
    assert_eq!(found.len(), 15, "{found:#?}");
    assert!(found.iter().all(|r| !r.detail.is_empty()), "{found:#?}");
    // Sorted by address.
    let addresses: Vec<&str> = found.iter().map(|r| r.address.as_str()).collect();
    let mut sorted = addresses.clone();
    sorted.sort();
    assert_eq!(addresses, sorted);
}

/// A provisioner evaluated at apply: `base64gzip` there is refused at apply; one inside
/// `ephemeralasnull` reads no ephemeral value.
#[test]
fn apply_time_calls_and_ephemeralasnull() {
    let found = refusals(&[(
        "main.tf",
        r#"
ephemeral "random_password" "p" {
  length = 8
}
resource "terraform_data" "r" {
  provisioner "local-exec" {
    command = "echo ${base64gzip("x")}"
  }
}
output "nulled" {
  value = ephemeralasnull(ephemeral.random_password.p.result)
}
"#,
    )]);
    assert_eq!(found.len(), 1, "{found:#?}");
    assert_eq!(
        (found[0].address.as_str(), found[0].when),
        ("terraform_data.r", "apply")
    );
}

/// What plans: an SSH provisioner, ephemeral values where they are allowed, a remote state
/// oxid reads, a computed `config`.
#[test]
fn a_clean_configuration_lists_nothing() {
    let main = r#"
variable "token" {
  type      = string
  ephemeral = true
  default   = "t"
}
variable "cfg" {
  type    = map(string)
  default = {}
}
ephemeral "random_password" "p" {
  length = 8
}
locals {
  pw = ephemeral.random_password.p.result
}
resource "terraform_data" "ssh" {
  connection {
    type            = "ssh"
    host            = "h"
    target_platform = "unix"
    proxy_host      = ""
  }
  provisioner "remote-exec" {
    inline = ["echo ${local.pw}"]
  }
  provisioner "local-exec" {
    command = "true"
    connection {
      type = "winrm"
    }
  }
}
module "child" {
  source = "./child"
  secret = var.token
}
output "plain" {
  value = ephemeralasnull(local.pw)
}
resource "terraform_data" "fe" {
  for_each = toset(["a"])
}
data "terraform_remote_state" "net" {
  backend = "s3"
  config = {
    bucket = "b"
    key    = "k"
    region = "eu-central-1"
  }
}
data "terraform_remote_state" "computed" {
  backend = "local"
  config  = var.cfg
}
data "terraform_remote_state" "gcs" {
  backend = "gcs"
  config = {
    bucket = "b"
  }
}
"#;
    let child = r#"
variable "secret" {
  type      = string
  ephemeral = true
}
output "o" {
  value     = var.secret
  ephemeral = true
}
"#;
    let found = refusals(&[("main.tf", main), ("child/main.tf", child)]);
    assert!(found.is_empty(), "{found:#?}");
}

/// The s3 reader's own refusals (design 0009, section 8, row 13), listed once the reader's
/// `check_settings` refuses them (track S): each setting is checked against the reader, so the
/// list follows it.
#[test]
fn s3_reader_refusals_follow_the_reader() {
    let cases = [
        (
            "role_arn = \"arn:aws:iam::1:role/r\"\n    source_identity = \"me\"",
            "assume_role",
        ),
        (
            "role_arn = \"arn:aws:iam::1:role/r\"\n    web_identity_token = \"tok\"",
            "assume_role_with_web_identity",
        ),
        (
            "role_arn = \"arn:aws:iam::1:role/r\"\n    web_identity_token_file = \"/t\"",
            "assume_role_with_web_identity",
        ),
    ];
    for (inner, block) in cases {
        let main = format!(
            "data \"terraform_remote_state\" \"s3\" {{\n  backend = \"s3\"\n  config = {{\n    bucket = \"b\"\n    key = \"k\"\n    endpoints = {{ sts = \"https://sts.example.com\" }}\n    {block} = {{\n    {inner}\n    }}\n  }}\n}}\n"
        );
        let found = refusals(&[("main.tf", &main)]);
        let ws = {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("main.tf"), &main).unwrap();
            oxid::config::loader::load_workspace(dir.path()).unwrap()
        };
        let config = ws.data_sources[0].attributes["config"].clone();
        let oxid::config::types::Expression::Literal(v) = config else {
            panic!("not literal");
        };
        let settings = v.to_json().as_object().unwrap().clone();
        match oxid::state::backends::s3::check_settings(&settings) {
            Ok(()) => {
                eprintln!("skipped ({block}): the s3 reader's check_settings accepts it");
                assert!(found.is_empty(), "{found:#?}");
            }
            Err(e) => {
                assert_eq!(found.len(), 1, "{found:#?}");
                assert_eq!(found[0].address, "data.terraform_remote_state.s3");
                assert_eq!(found[0].summary, format!("{e:#}"));
            }
        }
    }
}
