//! `tests/e2e/live/run.sh aws down` with `aws` and oxid stubbed (no cloud is called): an object
//! the AWS tagging API still lists after the destroy is a leftover only if asking for it
//! directly finds it (the API lags behind deletes).
#![cfg(unix)]

use std::path::Path;
use std::process::Command;

/// The stub `aws`: the tagging API lists a VPC, a bucket and a subnet, IAM a role; describing
/// the subnet finds it unless `SUBNET_GONE` is set, the others are gone.
const AWS: &str = r#"#!/bin/sh
case "$*" in
  *resourcegroupstaggingapi*)
    printf 'arn:aws:ec2:eu-central-1:1:vpc/vpc-1\tarn:aws:s3:::oxid-live-abc123-bucket\tarn:aws:ec2:eu-central-1:1:subnet/subnet-1\n'
    [ -n "$UNKNOWN_KIND" ] && echo 'arn:aws:logs:eu-central-1:1:log-group:x'
    exit 0 ;;
  *"iam list-roles"*) echo 'arn:aws:iam::1:role/oxid-live-abc123-role' ;;
  *"describe-vpcs --region eu-central-1 --vpc-ids vpc-1"*)
    echo "An error occurred (InvalidVpcID.NotFound) when calling the DescribeVpcs operation" >&2; exit 254 ;;
  *"describe-subnets --region eu-central-1 --subnet-ids subnet-1"*)
    [ -n "$SUBNET_GONE" ] || { echo '{"Subnets": [{"SubnetId": "subnet-1"}]}'; exit 0; }
    echo "An error occurred (InvalidSubnetID.NotFound) when calling the DescribeSubnets operation" >&2; exit 254 ;;
  *"head-bucket --bucket oxid-live-abc123-bucket"*)
    echo "An error occurred (404) when calling the HeadBucket operation: Not Found" >&2; exit 254 ;;
  *"get-role --role-name oxid-live-abc123-role"*)
    echo "An error occurred (NoSuchEntity) when calling the GetRole operation" >&2; exit 254 ;;
  *) echo "unexpected aws call: $*" >&2; exit 1 ;;
esac
"#;

/// The stub oxid: the destroy succeeds and state is empty.
const OXID: &str = "#!/bin/sh\ncase \"$1\" in query) echo '[]' ;; esac\n";

fn stub(dir: &Path, name: &str, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join(name);
    std::fs::write(&p, body).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Runs `run.sh aws down` with `env`; returns whether it succeeded and its output.
fn down(env: &[(&str, &str)]) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    stub(&bin, "aws", AWS);
    stub(&bin, "oxid", OXID);
    let live = dir.path().join("live");
    std::fs::create_dir_all(live.join("oxid-live-abc123/aws")).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let o = Command::new("bash")
        .arg("tests/e2e/live/run.sh")
        .args(["aws", "down"])
        .env("PATH", path)
        .env("RUN_ID", "oxid-live-abc123")
        .env("OXID_BIN", bin.join("oxid"))
        .env("OXID_LIVE_DIR", &live)
        .envs(env.iter().copied())
        .output()
        .unwrap();
    let out = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    (o.status.success(), out)
}

#[test]
fn test_live_down_counts_only_objects_that_still_exist() {
    let (ok, out) = down(&[]);
    assert!(!ok, "{out}");
    let left: Vec<&str> = out
        .split("LEFTOVER in the cloud:")
        .nth(1)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(
        left,
        ["arn:aws:ec2:eu-central-1:1:subnet/subnet-1"],
        "{out}"
    );
}

#[test]
fn test_live_down_passes_when_listed_objects_are_gone() {
    let (ok, out) = down(&[("SUBNET_GONE", "1")]);
    assert!(ok, "{out}");
    assert!(out.contains("nothing left with oxid-live-abc123"), "{out}");
}

#[test]
fn test_live_down_keeps_objects_it_cannot_check() {
    let (ok, out) = down(&[("SUBNET_GONE", "1"), ("UNKNOWN_KIND", "1")]);
    assert!(!ok, "{out}");
    assert!(
        out.contains("LEFTOVER in the cloud:\narn:aws:logs:eu-central-1:1:log-group:x"),
        "{out}"
    );
}
