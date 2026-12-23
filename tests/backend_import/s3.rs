//! The s3 reader against a local stub (design 0008, 5.2.1): `assume_role`
//! through an STS stub at `endpoints.sts`, the S3 GetObject at `endpoints.s3` path style, and
//! the `env:/<workspace>/<key>` layout. The live test is `tests/e2e/live/` (owner-approved
//! account), run by hand.

use crate::harness::*;

const ASSUMED: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>ASIAOXIDTEST</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>session</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser><Arn>arn:aws:sts::123456789012:assumed-role/reader/oxid</Arn><AssumedRoleId>AROAOXID:oxid</AssumedRoleId></AssumedRoleUser></AssumeRoleResult><ResponseMetadata><RequestId>1</RequestId></ResponseMetadata></AssumeRoleResponse>"#;

#[test]
fn s3_assume_role_and_workspace_layout() {
    let root = tempfile::tempdir().unwrap();
    let stage = tfstate(root.path(), &["a"], "stage");
    let stub = Stub::start(move |r| {
        if r.method == "POST" && r.body.contains("Action=AssumeRole") {
            return (200, "text/xml", ASSUMED.into());
        }
        let assumed = r
            .header("authorization")
            .is_some_and(|a| a.contains("ASIAOXIDTEST"));
        match (r.method.as_str(), assumed) {
            ("GET", true)
                if r.path.starts_with("/bkt/env%3A/stage/app.tfstate")
                    || r.path.starts_with("/bkt/env:/stage/app.tfstate") =>
            {
                (200, "application/json", stage.clone())
            }
            ("GET", true) => (
                404,
                "application/xml",
                "<Error><Code>NoSuchKey</Code><Message>no</Message></Error>".into(),
            ),
            _ => (
                403,
                "application/xml",
                "<Error><Code>AccessDenied</Code></Error>".into(),
            ),
        }
    });
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key    = \"app.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{\n      s3  = \"{url}\"\n      sts = \"{url}\"\n    }}\n    assume_role = {{\n      role_arn     = \"arn:aws:iam::123456789012:role/reader\"\n      session_name = \"oxid\"\n      external_id  = \"ext\"\n    }}\n  }}\n}}\n{}",
        config(&["a"]),
        url = stub.url()
    );
    let (dir, state) = project(root.path(), "app", &tf);
    let aws = [
        ("AWS_ACCESS_KEY_ID", "AKIABASE"),
        ("AWS_SECRET_ACCESS_KEY", "base"),
        ("AWS_REGION", "eu-central-1"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_CONFIG_FILE", "/dev/null"),
        ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
        ("TF_WORKSPACE", "stage"),
    ];
    let t = ok(oxid(&dir, &state, &["init"], &aws));
    assert!(t.contains("s3://bkt/env:/stage/app.tfstate"), "{t}");
    assert!(t.contains("Imported 1"), "{t}");
    no_changes(&dir, &state, &aws);
    let requests = stub.requests();
    let sts = requests
        .iter()
        .find(|r| r.body.contains("Action=AssumeRole"))
        .expect("the role was assumed through STS");
    assert!(sts.body.contains("ExternalId=ext"), "{}", sts.body);
    // The default workspace holds no state yet: said, nothing imported.
    let aws_default: Vec<(&str, &str)> = aws
        .iter()
        .copied()
        .filter(|(k, _)| *k != "TF_WORKSPACE")
        .collect();
    let (dir2, state2) = project(root.path(), "app2", &tf);
    let t = ok(oxid(&dir2, &state2, &["init"], &aws_default));
    assert!(
        t.contains("No Terraform state at s3://bkt/app.tfstate"),
        "{t}"
    );
}
