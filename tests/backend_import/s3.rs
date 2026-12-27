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

/// The S3 object after a teammate's Terraform apply: serial up by one, one more resource.
fn teammate_write(json: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    let mut extra = v["resources"][0].clone();
    extra["name"] = "teammate".into();
    v["resources"].as_array_mut().unwrap().push(extra);
    v.to_string()
}

#[test]
fn s3_export_and_take_over_refuse_a_newer_terraform_write() {
    let root = tempfile::tempdir().unwrap();
    let object = std::sync::Arc::new(std::sync::Mutex::new(Some(tfstate(
        root.path(),
        &["a"],
        "default",
    ))));
    let served = std::sync::Arc::clone(&object);
    let stub = Stub::start(
        move |r| match (r.method.as_str(), served.lock().unwrap().clone()) {
            ("GET", Some(state)) if r.path.starts_with("/bkt/app.tfstate") => {
                (200, "application/json", state)
            }
            _ => (
                403,
                "application/xml",
                "<Error><Code>AccessDenied</Code></Error>".into(),
            ),
        },
    );
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key    = \"app.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}\n  }}\n}}\n{}",
        stub.url(),
        config(&["a"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    let aws = [
        ("AWS_ACCESS_KEY_ID", "AKIABASE"),
        ("AWS_SECRET_ACCESS_KEY", "base"),
        ("AWS_REGION", "eu-central-1"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_CONFIG_FILE", "/dev/null"),
        ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
    ];
    ok(oxid(&dir, &state, &["init"], &aws));
    mirror_flow(&dir, &state, &aws, || {
        let mut o = object.lock().unwrap();
        *o = o.as_deref().map(bumped);
    });
    // Unchanged since the take-over: exported.
    ok(oxid(&dir, &state, &["state", "export"], &aws));
    // A teammate applies with Terraform: export and take-over are refused, naming both serials.
    let theirs = teammate_write(object.lock().unwrap().as_deref().unwrap());
    *object.lock().unwrap() = Some(theirs);
    let t = fails(oxid(&dir, &state, &["state", "export"], &aws));
    assert!(
        t.contains("s3://bkt/app.tfstate was written after oxid last read it")
            && t.contains("now, above the")
            && t.contains("-force"),
        "{t}"
    );
    let t = fails(oxid(
        &dir,
        &state,
        &["apply", "-auto-approve", "-take-over"],
        &aws,
    ));
    assert!(t.contains("was written after oxid last read it"), "{t}");
    ok(oxid(&dir, &state, &["state", "export", "-force"], &aws));
    // A backend that cannot be read is refused too, unless -force.
    *object.lock().unwrap() = None;
    let t = fails(oxid(&dir, &state, &["state", "export"], &aws));
    assert!(
        t.contains("Could not read the Terraform state this configuration names")
            && t.contains("s3://bkt/app.tfstate")
            && t.contains("-force"),
        "{t}"
    );
    ok(oxid(&dir, &state, &["state", "export", "-force"], &aws));
    // The backend block now names another object: refused, oxid cannot tell it is the same state.
    std::fs::write(
        dir.join("main.tf"),
        tf.replace("app.tfstate", "other.tfstate"),
    )
    .unwrap();
    let t = fails(oxid(&dir, &state, &["state", "export"], &aws));
    assert!(t.contains("The backend settings changed"), "{t}");
}

/// An S3 refusal is said by its HTTP status, code and message: not the SDK's dump of the
/// response, whose body and headers hold request ids. Before, the whole response was in it.
#[test]
fn s3_error_is_its_code_and_message() {
    let root = tempfile::tempdir().unwrap();
    let stub = Stub::start(|_| {
        (
            403,
            "application/xml",
            "<Error><Code>AccessDenied</Code><Message>Access Denied</Message>\
             <RequestId>REQ-0XID</RequestId><HostId>HOST-0XID</HostId></Error>"
                .into(),
        )
    });
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key    = \"app.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}\n  }}\n}}\n{}",
        stub.url(),
        config(&["a"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    let aws = [
        ("AWS_ACCESS_KEY_ID", "AKIABASE"),
        ("AWS_SECRET_ACCESS_KEY", "base"),
        ("AWS_REGION", "eu-central-1"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_CONFIG_FILE", "/dev/null"),
        ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
    ];
    let t = fails(oxid(&dir, &state, &["init"], &aws));
    assert!(
        t.contains("service error (HTTP 403) AccessDenied: Access Denied"),
        "{t}"
    );
    for dumped in ["REQ-0XID", "HOST-0XID", "<Error>", "headers", "SdkBody"] {
        assert!(!t.contains(dumped), "{dumped}: {t}");
    }
}
