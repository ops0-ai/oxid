//! Cloud credentials for the backend readers and the KMS key providers (design 0008, 5.1 and
//! 6), on `reqwest` without the clouds' SDKs (decision D13). AWS stays on `aws-config`.

pub mod azure;
pub mod gcp;

/// The exit status, stdout and stderr of `child` (spawned with both piped), each pipe read up
/// to `cap` bytes: a helper printing forever is killed and refused, not read into memory.
pub(crate) async fn output_capped(
    mut child: tokio::process::Child,
    cap: usize,
) -> anyhow::Result<std::process::Output> {
    use tokio::io::{AsyncRead, AsyncReadExt};
    async fn read(pipe: Option<impl AsyncRead + Unpin>, cap: usize) -> anyhow::Result<Vec<u8>> {
        let mut buf = Vec::new();
        if let Some(pipe) = pipe {
            pipe.take(cap as u64 + 1).read_to_end(&mut buf).await?;
        }
        match buf.len() > cap {
            true => anyhow::bail!("the command wrote more than {} KiB", cap >> 10),
            false => Ok(buf),
        }
    }
    let (out, err) = (child.stdout.take(), child.stderr.take());
    match tokio::try_join!(read(out, cap), read(err, cap)) {
        Ok((stdout, stderr)) => Ok(std::process::Output {
            status: child.wait().await?,
            stdout,
            stderr,
        }),
        Err(e) => {
            let _ = child.start_kill();
            Err(e)
        }
    }
}
