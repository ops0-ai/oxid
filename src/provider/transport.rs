//! Starting a provider process and reaching it (design 0008, 7.2): the go-plugin handshake,
//! the dial (unix socket or TCP), the watchdog, and the processes an interrupt kills.

use std::path::Path;
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use hyper_util::rt::TokioIo;
use tokio::io::AsyncBufReadExt;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tokio_rustls::rustls;
use tonic::transport::Channel;
use tracing::{debug, info};

use super::ProtocolVersion;

/// The go-plugin handshake magic cookie.
const MAGIC_COOKIE_KEY: &str = "TF_PLUGIN_MAGIC_COOKIE";
const MAGIC_COOKIE_VALUE: &str = "d602bf8f470bc67ca7faa0386276bbdd4330efaf76d1a219cb4d6991ca9872b2";

/// Held while a provider and its watchdog are spawned (see [`spawn`]).
pub(crate) static SPAWNING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A provider process just started, before its handshake.
pub struct Spawned {
    pub child: Child,
    /// Kills the provider if oxid dies (see [`spawn_watchdog`]).
    pub watchdog: Option<Child>,
}

/// Start the provider binary at `binary_path`, its stdout and stderr piped, in its own process
/// group for the watchdog to kill (with anything it started).
pub fn spawn(binary_path: &Path) -> Result<Spawned> {
    info!("Starting provider: {}", binary_path.display());

    let mut cmd = Command::new(binary_path);
    cmd.env(MAGIC_COOKIE_KEY, MAGIC_COOKIE_VALUE)
        .env("PLUGIN_MIN_PORT", "10000")
        .env("PLUGIN_MAX_PORT", "25000")
        // Without this go-plugin falls back to the SDK's default (4 for older SDKs).
        .env("PLUGIN_PROTOCOL_VERSIONS", "5,6")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    // The user-agent tag that joins cloud audit logs to this run, and no collector
    // headers (design 0006, 5.3 and 5.4).
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    for name in remove {
        cmd.env_remove(name);
    }
    cmd.envs(set);
    if auto_mtls() {
        cmd.env("PLUGIN_CLIENT_CERT", &client_cert()?.pem);
    }
    // One provider and its watchdog at a time: where pipes are not made close-on-exec
    // atomically (macOS), two concurrent starts could each inherit the other's watchdog
    // pipe, and neither watchdog would ever fire.
    let spawning = SPAWNING.lock().unwrap_or_else(|p| p.into_inner());
    let child =
        crate::os_process::spawn_in_group(&mut cmd).context("Failed to start provider binary")?;
    #[cfg(unix)]
    let watchdog = child.id().and_then(spawn_watchdog);
    #[cfg(windows)]
    if let Some(pid) = child.id() {
        crate::os_process::kill_with_oxid(pid);
    }
    #[cfg(not(unix))]
    let watchdog = None;
    drop(spawning);
    Ok(Spawned { child, watchdog })
}

/// A provider that SIGKILL ended before its handshake: on macOS the kernel's first check of an
/// executable it has not seen can kill it on a busy host ("load code signature error"), so its
/// start is tried once more.
#[derive(Debug)]
pub struct KilledBeforeHandshake(pub std::process::ExitStatus);

impl std::fmt::Display for KilledBeforeHandshake {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Provider exited before handshake ({})", self.0)
    }
}

impl std::error::Error for KilledBeforeHandshake {}

/// "Provider exited before handshake" with `status`, as [`KilledBeforeHandshake`] for SIGKILL.
fn exited(status: std::process::ExitStatus) -> anyhow::Error {
    #[cfg(unix)]
    if std::os::unix::process::ExitStatusExt::signal(&status) == Some(libc::SIGKILL) {
        return KilledBeforeHandshake(status).into();
    }
    anyhow::anyhow!("Provider exited before handshake ({status})")
}

/// Read the handshake line from `child`'s stdout and dial the provider: its protocol version
/// and gRPC channel.
pub async fn connect(child: &mut Child) -> Result<(ProtocolVersion, Channel)> {
    let stdout = child
        .stdout
        .take()
        .context("Failed to capture provider stdout")?;

    let mut reader = tokio::io::BufReader::new(stdout);
    let mut handshake_line = Vec::new();

    // As go-plugin's default start timeout. The provider's exit ends the wait too: a process it
    // started may still hold stdout open, so no end of file would come.
    let read_result = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        tokio::select! {
            biased;
            read = read_line_capped(&mut reader, &mut handshake_line) => Ok(read),
            status = child.wait() => Err(status),
        }
    })
    .await;

    match read_result {
        // Its output ended: how it ended (an exit status, a signal) says why.
        Ok(Ok(Ok(0))) => {
            match tokio::time::timeout(std::time::Duration::from_secs(2), child.wait()).await {
                Ok(Ok(status)) => return Err(exited(status)),
                _ => bail!("Provider exited before handshake"),
            }
        }
        Ok(Ok(Err(e))) => bail!("Failed to read provider handshake: {}", e),
        Ok(Err(Ok(status))) => return Err(exited(status)),
        Ok(Err(Err(e))) => bail!("Failed to wait for the provider: {e}"),
        Err(_) => bail!("Provider handshake timed out after 60 seconds"),
        Ok(Ok(Ok(_))) => {}
    }

    let handshake = parse_handshake(String::from_utf8_lossy(&handshake_line).trim())?;
    debug!("Provider handshake: {:?}", handshake);
    // What the provider writes to stdout later goes to the debug log: with the pipe closed,
    // its next write would kill it (SIGPIPE).
    tokio::spawn(async move {
        let mut line = Vec::new();
        while read_line_capped(&mut reader, &mut line)
            .await
            .is_ok_and(|n| n > 0)
        {
            let text = String::from_utf8_lossy(&line);
            debug!(target: "provider_stderr", "{}", crate::executor::eval::mask_run_secrets(text.trim_end()));
            line.clear();
        }
    });

    let protocol_version = if handshake.app_protocol == 6 {
        ProtocolVersion::V6
    } else if handshake.app_protocol == 5 {
        ProtocolVersion::V5
    } else {
        bail!(
            "Unsupported provider protocol version: {}",
            handshake.app_protocol
        );
    };

    // Dial the provider's own socket, as OpenTofu does, over mutual TLS with the certificates
    // of this handshake: the socket's directory may be reachable by other users, and on
    // Windows go-plugin listens on loopback TCP. A provider offering no TLS is refused.
    let tls = match (auto_mtls(), &handshake.server_cert) {
        (true, Some(cert)) => Some(tls_connector(cert)?),
        (true, None) => bail!(
            "the provider did not offer TLS (go-plugin AutoMTLS), so other local users could \
             call it at {} {}; upgrade the provider",
            handshake.network_type,
            handshake.address
        ),
        (false, _) => None,
    };
    let endpoint = if handshake.network_type == "unix" {
        // The URI is unused: the connector dials the socket.
        "http://[::]:0".to_string()
    } else {
        format!("http://{}", handshake.address)
    };
    info!(
        "Connecting to provider gRPC at {}{}",
        handshake.address,
        if tls.is_some() { " (mutual TLS)" } else { "" }
    );
    // A provider that never accepts fails, as one that never answers its handshake does. No
    // HTTP/2 keepalive: go-plugin's gRPC server closes a connection pinged more often than
    // every 5 minutes, and every RPC has a deadline (`OXID_PROVIDER_RPC_TIMEOUT`).
    let endpoint = Channel::from_shared(endpoint)
        .context("Invalid provider endpoint")?
        .connect_timeout(std::time::Duration::from_secs(60))
        .initial_stream_window_size((1 << 31) - 1)
        .initial_connection_window_size((1 << 31) - 1);
    let address = handshake.address.clone();
    let over_tls = tls.is_some();
    let channel =
        match (handshake.network_type.as_str(), tls) {
            #[cfg(unix)]
            ("unix", None) => {
                endpoint
                    .connect_with_connector(tower::service_fn(move |_| {
                        let path = address.clone();
                        async move { UnixStream::connect(path).await.map(TokioIo::new) }
                    }))
                    .await
            }
            #[cfg(unix)]
            ("unix", Some(tls)) => {
                endpoint
                    .connect_with_connector(tower::service_fn(move |_| {
                        let (path, tls) = (address.clone(), tls.clone());
                        async move { tls_dial(tls, UnixStream::connect(path).await?).await }
                    }))
                    .await
            }
            (_, Some(tls)) => endpoint
                .connect_with_connector(tower::service_fn(move |_| {
                    let (addr, tls) = (address.clone(), tls.clone());
                    async move { tls_dial(tls, tokio::net::TcpStream::connect(addr).await?).await }
                }))
                .await,
            (_, None) => endpoint.connect().await,
        }
        .with_context(|| match over_tls {
            // go-plugin speaks TLS 1.3 when built with Go 1.13 (2019) or later.
            true => {
                "Failed to connect to provider gRPC over mutual TLS (TLS 1.3); a provider built \
                 with Go older than 1.13 does not offer it: upgrade the provider"
            }
            false => "Failed to connect to provider gRPC",
        })?;
    Ok((protocol_version, channel))
}

/// The longest provider output line read at once: a longer one is read in pieces.
const MAX_LINE: u64 = 64 << 10;

/// Append the next line of `reader` (up to [`MAX_LINE`] bytes, the newline included) to `buf`:
/// the bytes read, 0 at the end.
pub(crate) async fn read_line_capped(
    reader: &mut (impl tokio::io::AsyncBufRead + Unpin),
    buf: &mut Vec<u8>,
) -> std::io::Result<usize> {
    use tokio::io::AsyncReadExt;
    reader.take(MAX_LINE).read_until(b'\n', buf).await
}

/// Whether providers are reached over go-plugin's AutoMTLS: always, as OpenTofu does. Without
/// it anyone who can reach the socket (a loose umask, a shared temp dir on Linux) or the
/// loopback port (Windows) could drive a provider holding this user's cloud credentials.
fn auto_mtls() -> bool {
    true
}

/// This run's client certificate for AutoMTLS, as go-plugin makes it: ECDSA P-256,
/// self-signed, for `localhost`, client and server use. The key stays in memory.
struct ClientCert {
    pem: String,
    der: rustls::pki_types::CertificateDer<'static>,
    key: Vec<u8>,
}

fn client_cert() -> Result<&'static ClientCert> {
    static CERT: std::sync::OnceLock<ClientCert> = std::sync::OnceLock::new();
    if let Some(cert) = CERT.get() {
        return Ok(cert);
    }
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        KeyUsagePurpose,
    };
    let key = KeyPair::generate().context("generating the provider TLS key")?;
    let mut params = CertificateParams::new(vec!["localhost".to_string()])?;
    params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    params
        .distinguished_name
        .push(DnType::OrganizationName, "HashiCorp");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
        KeyUsagePurpose::KeyAgreement,
        KeyUsagePurpose::KeyCertSign,
    ];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ClientAuth,
        ExtendedKeyUsagePurpose::ServerAuth,
    ];
    let cert = params
        .self_signed(&key)
        .context("generating the provider TLS certificate")?;
    Ok(CERT.get_or_init(|| ClientCert {
        pem: cert.pem(),
        der: cert.der().clone(),
        key: key.serialize_der(),
    }))
}

/// A TLS client that presents [`client_cert`] and accepts only `server_cert` (the base64 DER
/// of the handshake's sixth field), as go-plugin's client does.
fn tls_connector(server_cert: &str) -> Result<tokio_rustls::TlsConnector> {
    use base64::Engine;
    let pinned = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(server_cert.trim_end_matches('='))
        .context("Invalid provider certificate in the handshake")?;
    // ring is the backend every build has (aws-lc-rs comes with the `aws` feature only);
    // post-quantum key exchange adds nothing on a loopback link to our own child.
    #[allow(deprecated)]
    let ring = rustls::crypto::ring::default_provider();
    let algs = with_p521(ring.signature_verification_algorithms);
    let provider = std::sync::Arc::new(rustls::crypto::CryptoProvider {
        signature_verification_algorithms: algs,
        ..ring
    });
    let own = client_cert()?;
    // TLS 1.3 only: there the signature scheme names the curve, so the provider's P-521 key
    // signs with P-521 and SHA-512 (TLS 1.2 could pair it with a P-256 scheme).
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(std::sync::Arc::new(PinnedCert { pinned, algs }))
        .with_client_auth_cert(
            vec![own.der.clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(own.key.clone()).into(),
        )?;
    config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(tokio_rustls::TlsConnector::from(std::sync::Arc::new(
        config,
    )))
}

/// `algs` and ECDSA P-521 with SHA-512, which go-plugin's AutoMTLS server keys use and ring
/// does not verify (RustCrypto's p521 does, already in the build through pgp).
fn with_p521(
    algs: rustls::crypto::WebPkiSupportedAlgorithms,
) -> rustls::crypto::WebPkiSupportedAlgorithms {
    use rustls::pki_types::SignatureVerificationAlgorithm as Alg;
    static ALGS: std::sync::OnceLock<rustls::crypto::WebPkiSupportedAlgorithms> =
        std::sync::OnceLock::new();
    static P521: &dyn Alg = &EcdsaP521Sha512;
    *ALGS.get_or_init(|| {
        let all: Vec<&'static dyn Alg> = algs.all.iter().copied().chain([P521]).collect();
        let mut mapping = algs.mapping.to_vec();
        mapping.push((
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            std::slice::from_ref(&P521),
        ));
        rustls::crypto::WebPkiSupportedAlgorithms {
            all: Vec::leak(all),
            mapping: Vec::leak(mapping),
        }
    })
}

#[derive(Debug)]
struct EcdsaP521Sha512;

impl rustls::pki_types::SignatureVerificationAlgorithm for EcdsaP521Sha512 {
    fn verify_signature(
        &self,
        public_key: &[u8],
        message: &[u8],
        signature: &[u8],
    ) -> Result<(), rustls::pki_types::InvalidSignature> {
        use p521::ecdsa::signature::Verifier;
        let bad = |_| rustls::pki_types::InvalidSignature;
        let key = p521::ecdsa::VerifyingKey::from_sec1_bytes(public_key).map_err(bad)?;
        let signature = p521::ecdsa::Signature::from_der(signature).map_err(bad)?;
        key.verify(message, &signature).map_err(bad)
    }

    fn public_key_alg_id(&self) -> rustls::pki_types::AlgorithmIdentifier {
        rustls::pki_types::alg_id::ECDSA_P521
    }

    fn signature_alg_id(&self) -> rustls::pki_types::AlgorithmIdentifier {
        rustls::pki_types::alg_id::ECDSA_SHA512
    }
}

async fn tls_dial<S>(
    tls: tokio_rustls::TlsConnector,
    io: S,
) -> std::io::Result<TokioIo<tokio_rustls::client::TlsStream<S>>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let name = rustls::pki_types::ServerName::try_from("localhost").expect("a valid name");
    tls.connect(name, io).await.map(TokioIo::new)
}

/// Accepts exactly the certificate the provider named in its handshake (no CA, no name).
#[derive(Debug)]
struct PinnedCert {
    pinned: Vec<u8>,
    algs: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl rustls::client::danger::ServerCertVerifier for PinnedCert {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        match end_entity.as_ref() == self.pinned.as_slice() {
            true => Ok(rustls::client::danger::ServerCertVerified::assertion()),
            false => Err(rustls::Error::General(
                "the provider's certificate is not the one of its handshake".into(),
            )),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algs)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.algs.supported_schemes()
    }
}

/// A process that kills the provider's process group `pgid` once oxid is gone, however it
/// ends (`kill -9` and OOM kills included, which run no cleanup): a shell blocked reading a
/// pipe whose only writer is oxid, so the read ends when oxid does. Its own process group,
/// so a signal to oxid's group does not take it down first. Linux's parent-death signal is
/// not used: it fires when the spawning thread exits, and macOS has none. Killed with the
/// connection on a normal stop.
// shortcut: if the pid is reused as a new process group in the instant between oxid's
// exit and the shell's kill, that group is killed; pids are not reused that fast.
#[cfg(unix)]
pub(crate) fn spawn_watchdog(pgid: u32) -> Option<Child> {
    let mut cmd = Command::new("/bin/sh");
    cmd.args([
        "-c",
        r#"read _; kill -s KILL -- "-$1""#,
        "oxid-provider-watchdog",
    ])
    .arg(pgid.to_string())
    .stdin(Stdio::piped())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    crate::os_process::spawn_in_group(&mut cmd)
        .map_err(|e| {
            tracing::warn!(
                "Provider watchdog not started (the provider may outlive a killed oxid): {e}"
            )
        })
        .ok()
}

/// A child of [`spawn_tracked`]: dropped before [`Self::reaped`] (an interrupt, a timeout, the
/// future dropped early or by a panic: `kill_on_drop` kills only the child itself), its whole
/// process group dies; untracked then, and the watchdog (`kill_on_drop`) goes with it.
pub(crate) struct GroupGuard {
    pid: Option<u32>,
    #[cfg(unix)]
    _watchdog: Option<Child>,
}

impl GroupGuard {
    /// The child was reaped: what it left running keeps running.
    pub(crate) fn reaped(mut self) {
        if let Some(pid) = self.pid.take() {
            untrack_child(pid);
        }
    }
}

impl Drop for GroupGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            // Not reaped yet (`pid` is taken once it is).
            crate::os_process::kill_group(pid);
            untrack_child(pid);
        }
    }
}

/// Start `cmd` as a provider is started: in its own process group, one start at a time (see
/// [`SPAWNING`]), with the watchdog that kills the group if oxid is killed (unix), and tracked
/// so an interrupted run kills it.
pub(crate) fn spawn_tracked(
    cmd: &mut tokio::process::Command,
) -> std::io::Result<(tokio::process::Child, GroupGuard)> {
    let spawning = SPAWNING.lock().unwrap_or_else(|p| p.into_inner());
    let child = crate::os_process::spawn_in_group(cmd)?;
    let pid = child.id();
    #[cfg(unix)]
    let watchdog = pid.and_then(spawn_watchdog);
    drop(spawning);
    if let Some(pid) = pid {
        track_child(pid);
    }
    Ok((
        child,
        GroupGuard {
            pid,
            #[cfg(unix)]
            _watchdog: watchdog,
        },
    ))
}

/// PIDs of running provider processes. An interrupted run kills them before it exits:
/// `process::exit` skips `kill_on_drop`, and go-plugin providers ignore SIGINT.
static LIVE_PIDS: std::sync::Mutex<Vec<u32>> = std::sync::Mutex::new(Vec::new());

fn lock_live_pids() -> std::sync::MutexGuard<'static, Vec<u32>> {
    LIVE_PIDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Track a child oxid started in its own process group (a provider, a `local-exec` command),
/// so an interrupted run kills it.
pub fn track_child(pid: u32) {
    lock_live_pids().push(pid);
}

/// Stop tracking a child of [`track_child`] (it has exited, or is about to be reaped).
pub fn untrack_child(pid: u32) {
    lock_live_pids().retain(|p| *p != pid);
    #[cfg(windows)]
    crate::os_process::release(pid);
}

/// Kill every running provider process (before exiting on Ctrl-C).
pub fn kill_live_providers() {
    for pid in lock_live_pids().drain(..) {
        crate::os_process::kill_group(pid);
    }
}

#[derive(Debug)]
struct Handshake {
    _core_protocol: u32,
    app_protocol: u32,
    network_type: String,
    address: String,
    _protocol: String,
    /// go-plugin's AutoMTLS server certificate, when it was asked for one.
    server_cert: Option<String>,
}

fn parse_handshake(line: &str) -> Result<Handshake> {
    let parts: Vec<&str> = line.split('|').collect();
    if parts.len() < 5 {
        bail!(
            "Invalid provider handshake (expected 5 pipe-separated fields): '{}'",
            line
        );
    }

    Ok(Handshake {
        _core_protocol: parts[0].parse().context("Invalid core protocol version")?,
        app_protocol: parts[1].parse().context("Invalid app protocol version")?,
        network_type: parts[2].to_string(),
        address: parts[3].to_string(),
        _protocol: parts[4].to_string(),
        server_cert: parts
            .get(5)
            .filter(|c| !c.is_empty())
            .map(|c| c.to_string()),
    })
}
