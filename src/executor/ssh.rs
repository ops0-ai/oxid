//! The SSH communicator of the `remote-exec` and `file` provisioners, as OpenTofu 1.11.5's
//! (`internal/communicator/ssh`): a `connection` block's settings and defaults, connecting
//! (through one bastion, retried until `timeout`), commands in a pty, and uploads with the SCP
//! sink protocol (`scp -t`), so a server without SFTP works. WinRM is refused (no maintained
//! pure-Rust client).

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use russh::client;
use russh::keys::{Algorithm, Certificate, HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey};
use russh::{ChannelMsg, Pty};
use serde_json::Value as Json;

/// Every argument a `connection` block takes (OpenTofu's superset schema, WinRM's included).
pub const ARGS: &[&str] = &[
    "type",
    "host",
    "user",
    "password",
    "port",
    "timeout",
    "script_path",
    "target_platform",
    "private_key",
    "certificate",
    "host_key",
    "agent",
    "agent_identity",
    "proxy_scheme",
    "proxy_host",
    "proxy_port",
    "proxy_user_name",
    "proxy_user_password",
    "bastion_host",
    "bastion_host_key",
    "bastion_port",
    "bastion_user",
    "bastion_password",
    "bastion_private_key",
    "bastion_certificate",
    "https",
    "insecure",
    "cacert",
    "use_ntlm",
];

/// The arguments that hold a secret: masked wherever they would show, marked sensitive or not.
pub const SECRET_ARGS: &[&str] = &[
    "password",
    "private_key",
    "bastion_password",
    "bastion_private_key",
    "proxy_user_password",
];

/// The refusal of a WinRM connection (at plan when `type` is written as `"winrm"`, at apply when
/// it is computed).
pub const WINRM_REFUSED: &str = "connection type 'winrm' is not supported by oxid: only SSH \
     connections are (OpenTofu deprecated WinRM in 1.12 and removed it in 1.13); connect with \
     `type = \"ssh\"`, or apply with OpenTofu";

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);

/// One host to log in to: the target, or the bastion in front of it.
#[derive(Clone)]
struct Login {
    host: String,
    port: u16,
    user: String,
    password: String,
    private_key: String,
    certificate: String,
    host_key: String,
}

/// A `connection` block, evaluated, with OpenTofu's defaults. No `Debug`: it holds secrets.
pub struct Conn {
    target: Login,
    bastion: Option<Login>,
    agent: bool,
    agent_identity: String,
    windows: bool,
    script_path: String,
    timeout: Duration,
}

impl Conn {
    /// From the evaluated block `v` (an object; `type` included), as OpenTofu's
    /// `parseConnectionInfo`.
    pub fn from_json(v: &Json) -> Result<Conn> {
        let m = v
            .as_object()
            .ok_or_else(|| anyhow!("the connection configuration is not an object"))?;
        if let Some(k) = m.keys().find(|k| !ARGS.contains(&k.as_str())) {
            bail!("Unsupported argument: An argument named \"{k}\" is not expected here.");
        }
        let s = |k: &str| -> Result<String> {
            Ok(match m.get(k) {
                None | Some(Json::Null) => String::new(),
                Some(Json::String(s)) => s.clone(),
                Some(Json::Number(n)) => n.to_string(),
                Some(Json::Bool(b)) => b.to_string(),
                Some(_) => bail!("Incorrect attribute value type: `{k}` must be a string."),
            })
        };
        let port = |k: &str| -> Result<u16> {
            match s(k)?.as_str() {
                "" => Ok(0),
                p => p.parse().map_err(|_| {
                    anyhow!("Incorrect attribute value type: `{k}` must be a port number.")
                }),
            }
        };
        match s("type")?.as_str() {
            "" | "ssh" => {}
            "winrm" => bail!("{WINRM_REFUSED}"),
            t => bail!("connection type '{t}' not supported"),
        }
        if !s("proxy_host")?.is_empty() {
            bail!(
                "connecting through a proxy (`proxy_host`) is not supported by oxid yet; use a \
                 bastion host, or apply with OpenTofu"
            );
        }
        let user = match s("user")? {
            u if u.is_empty() => "root".to_string(),
            u => u,
        };
        let host = s("host")?;
        if host.is_empty() {
            bail!("host for provisioner cannot be empty");
        }
        let windows = match s("target_platform")?.as_str() {
            "" | "unix" => false,
            "windows" => true,
            _ => bail!("target_platform for provisioner has to be either unix or windows"),
        };
        let script_path = match (s("script_path")?, windows) {
            (p, _) if !p.is_empty() => p,
            (_, false) => "/tmp/terraform_%RAND%.sh".to_string(),
            (_, true) => "C:/windows/temp/terraform_%RAND%.cmd".to_string(),
        };
        // An invalid duration falls back to the default, as OpenTofu.
        let timeout = crate::state::lock::parse_duration(&s("timeout")?).unwrap_or(DEFAULT_TIMEOUT);
        let agent = match m.get("agent") {
            None | Some(Json::Null) => {
                std::env::var_os("SSH_AUTH_SOCK").is_some_and(|v| !v.is_empty())
            }
            Some(Json::Bool(b)) => *b,
            Some(Json::String(b)) if b == "true" || b == "false" => b == "true",
            Some(_) => bail!("Incorrect attribute value type: `agent` must be a bool."),
        };
        let target = Login {
            host,
            port: match port("port")? {
                0 => 22,
                p => p,
            },
            user,
            password: s("password")?,
            private_key: s("private_key")?,
            certificate: s("certificate")?,
            host_key: s("host_key")?,
        };
        let bastion = match s("bastion_host")? {
            h if h.is_empty() => None,
            host => {
                let or = |v: String, d: &str| if v.is_empty() { d.to_string() } else { v };
                Some(Login {
                    host,
                    port: match port("bastion_port")? {
                        0 => target.port,
                        p => p,
                    },
                    user: or(s("bastion_user")?, &target.user),
                    password: or(s("bastion_password")?, &target.password),
                    private_key: or(s("bastion_private_key")?, &target.private_key),
                    certificate: or(s("bastion_certificate")?, &target.certificate),
                    // `bastion_host_key`, else `host_key` as every OpenTofu release checks it:
                    // a pinned target never accepts an unchecked bastion (which would collect
                    // the password it defaults to).
                    host_key: or(s("bastion_host_key")?, &target.host_key),
                })
            }
        };
        Ok(Conn {
            target,
            bastion,
            agent,
            agent_identity: s("agent_identity")?,
            windows,
            script_path,
            timeout,
        })
    }

    /// Where the next script goes: `script_path` with `%RAND%` replaced by a random number.
    pub fn script_path(&self) -> String {
        let n = (uuid::Uuid::new_v4().as_u128() as u32) & 0x7fff_ffff;
        self.script_path.replace("%RAND%", &n.to_string())
    }

    pub fn windows(&self) -> bool {
        self.windows
    }

    /// `arg` quoted as one word of the target's shell.
    pub fn quote(&self, arg: &str) -> Result<String> {
        if self.windows {
            // What would end the argument or start another command is refused, not quoted;
            // `%VAR%` (and `!VAR!`) are left for cmd.exe to expand, as OpenTofu leaves them.
            if arg.contains(['"', '&', '|', '<', '>', '^', '\n', '\r']) {
                bail!("{arg:?} holds a character cmd.exe treats specially");
            }
            return Ok(match arg.contains([' ', '\t']) || arg.is_empty() {
                true => format!("\"{arg}\""),
                false => arg.to_string(),
            });
        }
        Ok(shlex::try_quote(arg)
            .map_err(|_| anyhow!("a path holds a NUL byte"))?
            .into_owned())
    }

    /// OpenTofu's `Connecting to remote host via SSH...` message, and the bastion's.
    fn connecting(&self) -> String {
        let t = &self.target;
        let mut msg = format!(
            "Connecting to remote host via SSH...\n  Host: {}\n  User: {}\n  Password: {}\n  \
             Private key: {}\n  Certificate: {}\n  SSH Agent: {}\n  Checking Host Key: {}\n  \
             Target Platform: {}\n",
            ip_format(&t.host),
            t.user,
            !t.password.is_empty(),
            !t.private_key.is_empty(),
            !t.certificate.is_empty(),
            self.agent,
            !t.host_key.is_empty(),
            if self.windows { "windows" } else { "unix" },
        );
        if let Some(b) = &self.bastion {
            msg.push_str(&format!(
                "Using configured bastion host...\n  Host: {}\n  User: {}\n  Password: {}\n  \
                 Private key: {}\n  Certificate: {}\n  SSH Agent: {}\n  Checking Host Key: {}",
                ip_format(&b.host),
                b.user,
                !b.password.is_empty(),
                !b.private_key.is_empty(),
                !b.certificate.is_empty(),
                self.agent,
                !b.host_key.is_empty(),
            ));
        }
        msg
    }
}

/// An IPv6 address in brackets, as OpenTofu shows and dials it; anything else as it is.
fn ip_format(host: &str) -> String {
    match host.parse::<std::net::Ipv6Addr>() {
        Ok(_) => format!("[{host}]"),
        Err(_) => host.to_string(),
    }
}

/// `host` as dialed: an IPv6 address written in brackets (`[::1]`) without them.
fn bare(host: &str) -> &str {
    match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        Some(h) if h.parse::<std::net::Ipv6Addr>().is_ok() => h,
        _ => host,
    }
}

/// A login's parsed keys, read before the first attempt (a bad key fails at once).
struct Keys {
    private_key: Option<Arc<PrivateKey>>,
    certificate: Option<Certificate>,
    host_key: Option<PublicKey>,
}

impl Keys {
    fn of(l: &Login) -> Result<Keys> {
        // Never quote a key in an error: the message would carry the secret.
        let private_key = match l.private_key.as_str() {
            "" => None,
            pk => Some(Arc::new(
                russh::keys::decode_secret_key(pk, None)
                    .map_err(|e| anyhow!("Failed to parse ssh private key: {e}"))?,
            )),
        };
        let certificate = match (l.certificate.trim(), &private_key) {
            ("", _) | (_, None) => None,
            (c, Some(_)) => Some(
                Certificate::from_openssh(c)
                    .map_err(|e| anyhow!("failed to parse certificate: {e}"))?,
            ),
        };
        // As OpenTofu reads it (a known_hosts entry it writes): a word (the key type, not
        // checked: the key names its own) and the base64 key; anything after is ignored.
        let host_key = match l.host_key.split_whitespace().collect::<Vec<_>>()[..] {
            [] => None,
            // Accepted by 0.11 before 0.11.2: kept for 0.11, with a warning.
            [key] => match russh::keys::parse_public_key_base64(key) {
                Ok(k) => {
                    eprintln!(
                        "warning: connection to {}: a host_key without its key type (a bare \
                         base64 key) is deprecated and refused from oxid 0.12, as OpenTofu \
                         refuses it: write it as \"{} {key}\"",
                        ip_format(&l.host),
                        k.algorithm().as_str()
                    );
                    Some(k)
                }
                Err(_) => bail!("knownhosts: host_key: knownhosts: missing key type pattern"),
            },
            [_, key, ..] => Some(
                russh::keys::parse_public_key_base64(key)
                    .map_err(|e| anyhow!("knownhosts: host_key: {e}"))?,
            ),
        };
        Ok(Keys {
            private_key,
            certificate,
            host_key,
        })
    }

    /// russh's settings: OpenTofu's keepalives (every 2s, given up after about 2 minutes) and,
    /// with a host key, only that key's algorithm (so a server with several keys shows that one).
    fn config(&self) -> Arc<client::Config> {
        let mut c = client::Config {
            keepalive_interval: Some(Duration::from_secs(2)),
            keepalive_max: 60,
            ..Default::default()
        };
        if let Some(k) = &self.host_key {
            c.preferred.key = Cow::Owned(match k.algorithm() {
                Algorithm::Rsa { .. } => vec![
                    Algorithm::Rsa {
                        hash: Some(HashAlg::Sha512),
                    },
                    Algorithm::Rsa {
                        hash: Some(HashAlg::Sha256),
                    },
                    Algorithm::Rsa { hash: None },
                ],
                a => vec![a],
            });
        }
        Arc::new(c)
    }
}

/// Accepts the server's key when no host key is pinned (as OpenTofu), else only that key; a
/// refused one is kept for the error ([`handshake`]).
struct Check(Option<PublicKey>, Arc<std::sync::Mutex<Option<String>>>);

/// A key as a mismatch names it: its type and SHA256 fingerprint.
fn key_text(k: &PublicKey) -> String {
    format!(
        "{} {}",
        k.algorithm().as_str(),
        k.fingerprint(HashAlg::Sha256)
    )
}

impl client::Handler for Check {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        use russh::keys::PublicKeyOrCertificate as K;
        // shortcut: a host certificate signed by a CA given as `host_key` is not accepted
        // (OpenTofu's `@cert-authority` path); pin the host's own key instead.
        let (ok, seen) = match (&self.0, key) {
            (None, _) => (true, None),
            (Some(want), K::PublicKey { key, .. }) => {
                (key.key_data() == want.key_data(), Some(key_text(key)))
            }
            (Some(_), K::Certificate(_)) => (false, Some("a host certificate".to_string())),
        };
        if !ok {
            *self.1.lock().unwrap_or_else(|e| e.into_inner()) = seen;
        }
        Ok(ok)
    }
}

/// A connected session; the bastion's, when there is one, lives as long as it.
pub struct Session {
    handle: client::Handle<Check>,
    _bastion: Option<client::Handle<Check>>,
}

/// Connect as `c` says, retried (backoff from 1s to 20s) until its timeout, as OpenTofu's
/// `communicator.Retry`. `say` shows OpenTofu's messages (`file` connects without them).
pub async fn connect(c: &Conn, say: Option<&(dyn Fn(&str) + Sync)>) -> Result<Session> {
    let keys = Keys::of(&c.target)?;
    let bastion_keys = c.bastion.as_ref().map(Keys::of).transpose()?;
    // An agent that cannot be reached fails at once, as OpenTofu's (not retried).
    #[cfg(unix)]
    if c.agent {
        russh::keys::agent::client::AgentClient::connect_env()
            .await
            .context("SSH agent")?;
    }
    // Each hop whose key is not pinned, once per host: the target without `host_key`, the
    // bastion without `bastion_host_key` (which defaults to `host_key`).
    static WARNED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let unpinned = (c.target.host_key.is_empty())
        .then_some(("connection to", &c.target.host, "host_key"))
        .into_iter()
        .chain(
            (c.bastion.as_ref())
                .filter(|b| b.host_key.is_empty())
                .map(|b| ("bastion", &b.host, "bastion_host_key")),
        );
    for (what, host, setting) in unpinned {
        let first = {
            let mut warned = WARNED.lock().unwrap_or_else(|e| e.into_inner());
            let first = !warned.contains(host);
            if first {
                warned.push(host.clone());
            }
            first
        };
        if first {
            eprintln!(
                "warning: {what} {}: {setting} is not set, so any host key is accepted there \
                 and the connection may be intercepted",
                ip_format(host)
            );
        }
    }
    let deadline = tokio::time::Instant::now() + c.timeout;
    let mut delay = Duration::ZERO;
    let mut last: Option<anyhow::Error> = None;
    loop {
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + delay)).await;
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        if let Some(say) = say {
            say(&c.connecting());
        }
        match tokio::time::timeout_at(deadline, dial(c, &keys, bastion_keys.as_ref())).await {
            Ok(Ok(s)) => {
                if let Some(say) = say {
                    say("Connected!");
                }
                return Ok(s);
            }
            Ok(Err(e)) => last = Some(e),
            Err(_) => break,
        }
        delay = match delay.is_zero() {
            true => Duration::from_secs(1),
            false => (delay * 2).min(Duration::from_secs(20)),
        };
    }
    match last {
        Some(e) => bail!("timeout - last error: {e:#}"),
        None => bail!("timeout"),
    }
}

/// A TCP connection to `l` (15s to answer, as OpenTofu).
async fn tcp(l: &Login) -> Result<tokio::net::TcpStream> {
    let addr = format!("{}:{}", ip_format(&l.host), l.port);
    let dial = tokio::net::TcpStream::connect((bare(&l.host), l.port));
    match tokio::time::timeout(Duration::from_secs(15), dial).await {
        Ok(Ok(s)) => {
            let _ = s.set_nodelay(true);
            Ok(s)
        }
        Ok(Err(e)) => bail!("dial tcp {addr}: {e}"),
        Err(_) => bail!("dial tcp {addr}: i/o timeout"),
    }
}

/// A handshake error as OpenTofu words the host key one, naming the host, the pinned key and
/// the one `check` refused.
fn handshake(e: russh::Error, host: &str, check: &Check) -> anyhow::Error {
    match e {
        russh::Error::UnknownKey => {
            let seen = check.1.lock().unwrap_or_else(|e| e.into_inner()).clone();
            anyhow!(
                "ssh: handshake failed: knownhosts: key mismatch: {host} presented {}, host_key \
                 pins {}",
                seen.as_deref().unwrap_or("another key"),
                check.0.as_ref().map_or("no key".to_string(), key_text)
            )
        }
        e => anyhow!("ssh: handshake failed: {e}"),
    }
}

impl Check {
    fn new(key: &Option<PublicKey>) -> Self {
        Check(key.clone(), Arc::default())
    }

    /// Another handle on the same refused key (`self` goes to the connection).
    fn twin(&self) -> Self {
        Check(self.0.clone(), self.1.clone())
    }
}

/// One attempt: the TCP connection (or the bastion's forwarded channel), the handshake and the
/// login.
async fn dial(c: &Conn, keys: &Keys, bastion_keys: Option<&Keys>) -> Result<Session> {
    let t = &c.target;
    let addr = format!("{}:{}", ip_format(&t.host), t.port);
    let failed = |e: anyhow::Error| anyhow!("SSH authentication failed ({}@{addr}): {e:#}", t.user);
    let check = Check::new(&keys.host_key);
    let seen = check.twin();
    let (mut handle, bastion) = match (&c.bastion, bastion_keys) {
        (Some(b), Some(bk)) => {
            let at_bastion = |e: anyhow::Error| anyhow!("Error connecting to bastion: {e:#}");
            let stream = tcp(b).await.map_err(at_bastion)?;
            let bastion_check = Check::new(&bk.host_key);
            let bastion_seen = bastion_check.twin();
            let mut bh = client::connect_stream(bk.config(), stream, bastion_check)
                .await
                .map_err(|e| at_bastion(handshake(e, &b.host, &bastion_seen)))?;
            login(&mut bh, b, bk, c).await.map_err(at_bastion)?;
            let ch = bh
                .channel_open_direct_tcpip(bare(&t.host), u32::from(t.port), "127.0.0.1", 0)
                .await
                .map_err(|e| {
                    anyhow!("ssh: rejected: connect to {addr} through the bastion: {e}")
                })?;
            let h = client::connect_stream(keys.config(), ch.into_stream(), check)
                .await
                .map_err(|e| failed(handshake(e, &t.host, &seen)))?;
            (h, Some(bh))
        }
        _ => {
            let stream = tcp(t).await?;
            let h = client::connect_stream(keys.config(), stream, check)
                .await
                .map_err(|e| failed(handshake(e, &t.host, &seen)))?;
            (h, None)
        }
    };
    login(&mut handle, t, keys, c).await.map_err(failed)?;
    Ok(Session {
        handle,
        _bastion: bastion,
    })
}

/// Log in as OpenTofu tries: the private key (with its certificate when given), the password,
/// keyboard-interactive answering each prompt with the password, then the agent's keys.
async fn login(h: &mut client::Handle<Check>, l: &Login, keys: &Keys, c: &Conn) -> Result<()> {
    let user = l.user.as_str();
    if let Some(key) = &keys.private_key {
        let ok = match &keys.certificate {
            // An RSA certificate signs with the server's rsa-sha2 hash: russh's
            // `authenticate_openssh_cert` signs it as SHA-1 `ssh-rsa`, which OpenSSH 8.8+ refuses.
            Some(cert) if key.algorithm().is_rsa() => {
                let hash = rsa_hash(h).await?;
                let mut signer = LocalKey(key.clone());
                h.authenticate_certificate_with(user, cert.clone(), hash, &mut signer)
                    .await?
            }
            Some(cert) => {
                h.authenticate_openssh_cert(user, key.clone(), cert.clone())
                    .await?
            }
            None => {
                let hash = rsa_hash(h).await?;
                h.authenticate_publickey(user, PrivateKeyWithHashAlg::new(key.clone(), hash))
                    .await?
            }
        };
        if ok.success() {
            return Ok(());
        }
    }
    if !l.password.is_empty() {
        if h.authenticate_password(user, l.password.as_str())
            .await?
            .success()
        {
            return Ok(());
        }
        use client::KeyboardInteractiveAuthResponse as R;
        let mut r = h
            .authenticate_keyboard_interactive_start(user, None)
            .await?;
        while let R::InfoRequest { prompts, .. } = r {
            let answers = prompts.iter().map(|_| l.password.clone()).collect();
            r = h.authenticate_keyboard_interactive_respond(answers).await?;
        }
        if matches!(r, R::Success) {
            return Ok(());
        }
    }
    if c.agent && agent_login(h, user, &c.agent_identity).await? {
        return Ok(());
    }
    bail!("ssh: handshake failed: ssh: unable to authenticate, no supported methods remain")
}

/// Signs a login with a local private key, for russh's `authenticate_certificate_with`: the
/// data to sign with the signature appended as an SSH string, as an agent's answer is.
struct LocalKey(Arc<PrivateKey>);

#[derive(Debug, thiserror::Error)]
enum SignError {
    #[error(transparent)]
    Send(#[from] russh::SendError),
    #[error("signing the login failed: {0}")]
    Key(String),
}

impl russh::Signer for LocalKey {
    type Error = SignError;

    async fn auth_sign(
        &mut self,
        _: &russh::keys::agent::AgentIdentity,
        hash_alg: Option<HashAlg>,
        mut to_sign: Vec<u8>,
    ) -> Result<Vec<u8>, SignError> {
        use russh::keys::signature::Signer;
        use russh::keys::ssh_encoding::Encode;
        use russh::keys::ssh_key::{private::KeypairData, Signature};
        let key = self.0.as_ref();
        let fail = |e: &dyn std::fmt::Display| SignError::Key(e.to_string());
        let sig: Signature = match key.key_data() {
            KeypairData::Rsa(rsa) => (rsa, hash_alg).try_sign(&to_sign),
            _ => key.try_sign(&to_sign),
        }
        .map_err(|e| fail(&e))?;
        let blob = sig.encode_vec().map_err(|e| fail(&e))?;
        blob.as_slice().encode(&mut to_sign).map_err(|e| fail(&e))?;
        Ok(to_sign)
    }
}

/// The RSA signature hash the server takes (SHA-256 when it does not say).
async fn rsa_hash(h: &client::Handle<Check>) -> Result<Option<HashAlg>> {
    Ok(h.best_supported_rsa_hash()
        .await?
        .unwrap_or(Some(HashAlg::Sha256)))
}

/// Log in with the keys of the agent at `SSH_AUTH_SOCK`, `identity`'s first (OpenTofu's
/// `agent_identity`: a key file, its `.pub`, or a key comment).
#[cfg(unix)]
async fn agent_login(h: &mut client::Handle<Check>, user: &str, identity: &str) -> Result<bool> {
    use russh::keys::agent::AgentIdentity;
    let mut agent = russh::keys::agent::client::AgentClient::connect_env()
        .await
        .context("SSH agent")?;
    let mut ids = agent.request_identities().await.context("SSH agent")?;
    if !identity.is_empty() {
        let wanted = identity_key(identity);
        ids.sort_by_key(|id| match () {
            _ if wanted.as_ref() == Some(id.public_key().key_data())
                || id.comment() == identity =>
            {
                0
            }
            _ if id.comment().ends_with(identity) => 1,
            _ => 2,
        });
    }
    let hash = rsa_hash(h).await?;
    for id in ids {
        // shortcut: the agent's certificates are skipped; give `certificate` with the key.
        let AgentIdentity::PublicKey { key, .. } = id else {
            continue;
        };
        if h.authenticate_publickey_with(user, key, hash, &mut agent)
            .await?
            .success()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// shortcut: no SSH agent on Windows (its named pipe or Pageant); the other methods still work.
#[cfg(not(unix))]
async fn agent_login(_: &mut client::Handle<Check>, _: &str, _: &str) -> Result<bool> {
    Ok(false)
}

/// The public key of the identity file `id` (a private key, or `id.pub`).
#[cfg(unix)]
fn identity_key(id: &str) -> Option<russh::keys::ssh_key::public::KeyData> {
    let pubfile = match id.ends_with(".pub") {
        true => None,
        false => Some(format!("{id}.pub")),
    };
    std::iter::once(id.to_string())
        .chain(pubfile)
        .filter_map(|p| std::fs::read_to_string(p).ok())
        .find_map(|d| {
            russh::keys::decode_secret_key(&d, None)
                .map(|k| k.public_key().key_data().clone())
                .ok()
                .or_else(|| {
                    PublicKey::from_openssh(d.trim())
                        .ok()
                        .map(|k| k.key_data().clone())
                })
        })
}

/// The longest line kept whole: a longer one is shown in pieces, so a server cannot make oxid
/// buffer without bound.
const MAX_LINE: usize = 64 * 1024;

/// Complete lines of a stream as they come, the rest kept until the next data or the end.
#[derive(Default)]
struct Lines(Vec<u8>);

impl Lines {
    fn push(&mut self, data: &[u8], out: &mut impl FnMut(&str)) {
        self.0.extend_from_slice(data);
        while let Some(i) = self.0.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = self.0.drain(..=i).collect();
            out(&String::from_utf8_lossy(&line));
        }
        if self.0.len() > MAX_LINE {
            self.flush(out);
        }
    }

    fn flush(&mut self, out: &mut impl FnMut(&str)) {
        if !self.0.is_empty() {
            out(&String::from_utf8_lossy(&std::mem::take(&mut self.0)));
        }
    }
}

/// The name of a signal a remote command ended with (`TERM`), and Go's exit status for it
/// (128 plus its number, as `ssh.Waitmsg`).
fn signal_of(sig: russh::Sig) -> (String, u32) {
    use russh::Sig;
    let (name, n) = match sig {
        Sig::ABRT => ("ABRT", 6),
        Sig::ALRM => ("ALRM", 14),
        Sig::FPE => ("FPE", 8),
        Sig::HUP => ("HUP", 1),
        Sig::ILL => ("ILL", 4),
        Sig::INT => ("INT", 2),
        Sig::KILL => ("KILL", 9),
        Sig::PIPE => ("PIPE", 13),
        Sig::QUIT => ("QUIT", 3),
        Sig::SEGV => ("SEGV", 11),
        Sig::TERM => ("TERM", 15),
        Sig::USR1 => ("USR1", 10),
        Sig::Custom(c) => return (c, 128),
    };
    (name.to_string(), 128 + n)
}

/// A server's refusal of a `want_reply` request (the pty, the command).
const REFUSED: &str = "ssh: the server refused to start the command (or its pty)";

/// Why a remote command failed, as Go's `ssh.ExitError` says it; `None` when it succeeded.
fn exit_reason(status: Option<u32>, signal: Option<(String, u32)>) -> Option<String> {
    match (status, signal) {
        (_, Some((sig, n))) => Some(format!("Process exited with status {n} from signal {sig}")),
        (Some(0), None) => None,
        (Some(n), None) => Some(format!("Process exited with status {n}")),
        (None, None) => {
            Some("wait: remote command exited without exit status or exit signal".to_string())
        }
    }
}

impl Session {
    /// A new session channel; when that fails, one reconnect (a single attempt, no retries) and
    /// a second try, as OpenTofu's `newSession`.
    async fn channel(&mut self, c: &Conn) -> Result<russh::Channel<client::Msg>> {
        if let Ok(ch) = self.handle.channel_open_session().await {
            return Ok(ch);
        }
        let keys = Keys::of(&c.target)?;
        let bastion_keys = c.bastion.as_ref().map(Keys::of).transpose()?;
        *self = dial(c, &keys, bastion_keys.as_ref()).await?;
        Ok(self.handle.channel_open_session().await?)
    }

    /// Run `command` (in a pty when `pty`, as OpenTofu on unix), each line it prints to `out`;
    /// why it failed, `None` when it exited 0.
    pub async fn exec(
        &mut self,
        c: &Conn,
        command: &str,
        pty: bool,
        mut out: impl FnMut(&str),
    ) -> Result<Option<String>> {
        let mut ch = self.channel(c).await?;
        if pty {
            let modes = [
                (Pty::ECHO, 0),
                (Pty::TTY_OP_ISPEED, 14400),
                (Pty::TTY_OP_OSPEED, 14400),
            ];
            ch.request_pty(true, "xterm", 80, 40, 0, 0, &modes).await?;
            // Its answer before the command starts: a refused pty runs nothing, as in OpenTofu.
            loop {
                match ch.wait().await {
                    Some(ChannelMsg::Success) => break,
                    Some(ChannelMsg::Failure) | None => bail!("{REFUSED}"),
                    Some(_) => {}
                }
            }
        }
        ch.exec(true, format!("{}\n", command.trim())).await?;
        // No input: the command reads EOF, as Go's `ssh.Session` with no `Stdin` gives it.
        ch.eof().await?;
        let (mut stdout, mut stderr) = (Lines::default(), Lines::default());
        let (mut status, mut signal) = (None, None);
        while let Some(msg) = ch.wait().await {
            match msg {
                ChannelMsg::Data { data } => stdout.push(&data, &mut out),
                ChannelMsg::ExtendedData { data, .. } => stderr.push(&data, &mut out),
                ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
                ChannelMsg::ExitSignal { signal_name, .. } => signal = Some(signal_of(signal_name)),
                ChannelMsg::Failure => bail!("{REFUSED}"),
                _ => {}
            }
        }
        stdout.flush(&mut out);
        stderr.flush(&mut out);
        Ok(exit_reason(status, signal))
    }

    /// Upload `size` bytes of `data` to the file `path` (mode 0644), as OpenTofu's `Upload`.
    pub async fn upload(
        &mut self,
        c: &Conn,
        path: &str,
        data: impl tokio::io::AsyncRead + Unpin,
        size: u64,
    ) -> Result<()> {
        let (dir, name) = split_path(path);
        let mut scp = Scp::start(self, c, &format!("scp -vt -- {}", c.quote(&dir)?)).await?;
        scp.file(&name, data, size).await?;
        scp.finish().await
    }

    /// Upload the directory `src` to `dst` (OpenTofu's `UploadDir`): its entries into `dst` when
    /// `src` ends with a slash, else the directory itself.
    pub async fn upload_dir(&mut self, c: &Conn, dst: &str, src: &str) -> Result<()> {
        let mut scp = Scp::start(self, c, &format!("scp -rvt -- {}", c.quote(dst)?)).await?;
        let path = std::path::Path::new(src);
        match src.ends_with('/') || src.ends_with(std::path::MAIN_SEPARATOR) {
            true => scp.entries(path).await?,
            false => {
                let name = (path.file_name())
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| src.to_string());
                scp.dir(&name, path).await?
            }
        }
        scp.finish().await
    }

    /// Upload the script `body` to `path` (`#!/bin/sh` first unless it has its own, on unix)
    /// and make it executable, as OpenTofu's `UploadScript`.
    pub async fn upload_script(&mut self, c: &Conn, path: &str, body: Vec<u8>) -> Result<()> {
        if body.len() < 2 {
            bail!("Error reading script: EOF");
        }
        let script = match c.windows || body.starts_with(b"#!") {
            true => body,
            false => [b"#!/bin/sh\n".as_slice(), &body].concat(),
        };
        let size = script.len() as u64;
        self.upload(c, path, script.as_slice(), size).await?;
        if !c.windows {
            let mut output = String::new();
            // 0700, not OpenTofu's 0777: another user on the host could rewrite it before it runs.
            let cmd = format!("chmod 0700 {}", c.quote(path)?);
            if let Some(why) = self.exec(c, &cmd, true, |l| output.push_str(l)).await? {
                bail!(
                    "Error chmodding script file to 0700 in remote machine {why}: {}",
                    output.trim_end()
                );
            }
        }
        Ok(())
    }
}

/// Go's `filepath.Dir` and `filepath.Base` of a remote path (slashes).
fn split_path(path: &str) -> (String, String) {
    let cut = path.rfind('/').map_or(0, |i| i + 1);
    let dir = match path[..cut].trim_end_matches('/') {
        "" if cut > 0 => "/".to_string(),
        "" => ".".to_string(),
        d => d.to_string(),
    };
    let trimmed = path.trim_end_matches('/');
    let base = match () {
        _ if path.is_empty() => ".",
        _ if trimmed.is_empty() => "/",
        _ => trimmed.rsplit('/').next().unwrap_or(trimmed),
    };
    (dir, base.to_string())
}

/// Refuse a name an SCP record cannot hold: a line break would end the record early and start
/// another (a file or directory the configuration did not name).
fn record_name(name: &str) -> Result<()> {
    match name.contains(['\n', '\r']) {
        true => bail!("{name:?}: a file name with a line break cannot be uploaded with SCP"),
        false => Ok(()),
    }
}

/// An SCP sink (`scp -t`) on the server: records sent, each acknowledged with a status byte.
/// The channel is split so that a write waiting for window space still sees the channel close.
struct Scp {
    w: russh::ChannelWriteHalf<client::Msg>,
    r: russh::ChannelReadHalf,
    st: Sink,
}

/// What the sink sent back so far.
#[derive(Default)]
struct Sink {
    stdout: VecDeque<u8>,
    status: Option<u32>,
    signal: Option<(String, u32)>,
    refused: bool,
    /// It sent more than acknowledgements hold (a hostile or broken server).
    flooded: bool,
    closed: bool,
}

impl Sink {
    /// Take in one message of the channel (`None`: it closed); `false` once it is closed.
    fn take(&mut self, msg: Option<ChannelMsg>) -> bool {
        match msg {
            Some(ChannelMsg::Data { data }) => {
                self.stdout.extend(data.iter());
                if self.stdout.len() > MAX_LINE {
                    (self.flooded, self.closed) = (true, true);
                }
            }
            Some(ChannelMsg::ExitStatus { exit_status }) => self.status = Some(exit_status),
            Some(ChannelMsg::ExitSignal { signal_name, .. }) => {
                self.signal = Some(signal_of(signal_name))
            }
            Some(ChannelMsg::Failure) => (self.refused, self.closed) = (true, true),
            Some(_) => {}
            None => self.closed = true,
        }
        !self.closed
    }

    fn exit_error(&self) -> anyhow::Error {
        match self.status {
            _ if self.refused => anyhow!("{REFUSED}"),
            _ if self.flooded => anyhow!("the SCP sink sent more than its acknowledgements"),
            Some(127) => anyhow!(
                "SCP failed to start. This usually means that SCP is not\nproperly installed on \
                 the remote system."
            ),
            status => anyhow!(
                "{}",
                exit_reason(status, self.signal.clone())
                    .unwrap_or_else(|| "the SCP session ended early".to_string())
            ),
        }
    }
}

impl Scp {
    /// Start `command` (`scp -t ...`) and read the sink's first acknowledgement, which it sends
    /// as it starts.
    async fn start(s: &mut Session, c: &Conn, command: &str) -> Result<Scp> {
        let ch = s.channel(c).await?;
        ch.exec(true, command).await?;
        let (r, w) = ch.split();
        let mut scp = Scp {
            w,
            r,
            st: Sink::default(),
        };
        scp.ack().await?;
        Ok(scp)
    }

    async fn byte(&mut self) -> Result<u8> {
        loop {
            if let Some(b) = self.st.stdout.pop_front() {
                return Ok(b);
            }
            if !self.st.take(self.r.wait().await) {
                return Err(self.st.exit_error());
            }
        }
    }

    /// The sink's acknowledgement: 0, or 1 or 2 and a message line.
    async fn ack(&mut self) -> Result<()> {
        if self.byte().await? == 0 {
            return Ok(());
        }
        // At most 4 KiB of message, as Go's `bufio.Reader.ReadLine` returns.
        let mut msg = Vec::new();
        while msg.len() < 4096 {
            match self.byte().await? {
                b'\n' => break,
                b => msg.push(b),
            }
        }
        bail!("{}", String::from_utf8_lossy(&msg))
    }

    /// Send `data`, failing when the channel closes meanwhile (the sink stopped, the session
    /// ended) instead of waiting for window space that never comes.
    async fn send(&mut self, data: impl tokio::io::AsyncRead + Unpin) -> Result<()> {
        let sending = self.w.data(data);
        tokio::pin!(sending);
        loop {
            tokio::select! {
                sent = &mut sending => return Ok(sent?),
                msg = self.r.wait() => if !self.st.take(msg) {
                    return Err(self.st.exit_error());
                },
            }
        }
    }

    async fn file(
        &mut self,
        name: &str,
        data: impl tokio::io::AsyncRead + Unpin,
        size: u64,
    ) -> Result<()> {
        record_name(name)?;
        self.send(format!("C0644 {size} {name}\n").as_bytes())
            .await?;
        self.ack().await?;
        // At most `size` bytes: a file that grows meanwhile cannot break the protocol.
        // shortcut: one that shrinks meanwhile sends fewer bytes and the sink waits for the
        // rest until Ctrl-C (the server still answers keepalives); upgrade if it shows up.
        self.send(tokio::io::AsyncReadExt::take(data, size)).await?;
        self.send(b"\0".as_slice()).await?;
        self.ack().await
    }

    /// The directory `path` as `name` and what it holds.
    async fn dir(&mut self, name: &str, path: &std::path::Path) -> Result<()> {
        record_name(name)?;
        self.send(format!("D0755 0 {name}\n").as_bytes()).await?;
        self.ack().await?;
        Box::pin(self.entries(path)).await?;
        self.send(b"E\n".as_slice()).await?;
        self.ack().await
    }

    /// The entries of the directory `path`, by name; symbolic links followed.
    async fn entries(&mut self, path: &std::path::Path) -> Result<()> {
        let mut names: Vec<std::ffi::OsString> = std::fs::read_dir(path)
            .with_context(|| format!("open {}", path.display()))?
            .map(|e| e.map(|e| e.file_name()))
            .collect::<std::io::Result<_>>()
            .with_context(|| format!("readdir {}", path.display()))?;
        names.sort();
        for n in names {
            let p = path.join(&n);
            let name = n.to_string_lossy().into_owned();
            let meta = std::fs::metadata(&p).with_context(|| format!("stat {}", p.display()))?;
            if meta.is_dir() {
                self.dir(&name, &p).await?;
            } else {
                let f = tokio::fs::File::open(&p)
                    .await
                    .with_context(|| format!("open {}", p.display()))?;
                self.file(&name, f, meta.len()).await?;
            }
        }
        Ok(())
    }

    /// The end of the upload: the sink's exit status (none is an error, as in Go's `ssh`).
    async fn finish(mut self) -> Result<()> {
        self.w.eof().await?;
        while self.st.take(self.r.wait().await) {}
        match (self.st.status, &self.st.signal, self.st.refused) {
            (Some(0), None, false) => Ok(()),
            _ => Err(self.st.exit_error()),
        }
    }
}
