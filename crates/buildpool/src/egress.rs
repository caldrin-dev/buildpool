use crate::{
    Network, Networks,
    config::EgressSettings,
    egress_token::{self, Claims},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::SigningKey;
use reqwest::Url;
use sha2::{Digest, Sha256};
use std::{
    fmt,
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

const TOKEN_GRACE: Duration = Duration::from_secs(5 * 60);
const MAX_PRIVATE_KEY_BYTES: u64 = 16_384;
const PROXY_USER: &str = "buildpool";
pub(crate) const RUN_PROXY_ENV: &str = "BUILDPOOL_RUN_EGRESS";

pub(crate) struct Egress {
    proxy: Url,
    attest: Url,
    key: SigningKey,
    key_path: PathBuf,
    fingerprint: String,
}

#[derive(Debug, Default)]
pub(crate) struct JobEgress {
    pub(crate) run: Option<ProxyAccess>,
    pub(crate) build: Option<ProxyAccess>,
}

pub(crate) struct ProxyAccess {
    url: Url,
    token: String,
    basic: String,
    pub(crate) cache_key: String,
}

impl fmt::Debug for ProxyAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyAccess")
            .field("cache_key", &self.cache_key)
            .finish_non_exhaustive()
    }
}

impl ProxyAccess {
    pub(crate) fn url(&self) -> &str {
        self.url.as_str()
    }
}

impl JobEgress {
    pub(crate) fn needs_proxy(&self) -> bool {
        self.run.is_some() || self.build.is_some()
    }

    pub(crate) fn redact(&self, mut text: String) -> String {
        for access in [&self.run, &self.build].into_iter().flatten() {
            for secret in [access.url(), &access.token, &access.basic] {
                if text.contains(secret) {
                    text = text.replace(secret, "[redacted]");
                }
            }
        }
        text
    }
}

impl Egress {
    pub(crate) fn load(settings: EgressSettings) -> Result<Self> {
        let proxy = Url::parse(&settings.proxy).context("invalid egress proxy URL")?;
        ensure!(
            proxy.scheme() == "http"
                && proxy.host().is_some()
                && proxy.username().is_empty()
                && proxy.password().is_none()
                && proxy.path() == "/"
                && proxy.query().is_none()
                && proxy.fragment().is_none(),
            "egress proxy must be an HTTP host and optional port without credentials or a path"
        );
        ensure!(
            settings.signing_key.is_absolute(),
            "egress signing key path must be absolute"
        );
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&settings.signing_key)
            .context("opening the egress signing key")?;
        let metadata = file.metadata().context("checking the egress signing key")?;
        ensure!(
            metadata.is_file() && metadata.permissions().mode() & 0o7777 == 0o600,
            "egress signing key must be a regular file with mode 0600"
        );
        let mut pem = String::new();
        let read = file
            .take(MAX_PRIVATE_KEY_BYTES + 1)
            .read_to_string(&mut pem)
            .context("reading the egress signing key")?;
        ensure!(
            read as u64 <= MAX_PRIVATE_KEY_BYTES,
            "egress signing key exceeds the PEM size limit"
        );
        let key =
            egress_token::signing_key_from_pem(&pem).context("invalid Ed25519 signing key")?;
        let fingerprint = egress_token::fingerprint(&key.verifying_key())
            .context("fingerprinting the egress public key")?;
        let key_path = settings
            .signing_key
            .canonicalize()
            .context("resolving the egress signing key")?;
        let attest = proxy.join("/attest")?;
        Ok(Self {
            proxy,
            attest,
            key,
            key_path,
            fingerprint,
        })
    }

    pub(crate) fn ensure_key_outside(&self, directory: &Path) -> Result<()> {
        ensure!(
            !self.key_path.starts_with(directory),
            "the egress signing key must be outside the job workspace and Docker context"
        );
        Ok(())
    }

    pub(crate) fn attest_url(&self) -> &str {
        self.attest.as_str()
    }

    pub(crate) fn verify_fingerprint(&self, reply: &str) -> Result<()> {
        ensure!(
            reply.trim() == self.fingerprint,
            "worker egress proxy public key does not match the controller"
        );
        Ok(())
    }

    pub(crate) fn issue(
        &self,
        networks: &Networks,
        job: &str,
        attempt: u16,
        timeout: Duration,
    ) -> Result<JobEgress> {
        let expires_at = Self::expires_at(timeout)?;
        let issue = |network| self.issue_for(network, job, attempt, expires_at);
        Ok(JobEgress {
            run: issue(&networks.run)?,
            build: issue(&networks.build)?,
        })
    }

    pub(crate) fn issue_transfer(
        &self,
        network: &Network,
        job: &str,
        attempt: u16,
        timeout: Duration,
    ) -> Result<ProxyAccess> {
        self.issue_for(network, job, attempt, Self::expires_at(timeout)?)?
            .context("storage transfer requires an egress host")
    }

    fn expires_at(timeout: Duration) -> Result<u64> {
        Ok(egress_token::unix_now()
            .context("the system clock reads before the Unix epoch")?
            .checked_add(timeout)
            .and_then(|expiry| expiry.checked_add(TOKEN_GRACE))
            .context("egress credential expiry is out of range")?
            .as_secs())
    }

    fn issue_for(
        &self,
        network: &Network,
        job: &str,
        attempt: u16,
        expires_at: u64,
    ) -> Result<Option<ProxyAccess>> {
        let Network::Allow { hosts } = network else {
            return Ok(None);
        };
        let mut hosts = hosts.clone();
        hosts.sort_unstable();
        hosts.dedup();
        let policy = serde_json::to_vec(&(self.proxy.as_str(), &hosts))?;
        let cache_key = format!(
            "buildpool-egress-{}",
            crate::digest_hex(&Sha256::digest(policy))
        );
        let claims = Claims {
            job: job.to_owned(),
            attempt: u32::from(attempt),
            hosts,
            expires_at,
        };
        let token = egress_token::sign(&claims, &self.key);
        let basic = STANDARD.encode(format!("{PROXY_USER}:{token}"));
        let mut url = self.proxy.clone();
        url.set_username(PROXY_USER)
            .map_err(|_| anyhow::anyhow!("egress proxy URL cannot carry credentials"))?;
        url.set_password(Some(&token))
            .map_err(|_| anyhow::anyhow!("egress proxy URL cannot carry credentials"))?;
        Ok(Some(ProxyAccess {
            url,
            token,
            basic,
            cache_key,
        }))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use ed25519_dalek::pkcs8::EncodePrivateKey;
    use std::{io::Write, os::unix::fs::symlink};

    pub(crate) fn fixture(directory: &Path) -> EgressSettings {
        let signing_key = directory.canonicalize().unwrap().join("egress.pem");
        let key = SigningKey::from_bytes(&[9; 32]);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&signing_key)
            .unwrap()
            .write_all(key.to_pkcs8_pem(Default::default()).unwrap().as_bytes())
            .unwrap();
        EgressSettings {
            signing_key,
            proxy: "http://10.87.0.1:3128".into(),
        }
    }

    fn allow(hosts: &[&str]) -> Network {
        Network::Allow {
            hosts: hosts.iter().copied().map(str::to_owned).collect(),
        }
    }

    #[test]
    fn credentials_are_per_attempt_but_the_policy_key_is_stable() {
        let directory = tempfile::tempdir().unwrap();
        let settings = fixture(directory.path());
        let signer = Egress::load(settings).unwrap();
        let run = allow(&["static.crates.io", "index.crates.io", "index.crates.io"]);
        let build = allow(&["example.com"]);
        let first = signer
            .issue(
                &Networks { run, build },
                "job-7",
                1,
                Duration::from_secs(60),
            )
            .unwrap();
        let second = signer
            .issue(
                &Networks {
                    run: allow(&["index.crates.io", "static.crates.io"]),
                    build: Network::None {},
                },
                "job-7",
                2,
                Duration::from_secs(60),
            )
            .unwrap();
        let run = first.run.as_ref().unwrap();
        let build = first.build.as_ref().unwrap();
        let next = second.run.unwrap();
        assert!(second.build.is_none());
        assert_eq!(run.cache_key, next.cache_key);
        assert_ne!(run.token, next.token);
        assert_ne!(run.cache_key, build.cache_key);
        let now = egress_token::unix_now().unwrap().as_secs();
        let claims = egress_token::verify(&run.token, &signer.key.verifying_key(), now).unwrap();
        assert_eq!(claims.job, "job-7");
        assert_eq!(claims.attempt, 1);
        assert_eq!(claims.hosts, ["index.crates.io", "static.crates.io"]);
        let other = egress_token::verify(&build.token, &signer.key.verifying_key(), now).unwrap();
        assert_eq!(other.hosts, ["example.com"]);
        assert!(!format!("{first:?}").contains(&run.token));
        assert_eq!(
            first.redact(format!("{} {} {}", run.url(), build.token, build.basic)),
            "[redacted] [redacted] [redacted]"
        );
        signer.verify_fingerprint(&signer.fingerprint).unwrap();
        assert!(signer.verify_fingerprint("different-key").is_err());
    }

    #[test]
    fn requires_a_private_regular_key_file() {
        let directory = tempfile::tempdir().unwrap();
        let settings = fixture(directory.path());
        let link = settings.signing_key.with_extension("link");
        symlink(&settings.signing_key, &link).unwrap();
        assert!(
            Egress::load(EgressSettings {
                signing_key: link,
                proxy: settings.proxy.clone()
            })
            .is_err()
        );
        std::fs::set_permissions(
            &settings.signing_key,
            std::fs::Permissions::from_mode(0o640),
        )
        .unwrap();
        assert!(matches!(Egress::load(settings), Err(error) if error.to_string().contains("0600")));
    }
}
