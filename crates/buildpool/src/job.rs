use crate::{Provider, Timing};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub source: PathBuf,
    pub container: ContainerSource,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub exclude: Vec<String>,
    pub caches: BTreeMap<String, PathBuf>,
    pub output: Option<Output>,
    pub fresh: bool,
    pub network: Networks,
}

/// The network each phase of a job may use. Both phases are required, so a
/// client that does not say what its job needs is refused instead of guessed.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Networks {
    /// Applies to the command's execution.
    pub run: Network,
    /// Applies to the `RUN` steps of a Docker context build.
    pub build: Network,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Network {
    // A struct variant, so `deny_unknown_fields` applies to it too.
    None {},
    Allow { hosts: Vec<String> },
}

// Only the engine (the accepting side of a job) checks a network.
#[cfg(feature = "engine")]
const MAX_HOSTS: usize = 32;
#[cfg(feature = "engine")]
const MAX_HOST_BYTES: usize = 2048;
#[cfg(feature = "engine")]
const MAX_HOST_LENGTH: usize = 253;
#[cfg(feature = "engine")]
const MAX_LABEL_LENGTH: usize = 63;

#[cfg(feature = "engine")]
impl Networks {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        self.run.validate()?;
        self.build.validate()
    }
}

#[cfg(feature = "engine")]
impl Network {
    /// The one check of a host list: every host is a lowercase DNS name.
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        let Self::Allow { hosts } = self else {
            return Ok(());
        };
        anyhow::ensure!(
            hosts.len() <= MAX_HOSTS,
            "a network allows at most {MAX_HOSTS} hosts"
        );
        anyhow::ensure!(
            hosts.iter().map(String::len).sum::<usize>() <= MAX_HOST_BYTES,
            "the host names of a network total at most {MAX_HOST_BYTES} bytes"
        );
        anyhow::ensure!(
            !hosts.is_empty(),
            "an allow list needs at least one host; use kind none"
        );
        for host in hosts {
            anyhow::ensure!(
                is_host(host),
                "the network host {host:?} must be a lowercase DNS name (letters, digits, `-` and `.`, no label starting or ending in `-`), not a wildcard or an IP address"
            );
        }
        Ok(())
    }
}

#[cfg(feature = "engine")]
fn is_host(host: &str) -> bool {
    host.len() <= MAX_HOST_LENGTH
        && host
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.'))
        && host
            .split('.')
            .all(|label| {
                (1..=MAX_LABEL_LENGTH).contains(&label.len())
                    && !label.starts_with('-')
                    && !label.ends_with('-')
            })
        // A last label made only of digits is refused (dotted and single-number
        // IPv4 literals), and so is `0x` plus hex digits (hex IPv4 literals).
        && host.rsplit('.').next().is_some_and(|last| {
            !last.bytes().all(|byte| byte.is_ascii_digit())
                && !last
                    .strip_prefix("0x")
                    .is_some_and(|hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
        })
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "kebab-case")]
pub enum ContainerSource {
    Image(String),
    DockerContext(PathBuf),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub path: PathBuf,
    pub destination: PathBuf,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct JobResult {
    pub worker: String,
    pub slot: u16,
    pub exit_code: u8,
    pub stdout: String,
    pub stderr: String,
    pub attempts: u16,
    pub wall_ms: u64,
    pub timing: Timing,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RunOptions {
    pub platform: Option<String>,
    pub provider: Option<Provider>,
    pub wait_for_slot: Duration,
    pub timeout: Duration,
    /// Opts the command into Spot placement and sets the interruption retry limit.
    pub spot_retries: Option<u8>,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            platform: None,
            provider: None,
            wait_for_slot: Duration::from_secs(180),
            timeout: Duration::from_secs(30 * 60),
            spot_retries: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn allow(hosts: &[&str]) -> Network {
        Network::Allow {
            hosts: hosts.iter().map(|host| (*host).to_string()).collect(),
        }
    }

    #[test]
    fn a_job_without_network_is_refused() {
        let job = json!({
            "source": "/work",
            "container": { "kind": "image", "value": "alpine" },
            "argv": ["true"],
            "env": {},
            "exclude": [],
            "caches": {},
            "output": null,
            "fresh": false,
        });
        let error = serde_json::from_value::<Job>(job).unwrap_err().to_string();
        assert!(error.contains("network"), "{error}");
    }

    #[test]
    fn network_none_and_allow_round_trip() {
        let networks = Networks {
            run: Network::None {},
            build: allow(&["index.crates.io", "static.crates.io"]),
        };
        let value = serde_json::to_value(&networks).unwrap();
        assert_eq!(
            value,
            json!({
                "run": { "kind": "none" },
                "build": { "kind": "allow", "hosts": ["index.crates.io", "static.crates.io"] },
            })
        );
        assert_eq!(serde_json::from_value::<Networks>(value).unwrap(), networks);
        assert!(
            serde_json::from_value::<Network>(json!({ "kind": "allow", "hosts": [], "port": 80 }))
                .is_err()
        );
        assert!(serde_json::from_value::<Network>(json!({ "kind": "none", "x": 1 })).is_err());
    }

    #[cfg(feature = "engine")]
    mod validation {
        use super::*;

        #[test]
        fn a_valid_network_pair_passes() {
            Networks {
                run: Network::None {},
                build: allow(&["index.crates.io", "static.crates.io"]),
            }
            .validate()
            .unwrap();
        }

        #[test]
        fn an_empty_allow_list_is_refused() {
            let error = allow(&[]).validate().unwrap_err().to_string();
            assert!(error.contains("at least one host"), "{error}");
        }

        #[test]
        fn a_refused_host_is_named_in_the_error() {
            let error = allow(&["Bad.io"]).validate().unwrap_err().to_string();
            assert!(error.contains("\"Bad.io\""), "{error}");
        }

        #[test]
        fn a_host_with_a_wildcard_port_ip_or_uppercase_is_refused() {
            for host in [
                "*.crates.io",
                "crates.io:443",
                "127.0.0.1",
                "2130706433",
                "0x7f000001",
                "0xa9fea9fe",
                "0x7f.0x0.0x0.0x1",
                "-a.io",
                "a-.io",
                "::1",
                "Crates.io",
                "crates.io.",
                ".crates.io",
                "a..io",
                "",
                "under_score.io",
                "https://crates.io",
            ] {
                assert!(allow(&[host]).validate().is_err(), "{host:?}");
            }
            let long_label = format!("{}.io", "a".repeat(64));
            assert!(allow(&[&long_label]).validate().is_err());
            let long_host = format!("{}.io", vec!["a".repeat(60); 5].join("."));
            assert!(allow(&[&long_host]).validate().is_err());
            allow(&["index.crates.io", "a-b.example.com", "xn--e1afmkfd.io"])
                .validate()
                .unwrap();
        }

        #[test]
        fn more_than_32_hosts_are_refused() {
            let hosts: Vec<String> = (0..33).map(|i| format!("h{i}.io")).collect();
            let refs: Vec<&str> = hosts.iter().map(String::as_str).collect();
            assert!(allow(&refs).validate().is_err());
            assert!(allow(&refs[..32]).validate().is_ok());
        }

        #[test]
        fn hosts_over_2_kib_in_total_are_refused() {
            let hosts: Vec<String> = (0..32)
                .map(|i| format!("{i:02}{}.io", "a".repeat(61)))
                .collect();
            let refs: Vec<&str> = hosts.iter().map(String::as_str).collect();
            assert!(refs.iter().map(|host| host.len()).sum::<usize>() > 2048);
            assert!(allow(&refs).validate().is_err());
            assert!(allow(&refs[..31]).validate().is_ok());
        }
    }
}
