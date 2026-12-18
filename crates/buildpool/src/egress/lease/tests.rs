use super::*;
use crate::egress::tests::fixture;
use ed25519_dalek::SigningKey;

fn allow(hosts: &[&str]) -> Network {
    Network::Allow {
        hosts: hosts.iter().copied().map(str::to_owned).collect(),
    }
}

fn networks(run: Network, build: Network) -> Networks {
    Networks { run, build }
}

fn signer(directory: &tempfile::TempDir) -> Egress {
    Egress::load(fixture(directory.path())).unwrap()
}

const TIMEOUT: Duration = Duration::from_secs(600);

fn job_request(network: &Networks) -> EgressRequest {
    request(network, TIMEOUT).unwrap().unwrap()
}

fn now() -> u64 {
    egress_token::unix_now().unwrap().as_secs()
}

#[test]
fn tickets_ask_for_egress_only_when_a_phase_allows_hosts() {
    let none = networks(Network::None {}, Network::None {});
    assert!(request(&none, TIMEOUT).unwrap().is_none());
    let build = networks(Network::None {}, allow(&["example.org"]));
    let asked = job_request(&build);
    assert_eq!((asked.network, asked.timeout_ms), (build, 600_000));
    // The controller refuses requests no agent would send.
    let mut empty = job_request(&networks(allow(&["example.org"]), Network::None {}));
    empty.network.run = Network::None {};
    assert!(empty.validate().is_err());
    let mut forever = job_request(&networks(allow(&["example.org"]), Network::None {}));
    forever.timeout_ms = MAX_TIMEOUT_MS + 1;
    assert!(forever.validate().is_err());
    forever.timeout_ms = 0;
    assert!(forever.validate().is_err());
    let wildcard = EgressRequest {
        network: networks(allow(&["*.example.org"]), Network::None {}),
        timeout_ms: 1,
    };
    assert!(wildcard.validate().is_err());
}

#[test]
fn the_controller_signs_exactly_the_ticket_for_that_job_and_its_timeout() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let network = networks(
        allow(&["static.crates.io", "index.crates.io", "index.crates.io"]),
        Network::None {},
    );
    let before = now();
    let grant = signer.grant(&job_request(&network), 42).unwrap();
    assert!(grant.build.is_none());
    assert_eq!(grant.proxy, "http://10.87.0.1:3128/");
    let key = signer.key.verifying_key();
    assert_eq!(STANDARD.decode(&grant.key).unwrap(), key.as_bytes());
    let claims = egress_token::verify(grant.run.as_ref().unwrap(), &key, before).unwrap();
    assert_eq!(claims.job, "42");
    assert_eq!(claims.attempt, 1);
    assert_eq!(claims.hosts, ["index.crates.io", "static.crates.io"]);
    let lifetime = claims.expires_at - before;
    assert!((900..=902).contains(&lifetime), "{lifetime}");
    // Tokens never appear in debug output.
    assert!(!format!("{grant:?}").contains(grant.run.as_ref().unwrap()));
}

#[test]
fn the_agent_accepts_a_grant_for_its_own_job() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let network = networks(allow(&["index.crates.io"]), allow(&["example.org"]));
    let grant = signer.grant(&job_request(&network), 42).unwrap();
    let (egress, attestation) = accept(&grant, &network, "42", 1, TIMEOUT).unwrap();
    let run = egress.run.as_ref().unwrap();
    assert_eq!(&run.token, grant.run.as_ref().unwrap());
    assert!(egress.build.is_some());
    // The same proxy and hosts share the push path's cache key.
    let pushed = signer.issue(&network, "7", 1, TIMEOUT).unwrap();
    assert_eq!(run.cache_key, pushed.run.unwrap().cache_key);
    assert_eq!(attestation.url(), signer.attestation().url());
    attestation
        .verify(&signer.attestation().fingerprint)
        .unwrap();
}

#[test]
fn the_agent_refuses_a_grant_that_does_not_match_its_job() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let grant = signer.grant(&job_request(&network), 42).unwrap();
    let refused = |grant: &EgressGrant, network: &Networks, job: &str, attempt: u16| {
        accept(grant, network, job, attempt, TIMEOUT).is_err()
    };
    // A controller widening the hosts, or signing another phase.
    let wider = networks(
        allow(&["index.crates.io", "evil.example"]),
        Network::None {},
    );
    let widened = signer.grant(&job_request(&wider), 42).unwrap();
    assert!(refused(&widened, &network, "42", 1));
    let both = networks(allow(&["index.crates.io"]), allow(&["index.crates.io"]));
    let extra_phase = signer.grant(&job_request(&both), 42).unwrap();
    assert!(refused(&extra_phase, &network, "42", 1));
    // A grant for another job or attempt.
    assert!(refused(&grant, &network, "43", 1));
    assert!(refused(&grant, &network, "42", 2));
    // A missing token for a phase that allows hosts.
    let mut missing = grant.clone();
    missing.run = None;
    assert!(refused(&missing, &network, "42", 1));
    // Tokens signed by another key than the one the proxy will attest.
    let mut forged = grant.clone();
    forged.key = STANDARD.encode(SigningKey::from_bytes(&[3; 32]).verifying_key().as_bytes());
    assert!(refused(&forged, &network, "42", 1));
    let mut short_key = grant.clone();
    short_key.key = STANDARD.encode([1; 16]);
    assert!(refused(&short_key, &network, "42", 1));
    // A proxy that is not a bare HTTP host.
    let mut proxy = grant.clone();
    proxy.proxy = "http://user:pass@10.87.0.1:3128/".into();
    assert!(refused(&proxy, &network, "42", 1));
    assert!(!refused(&grant, &network, "42", 1));
}

#[test]
fn the_agent_refuses_expired_or_overlong_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let hosts = vec!["index.crates.io".to_owned()];
    let with_expiry = |expires_at| EgressGrant {
        run: Some(signer.sign(&hosts, "42", 1, expires_at)),
        ..signer.grant(&job_request(&network), 42).unwrap()
    };
    let expired = with_expiry(now() - 1);
    assert!(accept(&expired, &network, "42", 1, TIMEOUT).is_err());
    // A lease credential may not outlive the job's own timeout and grace.
    let overlong = with_expiry(now() + 3 * 86_400);
    assert!(accept(&overlong, &network, "42", 1, TIMEOUT).is_err());
    let fitting = with_expiry(now() + TIMEOUT.as_secs());
    assert!(accept(&fitting, &network, "42", 1, TIMEOUT).is_ok());
}
