use super::*;
use crate::egress::{TOKEN_GRACE, tests::fixture};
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

/// What an agent configured for this controller pins.
fn pinned(signer: &Egress) -> Pinned {
    let pinned = crate::egress::tests::pinned();
    assert_eq!(pinned.key, signer.key.verifying_key());
    pinned
}

const TIMEOUT: Duration = Duration::from_secs(600);

fn job_request(network: &Networks) -> EgressRequest {
    request(network, TIMEOUT).unwrap().unwrap()
}

fn now() -> u64 {
    super::now().unwrap().as_secs()
}

const WORKER: &str = "ec2-i-0123456789abcdef0";
const INSTANCE: &str = "i-0123456789abcdef0";

/// A grant for job 42, claimed just now.
fn grant_now(signer: &Egress, request: &EgressRequest) -> EgressGrant {
    signer
        .grant(request, 42, WORKER, super::now().unwrap())
        .unwrap()
}

#[test]
fn a_grant_is_bound_to_its_worker_and_expires_by_its_claim() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let network = networks(allow(&["index.crates.io"]), allow(&["example.org"]));
    let request = job_request(&network);
    let claims = |claimed: Duration| {
        let grant = signer.grant(&request, 42, WORKER, claimed).unwrap();
        [grant.run, grant.build].map(|token| {
            egress_token::verify(&token.unwrap(), &signer.key.verifying_key(), 0).unwrap()
        })
    };
    let lifetime = (TIMEOUT + LEASED_SETUP + TOKEN_GRACE).as_secs();
    let claimed = now() - 500;
    for claims in claims(Duration::from_secs(claimed)) {
        assert_eq!(claims.worker.as_deref(), Some("i-0123456789abcdef0"));
        assert_eq!(claims.expires_at, claimed + lifetime);
    }
    // The clock was set back since the claim.
    let before = now();
    for claims in claims(Duration::from_secs(before + 3600)) {
        assert!((before + lifetime..=now() + lifetime).contains(&claims.expires_at));
    }
    for worker in ["i-0123456789abcdef0", "ec2-engine", "engine"] {
        assert!(signer.grant(&request, 42, worker, Duration::ZERO).is_err());
    }
}

#[test]
fn the_agent_accepts_only_a_token_for_its_leased_worker_or_for_none() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let grant = grant_now(&signer, &job_request(&network));
    let other = "i-0123456789abcdef1";
    let accepted = |grant: &EgressGrant, instance: &str| {
        accept(grant, Some(&pinned), instance, &network, "42", 1, TIMEOUT)
    };
    accepted(&grant, INSTANCE).unwrap();
    assert_eq!(
        accepted(&grant, other).unwrap_err().to_string(),
        "egress authorization is for another worker than the one this job leased"
    );
    // Only the build token names another worker.
    let both = networks(allow(&["index.crates.io"]), allow(&["index.crates.io"]));
    let mut mixed = grant_now(&signer, &job_request(&both));
    let elsewhere = signer
        .grant(
            &job_request(&both),
            42,
            &format!("ec2-{other}"),
            super::now().unwrap(),
        )
        .unwrap();
    mixed.build = elsewhere.build;
    assert!(accept(&mixed, Some(&pinned), INSTANCE, &both, "42", 1, TIMEOUT).is_err());
    // An older controller names no worker.
    let expires_at = now() + (TIMEOUT + TOKEN_GRACE).as_secs() + 60;
    let hosts = vec!["index.crates.io".to_owned()];
    let unbound = EgressGrant {
        run: Some(signer.sign(&hosts, "42", 1, expires_at, None)),
        ..grant
    };
    accepted(&unbound, other).unwrap();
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
    let grant = grant_now(&signer, &job_request(&network));
    assert!(grant.build.is_none());
    assert_eq!(grant.proxy, "http://10.87.0.1:3128/");
    let key = signer.key.verifying_key();
    assert_eq!(STANDARD.decode(&grant.key).unwrap(), key.as_bytes());
    let claims = egress_token::verify(grant.run.as_ref().unwrap(), &key, before).unwrap();
    assert_eq!(claims.job, "42");
    assert_eq!(claims.attempt, 1);
    assert_eq!(claims.hosts, ["index.crates.io", "static.crates.io"]);
    // Signed at claim time: the timeout, the leased setup budget and the
    // grace, so setup never eats into the job's own timeout.
    let lifetime = claims.expires_at - before;
    let expected = (TIMEOUT + LEASED_SETUP + TOKEN_GRACE).as_secs();
    assert!((expected..=expected + 2).contains(&lifetime), "{lifetime}");
    // A grant used at the end of the setup budget still covers the timeout.
    assert!(claims.expires_at >= before + (LEASED_SETUP + TIMEOUT).as_secs());
    // Tokens never appear in debug output.
    assert!(!format!("{grant:?}").contains(grant.run.as_ref().unwrap()));
}

#[test]
fn the_agent_accepts_a_grant_for_its_own_job() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), allow(&["example.org"]));
    let grant = grant_now(&signer, &job_request(&network));
    let (egress, attestation) =
        accept(&grant, Some(&pinned), INSTANCE, &network, "42", 1, TIMEOUT).unwrap();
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
fn unsorted_and_duplicate_job_hosts_match_their_canonical_grant() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let job = networks(
        allow(&["static.crates.io", "index.crates.io", "static.crates.io"]),
        Network::None {},
    );
    let sorted = networks(
        allow(&["index.crates.io", "static.crates.io"]),
        Network::None {},
    );
    for asked in [&job, &sorted] {
        let grant = grant_now(&signer, &job_request(asked));
        let (egress, _) = accept(&grant, Some(&pinned), INSTANCE, &job, "42", 1, TIMEOUT).unwrap();
        assert!(egress.run.is_some());
    }
}

#[test]
fn timeouts_at_both_bounds_are_signed_and_accepted() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    for timeout in [
        Duration::from_millis(1),
        Duration::from_millis(MAX_TIMEOUT_MS),
    ] {
        let asked = request(&network, timeout).unwrap().unwrap();
        asked.validate().unwrap();
        let grant = grant_now(&signer, &asked);
        accept(&grant, Some(&pinned), INSTANCE, &network, "42", 1, timeout).unwrap();
    }
}

#[test]
fn the_agent_refuses_a_grant_that_does_not_match_its_job() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let grant = grant_now(&signer, &job_request(&network));
    let refused = |grant: &EgressGrant, network: &Networks, job: &str, attempt: u16| {
        accept(
            grant,
            Some(&pinned),
            INSTANCE,
            network,
            job,
            attempt,
            TIMEOUT,
        )
        .is_err()
    };
    // A controller widening the hosts, or signing another phase.
    let wider = networks(
        allow(&["index.crates.io", "evil.example"]),
        Network::None {},
    );
    let widened = grant_now(&signer, &job_request(&wider));
    assert!(refused(&widened, &network, "42", 1));
    let both = networks(allow(&["index.crates.io"]), allow(&["index.crates.io"]));
    let extra_phase = grant_now(&signer, &job_request(&both));
    assert!(refused(&extra_phase, &network, "42", 1));
    // A grant for another job or attempt.
    assert!(refused(&grant, &network, "43", 1));
    assert!(refused(&grant, &network, "42", 2));
    // A missing token for a phase that allows hosts.
    let mut missing = grant.clone();
    missing.run = None;
    assert!(refused(&missing, &network, "42", 1));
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
fn the_agent_trusts_only_its_pinned_key_and_proxy() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let grant = grant_now(&signer, &job_request(&network));
    let error = |grant: &EgressGrant, pinned: Option<&Pinned>| {
        format!(
            "{:#}",
            accept(grant, pinned, INSTANCE, &network, "42", 1, TIMEOUT).unwrap_err()
        )
    };
    // A controller substituting its own key and tokens signed with it.
    let other = SigningKey::from_bytes(&[3; 32]);
    let hosts = vec!["index.crates.io".to_owned()];
    let expires_at = now() + TIMEOUT.as_secs() + 60;
    let substituted = EgressGrant {
        key: STANDARD.encode(other.verifying_key().as_bytes()),
        run: Some(egress_token::sign(
            &egress_token::Claims {
                job: "42".into(),
                attempt: 1,
                hosts: hosts.clone(),
                expires_at,
                worker: None,
            },
            &other,
        )),
        ..grant.clone()
    };
    assert!(error(&substituted, Some(&pinned)).contains("public_key this agent trusts"));
    // The pinned key named, but tokens signed by another key.
    let forged = EgressGrant {
        key: grant.key.clone(),
        ..substituted
    };
    assert!(error(&forged, Some(&pinned)).contains("refusing"));
    // A proxy on another host or port, or with another scheme.
    for proxy in [
        "http://10.87.0.2:3128/",
        "http://buildpool-i-0123456789abcdef0.example.ts.net:3128/",
        "http://10.87.0.1:8080/",
        "https://10.87.0.1:3128/",
    ] {
        let redirected = EgressGrant {
            proxy: proxy.into(),
            ..grant.clone()
        };
        assert!(
            accept(
                &redirected,
                Some(&pinned),
                INSTANCE,
                &network,
                "42",
                1,
                TIMEOUT
            )
            .is_err(),
            "{proxy}"
        );
    }
    // An agent without a pinned key refuses every grant.
    assert!(error(&grant, None).contains("[leased_egress] public_key"));
    assert!(
        Pinned::load(&LeasedEgressSettings {
            public_key: "not base64".into(),
            proxy: "http://10.87.0.1:3128".into(),
        })
        .is_err()
    );
}

#[test]
fn the_agent_refuses_expired_short_or_overlong_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let signer = signer(&directory);
    let pinned = pinned(&signer);
    let network = networks(allow(&["index.crates.io"]), Network::None {});
    let hosts = vec!["index.crates.io".to_owned()];
    let with_expiry = |expires_at| EgressGrant {
        run: Some(signer.sign(&hosts, "42", 1, expires_at, None)),
        ..grant_now(&signer, &job_request(&network))
    };
    let accepted = |expires_at| {
        accept(
            &with_expiry(expires_at),
            Some(&pinned),
            INSTANCE,
            &network,
            "42",
            1,
            TIMEOUT,
        )
        .is_ok()
    };
    assert!(!accepted(now() - 1));
    // Credentials that would lapse before the job's timeout, or during the
    // grace after it, which setup may not use.
    let shortest = (TIMEOUT + TOKEN_GRACE).as_secs();
    assert!(!accepted(now() + TIMEOUT.as_secs() - 30));
    assert!(!accepted(now() + TIMEOUT.as_secs() + 30));
    assert!(!accepted(now() + shortest - 1));
    assert!(accepted(now() + shortest + 60));
    // A lease credential may not outlive what a claim made now could sign.
    assert!(!accepted(now() + 3 * 86_400));
    let longest = (TIMEOUT + LEASED_SETUP + TOKEN_GRACE + CLOCK_SKEW).as_secs();
    assert!(!accepted(now() + longest + 5));
    assert!(accepted(now() + longest - 5));
}
