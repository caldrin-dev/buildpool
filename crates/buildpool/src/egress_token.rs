//! Egress tokens: the claims a job's proxy credential carries, the one signer and the one verifier.
//!
//! A token is `<base64url(claims JSON)>.<base64url(Ed25519 signature)>` without padding. Both
//! alphabets are URL-safe, so a token sits unescaped in the password of a proxy URL. The signature
//! covers the claims bytes exactly as they appear in the token.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::pkcs8::{DecodePrivateKey, DecodePublicKey, EncodePublicKey};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// What a token allows: one job attempt may open tunnels to `hosts` until `expires_at`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claims {
    pub job: String,
    pub attempt: u32,
    pub hosts: Vec<String>,
    /// Seconds since the Unix epoch. The token is refused at this second and after it.
    pub expires_at: u64,
    /// The EC2 instance ID of the only worker whose proxy may honour the token. Without it, any
    /// proxy that trusts the key does. [`verify`] does not check it, and a proxy or agent older
    /// than the claim ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
}

impl Claims {
    /// Whether `host` is one of the token's hosts. A byte comparison: hosts are validated, lowercase
    /// DNS names when the token is made, so no normalisation happens here.
    #[must_use]
    pub fn allows(&self, host: &str) -> bool {
        self.hosts.iter().any(|allowed| allowed == host)
    }
}

/// Why a token was refused. The text never carries the token or any part of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenError {
    Malformed,
    BadSignature,
    Expired,
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Malformed => "token is malformed",
            Self::BadSignature => "token signature does not verify",
            Self::Expired => "token has expired",
        })
    }
}

impl std::error::Error for TokenError {}

/// Signs `claims` into a token. The only encoder.
///
/// # Panics
///
/// Never in practice: `Claims` always serialises to JSON.
#[must_use]
pub fn sign(claims: &Claims, key: &SigningKey) -> String {
    let payload = serde_json::to_vec(claims).expect("Claims serialises to JSON");
    let signature = key.sign(&payload);
    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(&payload),
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    )
}

/// Checks the signature and the expiry of `token` at `now` (seconds since the epoch).
///
/// # Errors
///
/// [`TokenError`] when the token is malformed, its signature does not verify, or it has expired.
pub fn verify(token: &str, key: &VerifyingKey, now: u64) -> Result<Claims, TokenError> {
    let (payload, signature) = token.split_once('.').ok_or(TokenError::Malformed)?;
    let payload = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| TokenError::Malformed)?;
    let signature = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| TokenError::Malformed)?;
    let signature = Signature::from_slice(&signature).map_err(|_| TokenError::Malformed)?;
    key.verify_strict(&payload, &signature)
        .map_err(|_| TokenError::BadSignature)?;
    let claims: Claims = serde_json::from_slice(&payload).map_err(|_| TokenError::Malformed)?;
    if now >= claims.expires_at {
        return Err(TokenError::Expired);
    }
    Ok(claims)
}

/// The lowercase hex SHA-256 of the public key's SPKI DER: what `GET /attest` answers.
/// `openssl pkey -pubin -in pub.pem -outform DER | sha256sum` reproduces it from the PEM.
///
/// # Errors
///
/// The SPKI error when the key does not encode to DER, which an Ed25519 public key always does.
pub fn fingerprint(key: &VerifyingKey) -> Result<String, ed25519_dalek::pkcs8::spki::Error> {
    let der = key.to_public_key_der()?;
    Ok(crate::digest_hex(&Sha256::digest(der.as_bytes())))
}

/// The time since the Unix epoch, or `None` when the clock reads before it. Callers fail closed:
/// there is no fallback value, because a wrong "now" would make every token look unexpired.
#[must_use]
pub fn unix_now() -> Option<Duration> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok()
}

/// Reads an Ed25519 PKCS#8 PEM private key.
///
/// # Errors
///
/// The PKCS#8 error, which names the problem and never the key.
pub fn signing_key_from_pem(pem: &str) -> ed25519_dalek::pkcs8::Result<SigningKey> {
    SigningKey::from_pkcs8_pem(pem)
}

/// Reads an Ed25519 public key in PEM (`openssl pkey -pubout`).
///
/// # Errors
///
/// The PKCS#8 error, which names the problem and never the key.
pub fn verifying_key_from_pem(
    pem: &str,
) -> Result<VerifyingKey, ed25519_dalek::pkcs8::spki::Error> {
    VerifyingKey::from_public_key_pem(pem)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> SigningKey {
        SigningKey::from_bytes(&[7; 32])
    }

    fn claims() -> Claims {
        Claims {
            job: "job-1".into(),
            attempt: 2,
            hosts: vec!["index.crates.io".into(), "static.crates.io".into()],
            expires_at: 1_000,
            worker: None,
        }
    }

    #[test]
    fn a_bound_token_carries_its_worker_and_still_reads_as_an_older_release_does() {
        /// The claims of releases without `worker`.
        #[derive(Deserialize)]
        struct OldClaims {
            job: String,
            expires_at: u64,
        }
        let key = test_key();
        let bound = Claims {
            worker: Some("i-0123456789abcdef0".into()),
            ..claims()
        };
        let token = sign(&bound, &key);
        assert_eq!(verify(&token, &key.verifying_key(), 999), Ok(bound));
        let payload = URL_SAFE_NO_PAD
            .decode(token.split_once('.').unwrap().0)
            .unwrap();
        let old: OldClaims = serde_json::from_slice(&payload).unwrap();
        assert_eq!((old.job.as_str(), old.expires_at), ("job-1", 1_000));
    }

    #[test]
    fn a_signed_token_verifies_and_round_trips_its_claims() {
        let key = test_key();
        let token = sign(&claims(), &key);
        // Fix the wire form so a newer controller still works with a deployed proxy.
        assert_eq!(
            token,
            concat!(
                "eyJqb2IiOiJqb2ItMSIsImF0dGVtcHQiOjIsImhvc3RzIjpbImluZGV4LmNyYXRlcy5pbyIs",
                "InN0YXRpYy5jcmF0ZXMuaW8iXSwiZXhwaXJlc19hdCI6MTAwMH0.",
                "pkfYYc0jwfDnkm--bfbszWGAvlUE68FX4aStD2EEdIGwwqXIJ-HsEG6jr4ctRrgP5pJPCJ1_Q_80qOVpqYCWCA",
            )
        );
        let verified = verify(&token, &key.verifying_key(), 999).expect("verifies");
        assert_eq!(verified, claims());
        assert!(verified.allows("index.crates.io"));
        assert!(!verified.allows("example.com"));
    }
}
