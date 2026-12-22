//! Shared-key HMAC-SHA256 ephemeral tokens (`ferris_ci_v1`) for native GitHub CI pods.
//!
//! Tokens are minted by the leader per CI job attempt and verified in under a
//! microsecond by every HA replica using a shared 32-byte secret key
//! (`FERRIS_CI_TOKEN_KEY_FILE`, with optional zero-downtime key rotation via
//! `FERRIS_CI_TOKEN_KEY_PREVIOUS_FILE`).

use std::path::Path;

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::principal::Role;
use crate::tenant::Tenant;

/// Exact wire prefix identifying a native GitHub CI ephemeral bearer token.
pub const NATIVE_CI_TOKEN_PREFIX: &str = "ferris_ci_v1.";

/// Exact byte length required for HMAC-SHA256 signing keys.
pub const NATIVE_CI_TOKEN_KEY_LEN: usize = 32;

/// Role encoded inside a [`NativeCiTokenClaims`] payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeCiTokenRole {
    Client,
    Developer,
    ReadOnly,
}

impl NativeCiTokenRole {
    /// Converts the wire role to the runtime [`Role`].
    pub const fn into_role(self) -> Role {
        match self {
            Self::Client => Role::Client,
            Self::Developer => Role::Developer,
            Self::ReadOnly => Role::ReadOnly,
        }
    }

    /// Converts a non-worker [`Role`] into its wire representation.
    pub const fn from_role(role: Role) -> Option<Self> {
        match role {
            Role::Client => Some(Self::Client),
            Role::Developer => Some(Self::Developer),
            Role::ReadOnly => Some(Self::ReadOnly),
            Role::Worker => None,
        }
    }
}

/// Signed payload carried by a `ferris_ci_v1` bearer token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCiTokenClaims {
    pub jti: String,
    pub tenant: String,
    pub role: NativeCiTokenRole,
    pub default_branch: bool,
    pub run_id: u64,
    pub attempt: u32,
    pub job_slug: String,
    pub job_name: String,
    pub exp: u64,
}

/// Why loading keys, signing, or verifying a `ferris_ci_v1` token failed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum NativeCiTokenError {
    #[error("invalid native CI token key: {0}")]
    InvalidKey(String),

    #[error("malformed native CI token")]
    Malformed,

    #[error("invalid native CI token signature")]
    InvalidSignature,

    #[error("native CI token expired")]
    Expired,

    #[error("invalid native CI token claims: {0}")]
    InvalidClaims(&'static str),
}

/// Current and optional previous 32-byte HMAC-SHA256 keys shared by HA replicas.
#[derive(Clone)]
pub struct NativeCiTokenKeys {
    current: [u8; NATIVE_CI_TOKEN_KEY_LEN],
    previous: Option<[u8; NATIVE_CI_TOKEN_KEY_LEN]>,
}

impl std::fmt::Debug for NativeCiTokenKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeCiTokenKeys")
            .field("current", &"[REDACTED]")
            .field("has_previous", &self.previous.is_some())
            .finish()
    }
}

impl NativeCiTokenKeys {
    /// Constructs a key set from raw 32-byte keys.
    pub fn new(
        current: [u8; NATIVE_CI_TOKEN_KEY_LEN],
        previous: Option<[u8; NATIVE_CI_TOKEN_KEY_LEN]>,
    ) -> Self {
        Self { current, previous }
    }

    /// Loads `current` and optional `previous` keys from files on disk.
    ///
    /// Each file may contain raw 32 bytes, 64 ASCII hex characters (with
    /// optional surrounding whitespace), or base64 encoding 32 bytes.
    pub fn from_files(
        current_path: &Path,
        previous_path: Option<&Path>,
    ) -> Result<Self, NativeCiTokenError> {
        let current = read_key_file(current_path)?;
        let previous = previous_path.map(read_key_file).transpose()?;
        Ok(Self { current, previous })
    }

    /// Parses one key file's bytes into a 32-byte key.
    pub fn parse_key_bytes(
        raw: &[u8],
    ) -> Result<[u8; NATIVE_CI_TOKEN_KEY_LEN], NativeCiTokenError> {
        if raw.len() == NATIVE_CI_TOKEN_KEY_LEN {
            let mut key = [0u8; NATIVE_CI_TOKEN_KEY_LEN];
            key.copy_from_slice(raw);
            return Ok(key);
        }
        let text = std::str::from_utf8(raw)
            .map_err(|_| {
                NativeCiTokenError::InvalidKey(
                    "key must be 32 raw bytes, 64-char hex, or base64 of 32 bytes".into(),
                )
            })?
            .trim();
        if text.len() == NATIVE_CI_TOKEN_KEY_LEN * 2 {
            if let Ok(decoded) = hex::decode(text) {
                if let Ok(key) = <[u8; NATIVE_CI_TOKEN_KEY_LEN]>::try_from(decoded.as_slice()) {
                    return Ok(key);
                }
            }
        }
        for engine in [
            base64::engine::general_purpose::STANDARD,
            base64::engine::general_purpose::STANDARD_NO_PAD,
            base64::engine::general_purpose::URL_SAFE,
            base64::engine::general_purpose::URL_SAFE_NO_PAD,
        ] {
            if let Ok(decoded) = engine.decode(text) {
                if let Ok(key) = <[u8; NATIVE_CI_TOKEN_KEY_LEN]>::try_from(decoded.as_slice()) {
                    return Ok(key);
                }
            }
        }
        Err(NativeCiTokenError::InvalidKey(
            "key must decode to exactly 32 bytes".into(),
        ))
    }

    /// Signs `claims` with the current HMAC-SHA256 key, returning a
    /// `ferris_ci_v1.<payload>.<mac>` token.
    pub fn sign(&self, claims: &NativeCiTokenClaims) -> Result<String, NativeCiTokenError> {
        validate_claims(claims)?;
        let payload_json = serde_json::to_vec(claims)
            .map_err(|_| NativeCiTokenError::InvalidClaims("serialization failed"))?;
        let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&payload_json);
        let signing_input = format!("{NATIVE_CI_TOKEN_PREFIX}{payload_b64}");
        let mac = hmac_sha256(&self.current, signing_input.as_bytes());
        let mac_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac);
        Ok(format!("{signing_input}.{mac_b64}"))
    }

    /// Verifies `token`'s signature against `current` (or `previous` during
    /// key rotation), validates claim invariants, and checks `exp > now_unix`.
    pub fn verify(
        &self,
        token: &str,
        now_unix: u64,
    ) -> Result<NativeCiTokenClaims, NativeCiTokenError> {
        let rest = token
            .strip_prefix(NATIVE_CI_TOKEN_PREFIX)
            .ok_or(NativeCiTokenError::Malformed)?;
        let (payload_b64, mac_b64) = rest.split_once('.').ok_or(NativeCiTokenError::Malformed)?;
        if payload_b64.is_empty() || mac_b64.is_empty() || mac_b64.contains('.') {
            return Err(NativeCiTokenError::Malformed);
        }
        let presented_mac = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(mac_b64)
            .map_err(|_| NativeCiTokenError::Malformed)?;
        let presented_mac: [u8; 32] = presented_mac
            .try_into()
            .map_err(|_| NativeCiTokenError::Malformed)?;
        let signing_input = &token[..NATIVE_CI_TOKEN_PREFIX.len() + payload_b64.len()];
        let matches_current = constant_time_eq(
            &hmac_sha256(&self.current, signing_input.as_bytes()),
            &presented_mac,
        );
        let matches_previous = self.previous.is_some_and(|prev| {
            constant_time_eq(
                &hmac_sha256(&prev, signing_input.as_bytes()),
                &presented_mac,
            )
        });
        if !matches_current && !matches_previous {
            return Err(NativeCiTokenError::InvalidSignature);
        }
        let payload_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload_b64)
            .map_err(|_| NativeCiTokenError::Malformed)?;
        let claims: NativeCiTokenClaims =
            serde_json::from_slice(&payload_bytes).map_err(|_| NativeCiTokenError::Malformed)?;
        validate_claims(&claims)?;
        if claims.exp <= now_unix {
            return Err(NativeCiTokenError::Expired);
        }
        Ok(claims)
    }
}

fn read_key_file(path: &Path) -> Result<[u8; NATIVE_CI_TOKEN_KEY_LEN], NativeCiTokenError> {
    let raw = std::fs::read(path)
        .map_err(|e| NativeCiTokenError::InvalidKey(format!("reading {}: {e}", path.display())))?;
    NativeCiTokenKeys::parse_key_bytes(&raw)
}

/// Whether `jti` is a valid non-empty ASCII token identifier safe for use as
/// an ObjectStore filename (`[A-Za-z0-9_-]{1,128}`).
pub fn is_valid_jti(jti: &str) -> bool {
    !jti.is_empty()
        && jti.len() <= 128
        && jti
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn validate_claims(claims: &NativeCiTokenClaims) -> Result<(), NativeCiTokenError> {
    if !is_valid_jti(&claims.jti) {
        return Err(NativeCiTokenError::InvalidClaims("jti"));
    }
    let Some(tenant) = Tenant::parse(&claims.tenant) else {
        return Err(NativeCiTokenError::InvalidClaims("tenant"));
    };
    if tenant.is_shared() {
        return Err(NativeCiTokenError::InvalidClaims("shared tenant forbidden"));
    }
    if claims.run_id == 0 {
        return Err(NativeCiTokenError::InvalidClaims("run_id"));
    }
    if claims.attempt == 0 {
        return Err(NativeCiTokenError::InvalidClaims("attempt"));
    }
    if claims.job_slug.is_empty()
        || claims.job_slug.len() > 64
        || !claims.job_slug.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
    {
        return Err(NativeCiTokenError::InvalidClaims("job_slug"));
    }
    if claims.job_name.is_empty()
        || claims.job_name.len() > 200
        || claims.job_name.chars().any(char::is_control)
    {
        return Err(NativeCiTokenError::InvalidClaims("job_name"));
    }
    if claims.exp == 0 {
        return Err(NativeCiTokenError::InvalidClaims("exp"));
    }
    Ok(())
}

fn hmac_sha256(secret: &[u8], body: &[u8]) -> [u8; 32] {
    let mut key_block = [0u8; 64];
    if secret.len() > 64 {
        let digest = Sha256::digest(secret);
        key_block[..32].copy_from_slice(&digest);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }
    let mut inner = Sha256::new();
    let mut ipad = [0x36u8; 64];
    for (dst, src) in ipad.iter_mut().zip(key_block.iter()) {
        *dst ^= *src;
    }
    inner.update(ipad);
    inner.update(body);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    let mut opad = [0x5cu8; 64];
    for (dst, src) in opad.iter_mut().zip(key_block.iter()) {
        *dst ^= *src;
    }
    outer.update(opad);
    outer.update(inner_digest);
    outer.finalize().into()
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_claims(exp: u64) -> NativeCiTokenClaims {
        NativeCiTokenClaims {
            jti: "job-jti-01".into(),
            tenant: "gh-rules-vite".into(),
            role: NativeCiTokenRole::Developer,
            default_branch: false,
            run_id: 1_000_000_000_000_123,
            attempt: 1,
            job_slug: "test-bazel-9".into(),
            job_name: "test (bazel 9)".into(),
            exp,
        }
    }

    #[test]
    fn sign_and_verify_round_trip_and_key_rotation() {
        let key_a = [0x11u8; 32];
        let key_b = [0x22u8; 32];
        let keys_a = NativeCiTokenKeys::new(key_a, None);
        let claims = sample_claims(2_000_000_000);
        let token = keys_a.sign(&claims).unwrap();
        assert!(token.starts_with(NATIVE_CI_TOKEN_PREFIX));

        assert_eq!(keys_a.verify(&token, 1_999_999_000).unwrap(), claims);

        let rotated = NativeCiTokenKeys::new(key_b, Some(key_a));
        assert_eq!(rotated.verify(&token, 1_999_999_000).unwrap(), claims);

        let keys_b_only = NativeCiTokenKeys::new(key_b, None);
        assert_eq!(
            keys_b_only.verify(&token, 1_999_999_000),
            Err(NativeCiTokenError::InvalidSignature)
        );
    }

    #[test]
    fn rejects_expired_tampered_and_invalid_key_files() {
        let keys = NativeCiTokenKeys::new([0x33u8; 32], None);
        let token = keys.sign(&sample_claims(1000)).unwrap();

        assert_eq!(keys.verify(&token, 1000), Err(NativeCiTokenError::Expired));
        assert_eq!(keys.verify(&token, 1001), Err(NativeCiTokenError::Expired));

        let mut tampered = token.clone();
        let last = tampered.pop().unwrap();
        tampered.push(if last == 'A' { 'B' } else { 'A' });
        assert_eq!(
            keys.verify(&tampered, 500),
            Err(NativeCiTokenError::InvalidSignature)
        );

        let hex_key = hex::encode([0x44u8; 32]);
        assert_eq!(
            NativeCiTokenKeys::parse_key_bytes(format!("  {hex_key}\n").as_bytes()).unwrap(),
            [0x44u8; 32]
        );
        let b64_key = base64::engine::general_purpose::STANDARD.encode([0x55u8; 32]);
        assert_eq!(
            NativeCiTokenKeys::parse_key_bytes(b64_key.as_bytes()).unwrap(),
            [0x55u8; 32]
        );
        assert!(NativeCiTokenKeys::parse_key_bytes(b"too-short").is_err());
    }
}
