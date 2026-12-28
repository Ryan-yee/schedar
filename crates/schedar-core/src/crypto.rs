//! AES-256-GCM envelope encryption, API key generation, and constant-time comparison helpers.

use std::fmt;

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::error::CoreError;

/// 256-bit master key used to wrap/unwrap per-secret data encryption keys (DEKs).
pub struct MasterKey([u8; 32]);

impl MasterKey {
    /// Wraps raw 32-byte key material.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Generates a cryptographically random 32-byte master key.
    pub fn generate() -> Result<Self, CoreError> {
        let rng = SystemRandom::new();
        let mut bytes = [0u8; 32];
        rng.fill(&mut bytes)
            .map_err(|_| CoreError::Crypto("failed to generate random master key".into()))?;
        Ok(Self(bytes))
    }

    /// Parses a master key encoded as 64-character hex or standard/URL-safe Base64 (32 bytes decoded).
    pub fn parse(raw: &str) -> Result<Self, CoreError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Crypto("master key must not be empty".into()));
        }

        if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            let decoded = hex::decode(trimmed)
                .map_err(|err| CoreError::Crypto(format!("invalid hex master key: {err}")))?;
            return slice_to_key(&decoded);
        }

        if let Ok(decoded) = STANDARD.decode(trimmed) {
            if decoded.len() == 32 {
                return slice_to_key(&decoded);
            }
        }
        if let Ok(decoded) = URL_SAFE_NO_PAD.decode(trimmed) {
            if decoded.len() == 32 {
                return slice_to_key(&decoded);
            }
        }

        Err(CoreError::Crypto(
            "master key must be 32 bytes encoded as 64-char hex or base64".into(),
        ))
    }

    fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MasterKey([REDACTED])")
    }
}

impl Drop for MasterKey {
    fn drop(&mut self) {
        zeroize_bytes(&mut self.0);
    }
}

fn slice_to_key(bytes: &[u8]) -> Result<MasterKey, CoreError> {
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| CoreError::Crypto("master key must decode to exactly 32 bytes".into()))?;
    Ok(MasterKey(arr))
}

fn zeroize_bytes(bytes: &mut [u8]) {
    for byte in bytes {
        // SAFETY: volatile write prevents the compiler from eliding key material erasure.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
}

/// Persisted AES-256-GCM envelope ciphertext fields for a single secret value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvelopeCiphertext {
    pub key_version: i32,
    pub encrypted_dek: Vec<u8>,
    pub dek_nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
    pub data_nonce: Vec<u8>,
}

/// Computes canonical Additional Authenticated Data binding a secret to its namespace and name.
pub fn secret_aad(namespace_id: Uuid, name: &str) -> Vec<u8> {
    format!("{namespace_id}:{name}").into_bytes()
}

fn build_aead_key(raw: &[u8; 32]) -> Result<LessSafeKey, CoreError> {
    let unbound = UnboundKey::new(&AES_256_GCM, raw)
        .map_err(|_| CoreError::Crypto("failed to initialize AES-256-GCM key".into()))?;
    Ok(LessSafeKey::new(unbound))
}

fn random_nonce(rng: &SystemRandom) -> Result<[u8; NONCE_LEN], CoreError> {
    let mut nonce = [0u8; NONCE_LEN];
    rng.fill(&mut nonce)
        .map_err(|_| CoreError::Crypto("failed to generate random nonce".into()))?;
    Ok(nonce)
}

/// Encrypts `plaintext` with a fresh random DEK wrapped under `master_key` using AES-256-GCM.
pub fn encrypt_secret(
    master_key: &MasterKey,
    key_version: i32,
    aad: &[u8],
    plaintext: &[u8],
) -> Result<EnvelopeCiphertext, CoreError> {
    let rng = SystemRandom::new();
    let mut dek = [0u8; 32];
    rng.fill(&mut dek)
        .map_err(|_| CoreError::Crypto("failed to generate random DEK".into()))?;

    let result = (|| {
        let data_nonce = random_nonce(&rng)?;
        let dek_nonce = random_nonce(&rng)?;

        let data_key = build_aead_key(&dek)?;
        let mut ciphertext = plaintext.to_vec();
        data_key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(data_nonce),
                Aad::from(aad),
                &mut ciphertext,
            )
            .map_err(|_| CoreError::Crypto("failed to encrypt secret payload".into()))?;

        let kek = build_aead_key(master_key.as_bytes())?;
        let mut encrypted_dek = dek.to_vec();
        kek.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(dek_nonce),
            Aad::from(aad),
            &mut encrypted_dek,
        )
        .map_err(|_| CoreError::Crypto("failed to wrap DEK".into()))?;

        Ok(EnvelopeCiphertext {
            key_version,
            encrypted_dek,
            dek_nonce: dek_nonce.to_vec(),
            ciphertext,
            data_nonce: data_nonce.to_vec(),
        })
    })();

    zeroize_bytes(&mut dek);
    result
}

/// Unwraps the DEK with `master_key` and decrypts the secret payload while verifying `aad`.
pub fn decrypt_secret(
    master_key: &MasterKey,
    aad: &[u8],
    enc: &EnvelopeCiphertext,
) -> Result<Vec<u8>, CoreError> {
    let dek_nonce: [u8; NONCE_LEN] = enc
        .dek_nonce
        .as_slice()
        .try_into()
        .map_err(|_| CoreError::Crypto("invalid DEK nonce length".into()))?;
    let data_nonce: [u8; NONCE_LEN] = enc
        .data_nonce
        .as_slice()
        .try_into()
        .map_err(|_| CoreError::Crypto("invalid data nonce length".into()))?;

    let kek = build_aead_key(master_key.as_bytes())?;
    let mut dek_buf = enc.encrypted_dek.clone();
    let dek_plain = kek
        .open_in_place(
            Nonce::assume_unique_for_key(dek_nonce),
            Aad::from(aad),
            &mut dek_buf,
        )
        .map_err(|_| CoreError::Crypto("failed to unwrap DEK (wrong key or AAD)".into()))?;

    let mut dek = [0u8; 32];
    if dek_plain.len() != 32 {
        zeroize_bytes(&mut dek_buf);
        return Err(CoreError::Crypto("unwrapped DEK has invalid length".into()));
    }
    dek.copy_from_slice(dek_plain);
    zeroize_bytes(&mut dek_buf);

    let result = (|| {
        let data_key = build_aead_key(&dek)?;
        let mut payload_buf = enc.ciphertext.clone();
        let plaintext = data_key
            .open_in_place(
                Nonce::assume_unique_for_key(data_nonce),
                Aad::from(aad),
                &mut payload_buf,
            )
            .map_err(|_| CoreError::Crypto("failed to decrypt secret payload".into()))?;
        Ok(plaintext.to_vec())
    })();

    zeroize_bytes(&mut dek);
    result
}

/// Generates a new API key returning `(raw_token, key_prefix, sha256_hex_hash)`.
pub fn generate_api_key() -> Result<(String, String, String), CoreError> {
    let rng = SystemRandom::new();
    let mut random = [0u8; 24];
    rng.fill(&mut random)
        .map_err(|_| CoreError::Crypto("failed to generate random API key".into()))?;
    let token = format!("sk_schedar_{}", URL_SAFE_NO_PAD.encode(random));
    let prefix = token.chars().take(16).collect::<String>();
    let hash = hash_token(&token);
    Ok((token, prefix, hash))
}

/// Computes lowercase hex SHA-256 hash of a bearer token or API key.
pub fn hash_token(raw: &str) -> String {
    let digest = Sha256::digest(raw.as_bytes());
    hex::encode(digest)
}

/// Generates a new inbound webhook token returning `(raw_token, token_prefix, sha256_hex_hash)`.
pub fn generate_webhook_token() -> Result<(String, String, String), CoreError> {
    let rng = SystemRandom::new();
    let mut random = [0u8; 24];
    rng.fill(&mut random)
        .map_err(|_| CoreError::Crypto("failed to generate random webhook token".into()))?;
    let token = format!("sch_whk_{}", URL_SAFE_NO_PAD.encode(random));
    let prefix = token.chars().take(16).collect::<String>();
    let hash = hash_token(&token);
    Ok((token, prefix, hash))
}

/// Computes lowercase hex HMAC-SHA256 signature of `payload` under `secret`.
pub fn sign_hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret);
    let tag = ring::hmac::sign(&key, payload);
    hex::encode(tag.as_ref())
}

/// Verifies an HMAC-SHA256 hex signature header (accepts optional `sha256=` prefix)
/// using constant-time comparison.
pub fn verify_hmac_sha256_hex(secret: &[u8], payload: &[u8], signature_header: &str) -> bool {
    let provided = signature_header
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or_else(|| signature_header.trim())
        .to_ascii_lowercase();
    let expected = sign_hmac_sha256_hex(secret, payload);
    constant_time_eq(&expected, &provided)
}

/// Constant-time equality comparison for secrets and bearer tokens.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    bool::from(ab.ct_eq(bb))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn master_key_parse_hex_and_base64_and_debug_redacts() {
        let raw_bytes = [0x42u8; 32];
        let hex_str = hex::encode(raw_bytes);
        let b64_str = STANDARD.encode(raw_bytes);
        let b64url_str = URL_SAFE_NO_PAD.encode(raw_bytes);

        let k1 = MasterKey::parse(&hex_str).unwrap();
        let k2 = MasterKey::parse(&b64_str).unwrap();
        let k3 = MasterKey::parse(&b64url_str).unwrap();
        assert_eq!(k1.as_bytes(), &raw_bytes);
        assert_eq!(k2.as_bytes(), &raw_bytes);
        assert_eq!(k3.as_bytes(), &raw_bytes);
        assert_eq!(format!("{k1:?}"), "MasterKey([REDACTED])");

        assert!(MasterKey::parse("").is_err());
        assert!(MasterKey::parse("deadbeef").is_err());
        assert!(MasterKey::parse(&STANDARD.encode([1u8; 16])).is_err());
    }

    #[test]
    fn envelope_encrypt_decrypt_roundtrip_and_tamper_detection() {
        let key1 = MasterKey::generate().unwrap();
        let key2 = MasterKey::generate().unwrap();
        let ns_id = Uuid::now_v7();
        let aad = secret_aad(ns_id, "DB_PASSWORD");
        let plaintext = b"super-secret-value-123";

        let enc = encrypt_secret(&key1, 1, &aad, plaintext).unwrap();
        assert_eq!(enc.key_version, 1);
        assert_ne!(enc.ciphertext, plaintext);

        let dec = decrypt_secret(&key1, &aad, &enc).unwrap();
        assert_eq!(dec, plaintext);

        // Wrong master key must fail.
        assert!(decrypt_secret(&key2, &aad, &enc).is_err());

        // Wrong AAD must fail.
        let wrong_aad = secret_aad(ns_id, "OTHER_SECRET");
        assert!(decrypt_secret(&key1, &wrong_aad, &enc).is_err());

        // Bit flip in ciphertext must fail.
        let mut tampered = enc.clone();
        tampered.ciphertext[0] ^= 0x01;
        assert!(decrypt_secret(&key1, &aad, &tampered).is_err());

        // Bit flip in encrypted DEK must fail.
        let mut tampered_dek = enc;
        tampered_dek.encrypted_dek[0] ^= 0x01;
        assert!(decrypt_secret(&key1, &aad, &tampered_dek).is_err());
    }

    #[test]
    fn api_key_generation_hashing_and_constant_time_eq() {
        let (token, prefix, hash) = generate_api_key().unwrap();
        assert!(token.starts_with("sk_schedar_"));
        assert_eq!(prefix.len(), 16);
        assert_eq!(hash.len(), 64);
        assert_eq!(hash, hash_token(&token));

        assert!(constant_time_eq(&token, &token));
        assert!(!constant_time_eq(&token, "sk_schedar_other"));
        assert!(!constant_time_eq("abc", "abcd"));
    }

    #[test]
    fn webhook_token_and_hmac_sha256_verification() {
        let (tok, prefix, hash) = generate_webhook_token().unwrap();
        assert!(tok.starts_with("sch_whk_"));
        assert_eq!(prefix.len(), 16);
        assert_eq!(hash, hash_token(&tok));

        let secret = b"webhook-secret-key";
        let payload = br#"{"env":"prod"}"#;
        let sig = sign_hmac_sha256_hex(secret, payload);
        assert!(verify_hmac_sha256_hex(secret, payload, &sig));
        assert!(verify_hmac_sha256_hex(
            secret,
            payload,
            &format!("sha256={sig}")
        ));
        assert!(!verify_hmac_sha256_hex(secret, br#"{"env":"dev"}"#, &sig));
        assert!(!verify_hmac_sha256_hex(b"wrong-secret", payload, &sig));
        assert!(!verify_hmac_sha256_hex(secret, payload, "sha256=deadbeef"));
    }
}
