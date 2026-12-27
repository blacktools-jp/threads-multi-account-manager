use aes_gcm::{Aes256Gcm, KeyInit, Nonce, aead::Aead};
use argon2::{Argon2, PasswordHash, PasswordVerifier};
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use rand::{RngCore, rngs::OsRng};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;
const NONCE_LEN: usize = 12;

pub fn encrypt_text(key: &[u8; 32], plaintext: &str) -> Result<String, CryptoError> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| CryptoError::InvalidKey)?;
    let mut nonce_bytes = [0_u8; NONCE_LEN];
    OsRng.fill_bytes(&mut nonce_bytes);
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext.as_bytes())
        .map_err(|_| CryptoError::Encryption)?;
    let mut data = nonce_bytes.to_vec();
    data.extend(ciphertext);
    Ok(STANDARD.encode(data))
}

pub fn decrypt_text(key: &[u8; 32], encoded: &str) -> Result<String, CryptoError> {
    let data = STANDARD
        .decode(encoded)
        .map_err(|_| CryptoError::MalformedCiphertext)?;
    if data.len() <= NONCE_LEN {
        return Err(CryptoError::MalformedCiphertext);
    }
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| CryptoError::InvalidKey)?;
    let plaintext = cipher
        .decrypt(Nonce::from_slice(&data[..NONCE_LEN]), &data[NONCE_LEN..])
        .map_err(|_| CryptoError::AuthenticationFailed)?;
    String::from_utf8(plaintext).map_err(|_| CryptoError::MalformedCiphertext)
}

pub fn self_test(key: &[u8; 32]) -> Result<(), CryptoError> {
    let encrypted = encrypt_text(key, "threads-encryption-self-test")?;
    let decrypted = decrypt_text(key, &encrypted)?;
    if decrypted == "threads-encryption-self-test" {
        Ok(())
    } else {
        Err(CryptoError::AuthenticationFailed)
    }
}

pub fn verify_password(password: &str, encoded_hash: &str) -> bool {
    PasswordHash::new(encoded_hash).ok().is_some_and(|hash| {
        Argon2::default()
            .verify_password(password.as_bytes(), &hash)
            .is_ok()
    })
}

pub fn create_password_hash(password: &str) -> Result<String, CryptoError> {
    use argon2::{PasswordHasher, password_hash::SaltString};
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|_| CryptoError::PasswordHash)
}

#[derive(Debug, Serialize, Deserialize)]
struct SessionClaims {
    subject: String,
    expires_at: i64,
}

pub fn sign_session(subject: &str, expires_at: i64, key: &[u8]) -> Result<String, CryptoError> {
    let payload = serde_json::to_vec(&SessionClaims {
        subject: subject.to_owned(),
        expires_at,
    })
    .map_err(|_| CryptoError::Session)?;
    let payload = STANDARD.encode(payload);
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).map_err(|_| CryptoError::InvalidKey)?;
    mac.update(payload.as_bytes());
    Ok(format!(
        "{payload}.{}",
        STANDARD.encode(mac.finalize().into_bytes())
    ))
}

pub fn verify_session(token: &str, key: &[u8], now: i64) -> Result<String, CryptoError> {
    let (payload, signature) = token.split_once('.').ok_or(CryptoError::Session)?;
    let signature = STANDARD
        .decode(signature)
        .map_err(|_| CryptoError::Session)?;
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).map_err(|_| CryptoError::InvalidKey)?;
    mac.update(payload.as_bytes());
    mac.verify_slice(&signature)
        .map_err(|_| CryptoError::Session)?;
    let payload = STANDARD.decode(payload).map_err(|_| CryptoError::Session)?;
    let claims: SessionClaims =
        serde_json::from_slice(&payload).map_err(|_| CryptoError::Session)?;
    if claims.expires_at <= now {
        return Err(CryptoError::SessionExpired);
    }
    Ok(claims.subject)
}

pub fn new_csrf_token() -> String {
    let mut token = [0_u8; 32];
    OsRng.fill_bytes(&mut token);
    STANDARD.encode(token)
}

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && bool::from(left.ct_eq(right))
}

pub fn verify_csrf(expected: &str, submitted: &str) -> bool {
    constant_time_eq(expected.as_bytes(), submitted.as_bytes())
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CryptoError {
    #[error("invalid encryption key")]
    InvalidKey,
    #[error("encryption failed")]
    Encryption,
    #[error("ciphertext is malformed")]
    MalformedCiphertext,
    #[error("ciphertext authentication failed")]
    AuthenticationFailed,
    #[error("password hash operation failed")]
    PasswordHash,
    #[error("invalid session")]
    Session,
    #[error("session expired")]
    SessionExpired,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypts_round_trip_and_rejects_tampering_without_plaintext_fallback() {
        let key = [5_u8; 32];
        let ciphertext = encrypt_text(&key, "secret-token").expect("encryption succeeds");
        assert_ne!(ciphertext, "secret-token");
        assert_eq!(
            decrypt_text(&key, &ciphertext).expect("decryption succeeds"),
            "secret-token"
        );

        let mut raw = STANDARD.decode(&ciphertext).expect("valid base64");
        raw[NONCE_LEN + 1] ^= 0x40;
        assert_eq!(
            decrypt_text(&key, &STANDARD.encode(raw)),
            Err(CryptoError::AuthenticationFailed)
        );
        assert_eq!(
            decrypt_text(&[6_u8; 32], &ciphertext),
            Err(CryptoError::AuthenticationFailed)
        );
    }

    #[test]
    fn authenticates_sessions_and_rejects_expired_or_changed_tokens() {
        let key = [8_u8; 32];
        let token = sign_session("owner", 100, &key).expect("signing succeeds");
        assert_eq!(
            verify_session(&token, &key, 99).expect("valid session"),
            "owner"
        );
        assert_eq!(
            verify_session(&token, &key, 100),
            Err(CryptoError::SessionExpired)
        );
        assert!(verify_session(&format!("{token}x"), &key, 99).is_err());
    }

    #[test]
    fn csrf_comparison_requires_equal_values_and_lengths() {
        assert!(verify_csrf("same", "same"));
        assert!(!verify_csrf("same", "samex"));
    }
}
