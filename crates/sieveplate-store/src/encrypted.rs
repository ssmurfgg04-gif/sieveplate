//! Per-object at-rest encryption primitives.
//!
//! This is an opt-in envelope format, not an ambient setting: callers supply
//! a 32-byte key and are responsible for key storage, rotation and backup.

use chacha20poly1305::{
    aead::{Aead, KeyInit},
    XChaCha20Poly1305, XNonce,
};
use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

use crate::error::StoreError;

pub const ENCRYPTED_OBJECT_VERSION: u8 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EncryptedEnvelope {
    pub version: u8,
    pub nonce: [u8; 24],
    pub ciphertext: Vec<u8>,
}

#[derive(Clone)]
pub struct AtRestKey([u8; 32]);

impl Drop for AtRestKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl AtRestKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn generate() -> Result<Self, StoreError> {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        Ok(Self(bytes))
    }

    pub fn encrypt(&self, plaintext: &[u8], aad: &[u8]) -> Result<EncryptedEnvelope, StoreError> {
        let mut nonce_bytes = [0u8; 24];
        getrandom::fill(&mut nonce_bytes)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        let cipher = XChaCha20Poly1305::new((&self.0).into());
        let ciphertext = cipher
            .encrypt(
                &XNonce::try_from(nonce_bytes.as_slice()).unwrap(),
                chacha20poly1305::aead::Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| StoreError::Datalog("at-rest encryption failed".into()))?;
        Ok(EncryptedEnvelope {
            version: ENCRYPTED_OBJECT_VERSION,
            nonce: nonce_bytes,
            ciphertext,
        })
    }

    pub fn decrypt(&self, envelope: &EncryptedEnvelope, aad: &[u8]) -> Result<Vec<u8>, StoreError> {
        if envelope.version != ENCRYPTED_OBJECT_VERSION {
            return Err(StoreError::Datalog(format!(
                "unsupported encrypted object version {}",
                envelope.version
            )));
        }
        let cipher = XChaCha20Poly1305::new((&self.0).into());
        cipher
            .decrypt(
                &XNonce::try_from(envelope.nonce.as_slice()).unwrap(),
                chacha20poly1305::aead::Payload {
                    msg: &envelope.ciphertext,
                    aad,
                },
            )
            .map_err(|_| StoreError::Datalog("at-rest decryption/authentication failed".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encrypted_round_trip_and_tamper_detection() {
        let key = AtRestKey::generate().unwrap();
        let envelope = key.encrypt(b"sensitive state", b"cell:one").unwrap();
        assert_eq!(
            key.decrypt(&envelope, b"cell:one").unwrap(),
            b"sensitive state"
        );
        assert!(key.decrypt(&envelope, b"cell:two").is_err());
        let mut tampered = envelope;
        tampered.ciphertext[0] ^= 1;
        assert!(key.decrypt(&tampered, b"cell:one").is_err());
    }
}
