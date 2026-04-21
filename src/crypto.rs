use aes_gcm::{
    aead::{Aead, AeadCore, KeyInit, Payload},
    Aes256Gcm, Key, Nonce,
};
use rand::{rngs::OsRng, RngCore};
use sha2::{Sha256, Digest};

pub fn hash_key(key: &str) -> Key<Aes256Gcm> {
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    let result = hasher.finalize();
    *Key::<Aes256Gcm>::from_slice(&result)
}

pub fn encrypt_message(key: &str, data: &[u8]) -> Option<Vec<u8>> {
    let key_bytes = hash_key(key);
    let cipher = Aes256Gcm::new(&key_bytes);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng); // 96-bits; unique per message

    let payload = Payload {
        msg: data,
        aad: b"GhostNet",
    };

    match cipher.encrypt(&nonce, payload) {
        Ok(mut ciphertext) => {
            let mut result = nonce.to_vec();
            result.append(&mut ciphertext);
            Some(result)
        }
        Err(_) => None,
    }
}

pub fn decrypt_message(key: &str, encrypted_data: &[u8]) -> Option<Vec<u8>> {
    if encrypted_data.len() < 12 {
        return None;
    }
    let key_bytes = hash_key(key);
    let cipher = Aes256Gcm::new(&key_bytes);
    let nonce = Nonce::from_slice(&encrypted_data[0..12]);

    let payload = Payload {
        msg: &encrypted_data[12..],
        aad: b"GhostNet",
    };

    cipher.decrypt(nonce, payload).ok()
}
