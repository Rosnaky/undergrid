use chacha20poly1305::{
    KeyInit, XChaCha20Poly1305, XNonce,
    aead::{Aead, Generate, Payload},
};
use sha2::{Digest, Sha256};

use crate::auth::Token;

const NONCE_LENGTH: usize = 24;

fn cipher(token: &Token) -> XChaCha20Poly1305 {
    let key = Sha256::new()
        .chain_update(b"undergrid app bundle")
        .chain_update(token.as_bytes())
        .finalize();
    XChaCha20Poly1305::new(&key)
}

/// Encrypt the files of an app, so that nodes can store them
pub fn seal(token: &Token, app_id: &str, data: &[u8]) -> Result<Vec<u8>, String> {
    let nonce = XNonce::generate();
    let payload = Payload {
        msg: data,
        aad: app_id.as_bytes(),
    };
    let sealed = cipher(token)
        .encrypt(&nonce, payload)
        .map_err(|_| "Could not encrypt the app".to_string())?;
    Ok([nonce.as_slice(), &sealed].concat())
}

/// Differs for each deployment, even of the same files
pub fn deployment(sealed: &[u8]) -> String {
    let nonce = sealed.iter().take(NONCE_LENGTH);
    nonce.map(|b| format!("{:02x}", b)).collect()
}

pub fn open(token: &Token, app_id: &str, sealed: &[u8]) -> Result<Vec<u8>, String> {
    let error = || "Could not decrypt the app, was the cluster token changed?".to_string();
    let (nonce, msg) = sealed.split_at_checked(NONCE_LENGTH).ok_or_else(error)?;
    let nonce = XNonce::try_from(nonce).map_err(|_| error())?;
    let payload = Payload {
        msg,
        aad: app_id.as_bytes(),
    };
    cipher(token).decrypt(&nonce, payload).map_err(|_| error())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_same_token_app_and_data_can_be_opened() {
        let token = Token::new(&"a".repeat(32)).unwrap();
        let other = Token::new(&"b".repeat(32)).unwrap();
        let sealed = seal(&token, "app", b"DISCORD_TOKEN=1").unwrap();

        assert!(!sealed.windows(7).any(|w| w == b"DISCORD"));
        assert_eq!(open(&token, "app", &sealed).unwrap(), b"DISCORD_TOKEN=1");
        assert_ne!(sealed, seal(&token, "app", b"DISCORD_TOKEN=1").unwrap());

        assert!(open(&other, "app", &sealed).is_err());
        assert!(open(&token, "other", &sealed).is_err());
        assert!(open(&token, "app", b"short").is_err());
        let mut changed = sealed;
        *changed.last_mut().unwrap() ^= 1;
        assert!(open(&token, "app", &changed).is_err());
    }
}
