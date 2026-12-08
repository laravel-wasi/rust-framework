//! HMAC-SHA256 signatures, written as lowercase hex.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

#[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
#[link(wasm_import_module = "laravel:crypto")]
unsafe extern "C" {
    fn hmac_sha256_2(key_ptr: u32, key_len: u32, a_ptr: u32, a_len: u32, b_ptr: u32, b_len: u32, out_ptr: u32) -> i32;
}

/// Pre-keyed HMAC-SHA256 state for zero-setup signing with a fixed key.
pub(crate) type KeyedHmac = Hmac<Sha256>;

/// Creates a pre-keyed HMAC-SHA256 state (hashing ipad/opad once).
pub(crate) fn keyed(key: &[u8]) -> KeyedHmac {
    Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts keys of any length")
}

/// Signs two byte slices in order using a pre-keyed HMAC state and writes the 64-byte lowercase
/// hex digest to a stack buffer.
pub(crate) fn sign_hex_2_keyed(keyed: &KeyedHmac, key: &[u8], a: &[u8], b: &[u8]) -> [u8; 64] {
    #[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
    {
        let _ = keyed;
        let mut raw = [0u8; 32];
        let rc = unsafe {
            hmac_sha256_2(
                key.as_ptr() as u32,
                key.len() as u32,
                a.as_ptr() as u32,
                a.len() as u32,
                b.as_ptr() as u32,
                b.len() as u32,
                raw.as_mut_ptr() as u32,
            )
        };
        if rc == 0 {
            let mut out = [0u8; 64];
            hex::encode_to_slice(raw, &mut out).expect("SHA-256 hex is 64 bytes");
            return out;
        }
    }
    let _ = key;
    let mut m = keyed.clone();
    m.update(a);
    m.update(b);
    let mut out = [0u8; 64];
    hex::encode_to_slice(m.finalize().into_bytes(), &mut out).expect("SHA-256 hex is 64 bytes");
    out
}

/// The signature of `message` under `key`. The message's parts are signed as one value, in order.
pub fn sign(key: &[u8], message: impl IntoIterator<Item = impl AsRef<[u8]>>) -> String {
    #[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
    {
        let mut iter = message.into_iter();
        let first = iter.next();
        let second = iter.next();
        let third = iter.next();
        if third.is_none() {
            let a = first.as_ref().map_or(&[][..], AsRef::as_ref);
            let b = second.as_ref().map_or(&[][..], AsRef::as_ref);
            let mut out = [0u8; 32];
            let rc = unsafe {
                hmac_sha256_2(
                    key.as_ptr() as u32,
                    key.len() as u32,
                    a.as_ptr() as u32,
                    a.len() as u32,
                    b.as_ptr() as u32,
                    b.len() as u32,
                    out.as_mut_ptr() as u32,
                )
            };
            if rc == 0 {
                return hex::encode(out);
            }
        }
        let mut m = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts keys of any length");
        if let Some(p) = first {
            m.update(p.as_ref());
        }
        if let Some(p) = second {
            m.update(p.as_ref());
        }
        if let Some(p) = third {
            m.update(p.as_ref());
        }
        for p in iter {
            m.update(p.as_ref());
        }
        return hex::encode(m.finalize().into_bytes());
    }
    #[cfg(not(all(target_arch = "wasm32", feature = "host-crypto")))]
    hex::encode(mac(key, message).finalize().into_bytes())
}

/// Whether `signature` is the hex of `message`'s signature under `key`, compared in constant time.
pub fn verify(key: &[u8], message: impl IntoIterator<Item = impl AsRef<[u8]>>, signature: &str) -> bool {
    hex::decode(signature).is_ok_and(|signature| mac(key, message).verify_slice(&signature).is_ok())
}

fn mac(key: &[u8], message: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts keys of any length");
    for part in message {
        mac.update(part.as_ref());
    }

    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    // RFC 4231, test case 2...
    const KEY: &[u8] = b"Jefe";
    const MESSAGE: &str = "what do ya want for nothing?";
    const SIGNATURE: &str = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843";

    #[test]
    fn signs_the_parts_as_one_message() {
        assert_eq!(sign(KEY, [MESSAGE]), SIGNATURE);
        assert_eq!(sign(KEY, ["what do ya want ", "for nothing?"]), SIGNATURE);
    }

    #[test]
    fn verifies_only_the_whole_signature_of_the_message_and_key() {
        assert!(verify(KEY, [MESSAGE], SIGNATURE));
        assert!(verify(KEY, ["what do ya want ", "for nothing?"], SIGNATURE));

        assert!(!verify(b"Jeff", [MESSAGE], SIGNATURE));
        assert!(!verify(KEY, ["what do ya want for nothing"], SIGNATURE));
        assert!(!verify(KEY, [MESSAGE], &SIGNATURE[..62]));
        assert!(!verify(KEY, [MESSAGE], "not hex"));
        assert!(!verify(KEY, [MESSAGE], ""));
    }
}
