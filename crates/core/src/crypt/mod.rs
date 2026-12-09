#[doc(hidden)]
pub mod hmac;

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use aes::cipher::block_padding::Pkcs7;
use aes::cipher::{BlockCipherDecrypt, BlockCipherEncrypt, BlockModeDecrypt, BlockModeEncrypt, InnerIvInit, KeyIvInit};
use aes::{Aes128, Aes256};
use aes_gcm::aead::{AeadInOut, KeyInit, Nonce, Tag};
use aes_gcm::{Aes128Gcm, Aes256Gcm};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::config::app::App;
use crate::context::{Context, Internals};

/// Encrypts a string with the application's key, as [`Encrypter::encrypt_string`] does.
///
/// # Errors
///
/// Fails when the application has no valid key, or when the operating system can't provide
/// random bytes.
///
/// # Panics
///
/// Panics outside of the application. See [`Context`].
#[track_caller]
pub fn encrypt_string(value: &str) -> crate::Result<String> {
    Ok(Context::expect("laravel::crypt::encrypt_string()")
        .encrypter()?
        .encrypt_string(value)?)
}

/// Decrypts a string encrypted with [`encrypt_string`], trying the current key, then each previous
/// key.
///
/// # Errors
///
/// Fails when the application has no valid key, or when the payload can't be decrypted, as
/// [`Encrypter::decrypt_string`] describes.
///
/// # Panics
///
/// Panics outside of the application. See [`Context`].
#[track_caller]
pub fn decrypt_string(payload: &str) -> crate::Result<String> {
    Ok(Context::expect("laravel::crypt::decrypt_string()")
        .encrypter()?
        .decrypt_string(payload)?)
}

/// Encrypts a serializable value as JSON with the application's key.
///
/// # Errors
///
/// Fails when the application has no valid key, when the value can't be serialized, or when the
/// operating system can't provide random bytes.
///
/// # Panics
///
/// Panics outside of the application. See [`Context`].
#[track_caller]
pub fn encrypt<T: Serialize>(value: T) -> crate::Result<String> {
    Ok(Context::expect("laravel::crypt::encrypt()")
        .encrypter()?
        .encrypt(value)?)
}

/// Decrypts a value encrypted with [`encrypt`], trying the current key, then each previous key.
///
/// # Errors
///
/// Fails when the application has no valid key, or when the payload can't be decrypted into a `T`.
///
/// # Panics
///
/// Panics outside of the application. See [`Context`].
#[track_caller]
pub fn decrypt<T: DeserializeOwned>(payload: &str) -> crate::Result<T> {
    Ok(Context::expect("laravel::crypt::decrypt()")
        .encrypter()?
        .decrypt(payload)?)
}

/// The cipher that an [`Encrypter`] uses, which `APP_CIPHER` sets. The default is AES-256-CBC.
///
/// A `Cipher` parses from its [name](Self::name) in any case, and displays in upper case, such as
/// `AES-256-CBC`.
///
/// ```
/// use laravel::crypt::Cipher;
///
/// let cipher: Cipher = "AES-256-GCM".parse()?;
///
/// assert_eq!(cipher, Cipher::Aes256Gcm);
/// assert_eq!(cipher.key_size(), 32);
/// # Ok::<(), laravel::crypt::KeyError>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cipher {
    /// AES-128 in CBC mode, with an HMAC-SHA256 MAC.
    Aes128Cbc,
    /// AES-256 in CBC mode, with an HMAC-SHA256 MAC.
    #[default]
    Aes256Cbc,
    /// AES-128 in GCM mode.
    Aes128Gcm,
    /// AES-256 in GCM mode.
    Aes256Gcm,
}

const GCM_TAG_SIZE: usize = 16;

impl Cipher {
    /// Returns the size of the cipher's key, in bytes.
    #[must_use]
    pub const fn key_size(self) -> usize {
        match self {
            Self::Aes128Cbc | Self::Aes128Gcm => 16,
            Self::Aes256Cbc | Self::Aes256Gcm => 32,
        }
    }

    /// Returns the cipher's name, such as `aes-256-cbc`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Aes128Cbc => "aes-128-cbc",
            Self::Aes256Cbc => "aes-256-cbc",
            Self::Aes128Gcm => "aes-128-gcm",
            Self::Aes256Gcm => "aes-256-gcm",
        }
    }

    /// The key's bytes, decoded when the key is `base64:...`, once they're the cipher's key size.
    fn parse_key(self, key: &[u8]) -> Result<Zeroizing<Vec<u8>>, KeyError> {
        let key = Zeroizing::new(match key.strip_prefix(b"base64:") {
            Some(encoded) => BASE64.decode(encoded).map_err(|_| KeyError::InvalidEncoding)?,
            None => key.to_vec(),
        });

        if key.len() != self.key_size() {
            return Err(KeyError::InvalidLength {
                cipher: self,
                length: key.len(),
            });
        }

        Ok(key)
    }

    const fn iv_size(self) -> usize {
        if self.is_aead() { 12 } else { 16 }
    }

    const fn is_aead(self) -> bool {
        matches!(self, Self::Aes128Gcm | Self::Aes256Gcm)
    }
}

impl FromStr for Cipher {
    type Err = KeyError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        [Self::Aes128Cbc, Self::Aes256Cbc, Self::Aes128Gcm, Self::Aes256Gcm]
            .into_iter()
            .find(|cipher| cipher.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| KeyError::UnsupportedCipher(name.to_owned()))
    }
}

impl fmt::Display for Cipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name().to_ascii_uppercase())
    }
}

enum PrimaryCipher {
    Aes128Cbc(Aes128),
    Aes256Cbc(Aes256),
    Aes128Gcm(Aes128Gcm),
    Aes256Gcm(Aes256Gcm),
}

struct PrimaryState {
    cipher: PrimaryCipher,
    hmac: Option<hmac::KeyedHmac>,
}

impl PrimaryState {
    fn new(key: &[u8], cipher: Cipher) -> Self {
        let primary = match cipher {
            Cipher::Aes128Cbc => PrimaryCipher::Aes128Cbc(Aes128::new_from_slice(key).expect("validated key size")),
            Cipher::Aes256Cbc => PrimaryCipher::Aes256Cbc(Aes256::new_from_slice(key).expect("validated key size")),
            Cipher::Aes128Gcm => PrimaryCipher::Aes128Gcm(Aes128Gcm::new_from_slice(key).expect("validated key size")),
            Cipher::Aes256Gcm => PrimaryCipher::Aes256Gcm(Aes256Gcm::new_from_slice(key).expect("validated key size")),
        };
        let keyed_hmac = (!cipher.is_aead()).then(|| hmac::keyed(key));
        Self {
            cipher: primary,
            hmac: keyed_hmac,
        }
    }
}

/// Encrypts values with a current key, and decrypts them with the current key or a previous one.
///
/// Clones share the keys. The debug output shows the cipher and never the keys.
#[derive(Clone)]
pub struct Encrypter {
    /// The current key, then the previous keys, zeroized when the last clone drops.
    keys: Arc<[Zeroizing<Vec<u8>>]>,
    cipher: Cipher,
    /// Pre-expanded primary cipher + pre-keyed HMAC state so every encrypt avoids key setup.
    primary: Arc<PrimaryState>,
}

impl Encrypter {
    /// Creates an encrypter with one key.
    ///
    /// The key takes either form that `APP_KEY` accepts: the raw key bytes, or `base64:` followed
    /// by the encoded key, as [`generate_key`](Self::generate_key) returns it.
    ///
    /// ```
    /// use laravel::crypt::{Cipher, Encrypter};
    ///
    /// let key = Encrypter::generate_key(Cipher::Aes256Gcm);
    /// let encrypter = Encrypter::new(&key, Cipher::Aes256Gcm)?;
    /// # Ok::<(), laravel::crypt::KeyError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Fails when a `base64:` key isn't valid base64, or when the key isn't the cipher's key size.
    pub fn new(key: impl AsRef<[u8]>, cipher: Cipher) -> Result<Self, KeyError> {
        let parsed = cipher.parse_key(key.as_ref())?;
        let primary = Arc::new(PrimaryState::new(parsed.as_slice(), cipher));
        Ok(Self {
            keys: Arc::from([parsed]),
            cipher,
            primary,
        })
    }

    /// Creates an encrypter from the application's key, cipher, and previous keys.
    ///
    /// # Errors
    ///
    /// Fails when there's no key, or when the key or a previous key isn't valid for the cipher.
    pub fn from_config(app: &App) -> Result<Self, KeyError> {
        let cipher = app.cipher;
        let key = cipher.parse_key(app.key.as_deref().ok_or(KeyError::Missing)?.as_bytes());
        let previous = app.previous_keys.iter().enumerate().map(|(index, previous)| {
            cipher
                .parse_key(previous.as_bytes())
                .map_err(|_| KeyError::InvalidPreviousKey {
                    cipher,
                    position: index + 1,
                })
        });

        let keys: Arc<[Zeroizing<Vec<u8>>]> = std::iter::once(key).chain(previous).collect::<Result<_, _>>()?;
        let primary = Arc::new(PrimaryState::new(keys[0].as_slice(), cipher));
        Ok(Self { keys, cipher, primary })
    }

    /// Generates a random key for the cipher, written as `base64:...` for `APP_KEY`.
    ///
    /// # Panics
    ///
    /// Panics when the operating system can't provide random bytes.
    #[must_use]
    pub fn generate_key(cipher: Cipher) -> String {
        let mut key = Zeroizing::new(vec![0; cipher.key_size()]);
        getrandom::fill(&mut key).unwrap_or_else(|error| {
            panic!("couldn't generate an application key: the operating system couldn't provide random bytes ({error})")
        });

        format!("base64:{}", BASE64.encode(&*key))
    }

    /// Returns the current key.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.keys[0].as_slice()
    }

    /// Returns the current key, then the previous keys.
    pub fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.keys.iter().map(|key| key.as_slice())
    }

    /// Returns the cipher.
    #[must_use]
    pub const fn cipher(&self) -> Cipher {
        self.cipher
    }

    /// Encrypts a string.
    ///
    /// # Errors
    ///
    /// Fails when the operating system can't provide random bytes.
    pub fn encrypt_string(&self, value: &str) -> Result<String, EncryptError> {
        self.encrypt_bytes(value.as_bytes())
    }

    /// Decrypts a string encrypted with [`encrypt_string`](Self::encrypt_string), trying the
    /// current key, then each previous key.
    ///
    /// # Errors
    ///
    /// Fails when the payload is invalid, was tampered with, was encrypted with another key, or
    /// doesn't hold UTF-8 text.
    pub fn decrypt_string(&self, payload: &str) -> Result<String, DecryptError> {
        self.decrypt_string_with_key(payload).map(|(value, _)| value)
    }

    /// Encrypts a serializable value as JSON.
    ///
    /// To encrypt a string without encoding it as JSON, use
    /// [`encrypt_string`](Self::encrypt_string).
    ///
    /// # Errors
    ///
    /// Fails when the value can't be serialized, or when the operating system can't provide random
    /// bytes.
    pub fn encrypt<T: Serialize>(&self, value: T) -> Result<String, EncryptError> {
        let json = serde_json::to_vec(&value)?;

        self.encrypt_bytes(&json)
    }

    /// Decrypts a value encrypted with [`encrypt`](Self::encrypt), trying the current key, then
    /// each previous key.
    ///
    /// # Errors
    ///
    /// Fails for the same reasons as [`Encrypter::decrypt_string`], and when the value isn't a `T`.
    pub fn decrypt<T: DeserializeOwned>(&self, payload: &str) -> Result<T, DecryptError> {
        serde_json::from_slice(&self.decrypt_bytes(payload)?.0).map_err(|_| DecryptError::Failed)
    }

    fn encrypt_bytes(&self, plaintext: &[u8]) -> Result<String, EncryptError> {
        #[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
        if matches!(self.cipher, Cipher::Aes256Cbc) {
            if let Some(encoded) = encrypt_aes256_cbc_payload_fast(self.key(), plaintext) {
                return Ok(encoded);
            }
        }
        let iv_len = self.cipher.iv_size();
        let mut iv_buf = [0u8; 16];
        let iv = &mut iv_buf[..iv_len];
        fill_random(iv).map_err(EncryptError::Random)?;

        let (ciphertext, tag) = match &self.primary.cipher {
            PrimaryCipher::Aes128Cbc(c) => (cbc_encrypt_with(c, iv, plaintext), Vec::new()),
            PrimaryCipher::Aes256Cbc(c) => (aes256_cbc_encrypt_with(c, self.key(), iv, plaintext), Vec::new()),
            PrimaryCipher::Aes128Gcm(c) => gcm_encrypt_with(c, iv, plaintext),
            PrimaryCipher::Aes256Gcm(c) => gcm_encrypt_with(c, iv, plaintext),
        };

        let mut iv_b64_buf = [0u8; 24];
        let iv_b64_len = BASE64
            .encode_slice(&*iv, &mut iv_b64_buf)
            .expect("16-byte IV fits in 24 base64 bytes");
        let iv_b64 = &iv_b64_buf[..iv_b64_len];

        let val_b64_len = ciphertext.len().div_ceil(3) * 4;
        let mut tag_b64_buf = [0u8; 24];
        let tag_b64_len = if tag.is_empty() {
            0
        } else {
            BASE64
                .encode_slice(&tag, &mut tag_b64_buf)
                .expect("16-byte GCM tag fits in 24 base64 bytes")
        };
        let tag_b64 = &tag_b64_buf[..tag_b64_len];

        let mac_len = if self.cipher.is_aead() { 0 } else { 64 };
        // `{"iv":"` (7) + iv + `","value":"` (11) + val + `","mac":"` (9) + mac + `","tag":"` (9) + tag + `"}` (2) = 38 fixed bytes
        let mut json = Vec::with_capacity(38 + iv_b64_len + val_b64_len + mac_len + tag_b64_len);
        json.extend_from_slice(br#"{"iv":""#);
        json.extend_from_slice(iv_b64);
        json.extend_from_slice(br#"","value":""#);
        let val_start = json.len();
        json.resize(val_start + val_b64_len, 0);
        let written = BASE64
            .encode_slice(&ciphertext, &mut json[val_start..])
            .expect("precomputed base64 capacity");
        json.truncate(val_start + written);

        let mac_buf = self
            .primary
            .hmac
            .as_ref()
            .map(|keyed| hmac::sign_hex_2_keyed(keyed, self.key(), iv_b64, &json[val_start..]));
        json.extend_from_slice(br#"","mac":""#);
        if let Some(mac) = &mac_buf {
            json.extend_from_slice(mac);
        }
        json.extend_from_slice(br#"","tag":""#);
        json.extend_from_slice(tag_b64);
        json.extend_from_slice(br#""}"#);

        Ok(BASE64.encode(&json))
    }

    /// The plaintext, with the position of the key that decrypted it.
    fn decrypt_bytes(&self, payload: &str) -> Result<(Vec<u8>, usize), DecryptError> {
        let payload = Payload::decode(payload)?;

        let iv = BASE64.decode(&payload.iv).map_err(|_| DecryptError::InvalidPayload)?;
        let ciphertext = BASE64
            .decode(&payload.value)
            .map_err(|_| DecryptError::InvalidPayload)?;
        let tag = BASE64.decode(&payload.tag).map_err(|_| DecryptError::InvalidPayload)?;

        if iv.len() != self.cipher.iv_size() {
            return Err(DecryptError::InvalidPayload);
        }

        match self.cipher {
            Cipher::Aes128Cbc => self.cbc_decrypt::<Aes128>(&payload, &iv, &ciphertext, &tag),
            Cipher::Aes256Cbc => self.cbc_decrypt_256(&payload, &iv, &ciphertext, &tag),
            Cipher::Aes128Gcm => self.gcm_decrypt::<Aes128Gcm>(&iv, &ciphertext, &tag),
            Cipher::Aes256Gcm => self.gcm_decrypt::<Aes256Gcm>(&iv, &ciphertext, &tag),
        }
    }

    fn cbc_decrypt_256(
        &self,
        payload: &Payload,
        iv: &[u8],
        ciphertext: &[u8],
        tag: &[u8],
    ) -> Result<(Vec<u8>, usize), DecryptError> {
        if !tag.is_empty() {
            return Err(DecryptError::Failed);
        }
        let (position, key) = self
            .keys()
            .enumerate()
            .find(|(_, key)| hmac::verify(key, [&payload.iv, &payload.value], &payload.mac))
            .ok_or(DecryptError::InvalidMac)?;
        let plaintext = aes256_cbc_decrypt_fast(key, iv, ciphertext).ok_or(DecryptError::Failed)?;
        Ok((plaintext, position))
    }

    fn cbc_decrypt<C>(
        &self,
        payload: &Payload,
        iv: &[u8],
        ciphertext: &[u8],
        tag: &[u8],
    ) -> Result<(Vec<u8>, usize), DecryptError>
    where
        C: BlockCipherDecrypt,
        cbc::Decryptor<C>: KeyIvInit + BlockModeDecrypt,
    {
        if !tag.is_empty() {
            return Err(DecryptError::Failed);
        }

        let (position, key) = self
            .keys()
            .enumerate()
            .find(|(_, key)| hmac::verify(key, [&payload.iv, &payload.value], &payload.mac))
            .ok_or(DecryptError::InvalidMac)?;

        let plaintext = cbc_decrypt::<C>(key, iv, ciphertext).ok_or(DecryptError::Failed)?;

        Ok((plaintext, position))
    }

    fn gcm_decrypt<C: KeyInit + AeadInOut>(
        &self,
        iv: &[u8],
        ciphertext: &[u8],
        tag: &[u8],
    ) -> Result<(Vec<u8>, usize), DecryptError> {
        if tag.len() != GCM_TAG_SIZE {
            return Err(DecryptError::Failed);
        }

        self.keys()
            .enumerate()
            .find_map(|(position, key)| Some((gcm_decrypt::<C>(key, iv, ciphertext, tag)?, position)))
            .ok_or(DecryptError::Failed)
    }
}

/// Framework-only methods of [`Encrypter`].
pub trait EncrypterInternals {
    /// Decrypts a string like [`Encrypter::decrypt_string`], with the position of the key that
    /// decrypted it: 0 for the current key, then 1 for the first previous key, and so on.
    ///
    /// # Errors
    ///
    /// Fails as [`Encrypter::decrypt_string`] does.
    fn decrypt_string_with_key(&self, payload: &str) -> Result<(String, usize), DecryptError>;
}

impl EncrypterInternals for Encrypter {
    fn decrypt_string_with_key(&self, payload: &str) -> Result<(String, usize), DecryptError> {
        let (bytes, key) = self.decrypt_bytes(payload)?;

        Ok((String::from_utf8(bytes).map_err(|_| DecryptError::Failed)?, key))
    }
}

impl fmt::Debug for Encrypter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Encrypter")
            .field("cipher", &self.cipher)
            .finish_non_exhaustive()
    }
}

/// The application's encrypter, from the request's extensions or the active context.
///
/// # Errors
///
/// Fails when the request has no encrypter, or when the application's key is missing or invalid.
pub fn of_request(extensions: &http::Extensions) -> Result<Encrypter, KeyError> {
    crate::context::from_request_or_context(extensions, Internals::encrypter_result).unwrap_or(Err(KeyError::Missing))
}

#[derive(Serialize, Deserialize)]
struct Payload {
    iv: String,
    value: String,
    mac: String,
    #[serde(default)]
    tag: String,
}

impl Payload {
    fn decode(payload: &str) -> Result<Self, DecryptError> {
        let json = BASE64
            .decode(payload.trim())
            .map_err(|_| DecryptError::InvalidPayload)?;

        serde_json::from_slice(&json).map_err(|_| DecryptError::InvalidPayload)
    }
}

/// Fill `buf` with cryptographically secure random bytes.
///
/// Uses `laravel:crypto::random_bytes` directly into guest memory when compiled with
/// `host-crypto` on `wasm32` (avoiding WASI `cabi_realloc` roundtrips), falling back to
/// `getrandom::fill` otherwise.
///
/// # Errors
///
/// Fails when the underlying CSPRNG cannot provide random bytes.
#[inline]
pub fn fill_random(buf: &mut [u8]) -> Result<(), getrandom::Error> {
    #[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
    {
        let rc = unsafe { random_bytes_host(buf.as_mut_ptr() as u32, buf.len() as u32) };
        if rc == 0 {
            return Ok(());
        }
    }
    #[cfg(all(target_arch = "wasm32", not(feature = "host-crypto")))]
    {
        use std::cell::RefCell;

        const POOL_SIZE: usize = 4096;
        struct EntropyPool {
            buf: [u8; POOL_SIZE],
            pos: usize,
        }
        thread_local! {
            static ENTROPY_POOL: RefCell<EntropyPool> = const {
                RefCell::new(EntropyPool {
                    buf: [0u8; POOL_SIZE],
                    pos: POOL_SIZE,
                })
            };
        }
        if buf.len() <= POOL_SIZE / 2 {
            return ENTROPY_POOL.with(|cell| {
                let mut pool = cell.borrow_mut();
                if POOL_SIZE - pool.pos < buf.len() {
                    getrandom::fill(&mut pool.buf)?;
                    pool.pos = 0;
                }
                let start = pool.pos;
                let end = start + buf.len();
                buf.copy_from_slice(&pool.buf[start..end]);
                pool.buf[start..end].fill(0);
                pool.pos = end;
                Ok(())
            });
        }
    }
    getrandom::fill(buf)
}

#[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
#[link(wasm_import_module = "laravel:crypto")]
unsafe extern "C" {
    #[link_name = "random_bytes"]
    fn random_bytes_host(out_ptr: u32, out_len: u32) -> i32;
    fn encrypt_aes256_cbc_payload(
        key_ptr: u32,
        key_len: u32,
        pt_ptr: u32,
        pt_len: u32,
        out_ptr: u32,
        out_cap: u32,
    ) -> i32;
    fn aes256_cbc_encrypt(
        key_ptr: u32,
        key_len: u32,
        iv_ptr: u32,
        pt_ptr: u32,
        pt_len: u32,
        out_ptr: u32,
        out_cap: u32,
    ) -> i32;
    fn aes256_cbc_decrypt(
        key_ptr: u32,
        key_len: u32,
        iv_ptr: u32,
        ct_ptr: u32,
        ct_len: u32,
        out_ptr: u32,
        out_cap: u32,
    ) -> i32;
}

#[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
fn encrypt_aes256_cbc_payload_fast(key: &[u8], plaintext: &[u8]) -> Option<String> {
    let ct_len = (plaintext.len() / 16 + 1) * 16;
    let val_b64_len = ct_len.div_ceil(3) * 4;
    let json_len = 136 + val_b64_len;
    let cap = json_len.div_ceil(3) * 4;
    let mut out = vec![0u8; cap];
    let n = unsafe {
        encrypt_aes256_cbc_payload(
            key.as_ptr() as u32,
            key.len() as u32,
            plaintext.as_ptr() as u32,
            plaintext.len() as u32,
            out.as_mut_ptr() as u32,
            cap as u32,
        )
    };
    if n >= 0 && (n as usize) <= cap {
        out.truncate(n as usize);
        // Base64 output is strictly ASCII / valid UTF-8.
        return String::from_utf8(out).ok();
    }
    None
}

#[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
fn aes256_cbc_encrypt_with(cipher: &Aes256, key: &[u8], iv: &[u8], plaintext: &[u8]) -> Vec<u8> {
    let cap = (plaintext.len() / 16 + 1) * 16;
    let mut out = vec![0u8; cap];
    let n = unsafe {
        aes256_cbc_encrypt(
            key.as_ptr() as u32,
            key.len() as u32,
            iv.as_ptr() as u32,
            plaintext.as_ptr() as u32,
            plaintext.len() as u32,
            out.as_mut_ptr() as u32,
            cap as u32,
        )
    };
    if n >= 0 && (n as usize) <= cap {
        out.truncate(n as usize);
        return out;
    }
    cbc_encrypt_with(cipher, iv, plaintext)
}

#[cfg(not(all(target_arch = "wasm32", feature = "host-crypto")))]
#[inline]
fn aes256_cbc_encrypt_with(cipher: &Aes256, _key: &[u8], iv: &[u8], plaintext: &[u8]) -> Vec<u8> {
    cbc_encrypt_with(cipher, iv, plaintext)
}

#[cfg(all(target_arch = "wasm32", feature = "host-crypto"))]
fn aes256_cbc_decrypt_fast(key: &[u8], iv: &[u8], ciphertext: &[u8]) -> Option<Vec<u8>> {
    let mut out = vec![0u8; ciphertext.len()];
    let n = unsafe {
        aes256_cbc_decrypt(
            key.as_ptr() as u32,
            key.len() as u32,
            iv.as_ptr() as u32,
            ciphertext.as_ptr() as u32,
            ciphertext.len() as u32,
            out.as_mut_ptr() as u32,
            out.len() as u32,
        )
    };
    if n >= 0 && (n as usize) <= out.len() {
        out.truncate(n as usize);
        return Some(out);
    }
    None
}

#[cfg(not(all(target_arch = "wasm32", feature = "host-crypto")))]
#[inline]
fn aes256_cbc_decrypt_fast(key: &[u8], iv: &[u8], ciphertext: &[u8]) -> Option<Vec<u8>> {
    cbc_decrypt::<Aes256>(key, iv, ciphertext)
}

fn cbc_encrypt_with<C>(cipher: &C, iv: &[u8], plaintext: &[u8]) -> Vec<u8>
where
    C: BlockCipherEncrypt + Clone,
    cbc::Encryptor<C>: InnerIvInit<Inner = C> + BlockModeEncrypt,
{
    cbc::Encryptor::<C>::inner_iv_slice_init(cipher.clone(), iv)
        .expect("the IV fits the cipher")
        .encrypt_padded_vec::<Pkcs7>(plaintext)
}

fn cbc_decrypt<C>(key: &[u8], iv: &[u8], ciphertext: &[u8]) -> Option<Vec<u8>>
where
    C: BlockCipherDecrypt,
    cbc::Decryptor<C>: KeyIvInit + BlockModeDecrypt,
{
    cbc::Decryptor::<C>::new_from_slices(key, iv)
        .ok()?
        .decrypt_padded_vec::<Pkcs7>(ciphertext)
        .ok()
}

fn gcm_encrypt_with<C: AeadInOut>(cipher: &C, iv: &[u8], plaintext: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let nonce = Nonce::<C>::try_from(iv).expect("the IV fits the cipher");

    let mut buffer = plaintext.to_vec();
    let tag = cipher
        .encrypt_inout_detached(&nonce, b"", buffer.as_mut_slice().into())
        .expect("GCM encrypts up to 64 GiB");

    (buffer, tag.to_vec())
}

fn gcm_decrypt<C: KeyInit + AeadInOut>(key: &[u8], iv: &[u8], ciphertext: &[u8], tag: &[u8]) -> Option<Vec<u8>> {
    let cipher = C::new_from_slice(key).ok()?;
    let nonce = Nonce::<C>::try_from(iv).ok()?;
    let tag = Tag::<C>::try_from(tag).ok()?;

    let mut buffer = ciphertext.to_vec();
    cipher
        .decrypt_inout_detached(&nonce, b"", buffer.as_mut_slice().into(), &tag)
        .ok()?;

    Some(buffer)
}

/// The application key is missing or invalid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeyError {
    /// There's no `APP_KEY`.
    #[error("no application encryption key has been specified; run `cargo run -- key:generate` to create one")]
    Missing,
    /// The key isn't valid base64.
    #[error("the application encryption key isn't valid base64")]
    InvalidEncoding,
    /// The key isn't the cipher's key size.
    #[error(
        "the application encryption key is {length} bytes, but {cipher} needs {}; run `cargo run -- key:generate` to create a new one",
        .cipher.key_size()
    )]
    InvalidLength {
        /// The cipher.
        cipher: Cipher,
        /// The key's length, in bytes.
        length: usize,
    },
    /// A previous key isn't valid base64, or isn't the cipher's key size.
    #[error(
        "key {position} of `APP_PREVIOUS_KEYS` isn't a valid {cipher} key; list previous keys as they were set in `APP_KEY`, with their `base64:` prefix"
    )]
    InvalidPreviousKey {
        /// The cipher.
        cipher: Cipher,
        /// The key's position in the list, counting from 1.
        position: usize,
    },
    /// The cipher isn't supported.
    #[error(
        "the cipher `{0}` isn't supported; supported ciphers are: aes-128-cbc, aes-256-cbc, aes-128-gcm, aes-256-gcm"
    )]
    UnsupportedCipher(String),
}

/// A value couldn't be encrypted.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EncryptError {
    /// The value couldn't be serialized as JSON.
    #[error("couldn't serialize the data for encryption")]
    Serialize(#[from] serde_json::Error),
    /// The operating system couldn't provide random bytes for the IV.
    #[error("couldn't encrypt the data: the operating system couldn't provide random bytes ({0})")]
    Random(getrandom::Error),
}

/// A payload couldn't be decrypted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DecryptError {
    /// The payload isn't an encrypted payload.
    #[error("The payload is invalid.")]
    InvalidPayload,
    /// A CBC payload's MAC doesn't match any key, so it was tampered with or encrypted with another
    /// key.
    #[error("The MAC is invalid.")]
    InvalidMac,
    /// The ciphertext didn't decrypt, or the plaintext isn't the expected string or type. A GCM
    /// payload that was tampered with or encrypted with another key fails this way.
    #[error("Could not decrypt the data.")]
    Failed,
}

#[cfg(test)]
mod tests;
