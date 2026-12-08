//! The items behind `laravel::cookie`. The `laravel-rust` package re-exports them and documents the
//! module.

pub use laravel_core::cookie::{Cookie, Removal, SameSite, parse_set_cookie};
pub(crate) use laravel_core::cookie::{parse, secure, to_header};

use std::sync::{Arc, Mutex, PoisonError};

use hmac::{Hmac, KeyInit, Mac};
use http::{HeaderMap, HeaderValue, header};
use sha1::Sha1;

use crate::crypt::Encrypter;
use crate::error::Result;
use crate::http::{Middleware, Next};
use crate::http::{Request, Response};

/// Encrypts the cookies on outgoing responses and decrypts the cookies the browser sends back,
/// except the cookies you name. `EncryptCookies` is the first middleware in the `web` group.
///
/// Each encrypted value is bound to its cookie's name, so it can't be moved to another cookie. The
/// middleware drops values that fail to decrypt, as if the browser hadn't sent them. It doesn't
/// encrypt cookies that middleware outside it add to the response.
///
/// ```
/// use laravel::cookie::EncryptCookies;
/// use laravel::http::MiddlewareConfig;
///
/// fn configure(middleware: &mut MiddlewareConfig) {
///     middleware.replace(EncryptCookies::except(["analytics_consent"]));
/// }
/// ```
///
/// When the application has no valid encryption key, every request that passes through
/// `EncryptCookies` fails with that error.
#[derive(Debug, Clone, Default)]
pub struct EncryptCookies {
    except: Arc<[String]>,
}

enum QueuedEntry {
    Laravel(Cookie),
    Raw(::cookie::Cookie<'static>),
}

/// Cookies to attach to the response from code that doesn't return the response, such as
/// [`Auth`](crate::auth::Auth)'s remember cookie. `EncryptCookies` attaches them before it
/// encrypts the response's cookies.
#[derive(Clone, Default)]
pub(crate) struct QueuedCookies(Arc<Mutex<Vec<QueuedEntry>>>);

impl std::fmt::Debug for QueuedCookies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueuedCookies").finish_non_exhaustive()
    }
}

impl QueuedCookies {
    pub(crate) fn queue(&self, cookie: Cookie) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(QueuedEntry::Laravel(cookie));
    }

    pub(crate) fn queue_raw(&self, cookie: ::cookie::Cookie<'static>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(QueuedEntry::Raw(cookie));
    }

    fn attach_to_response(&self, response: &mut Response) -> Vec<::cookie::Cookie<'static>> {
        let entries = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        let mut raw = Vec::new();
        for entry in entries {
            match entry {
                QueuedEntry::Laravel(cookie) => crate::http::response_headers::attach(response, cookie),
                QueuedEntry::Raw(cookie) => raw.push(cookie),
            }
        }
        raw
    }
}

#[derive(Debug, Clone)]
pub struct PlaintextCookies(pub Vec<(String, String)>);

impl PlaintextCookies {
    fn contains(&self, name: &str, value: &str) -> bool {
        self.0
            .iter()
            .any(|(sent, sent_value)| sent == name && sent_value == value)
    }
}

impl EncryptCookies {
    /// Encrypt every cookie except the ones with these names, which pass through unchanged.
    pub fn except<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            except: names.into_iter().map(Into::into).collect(),
        }
    }

    /// Whether the middleware encrypts the cookie with this name.
    pub(crate) fn encrypts(&self, name: &str) -> bool {
        !self.except.iter().any(|except| except == name)
    }

    fn decrypt_parts(&self, headers: &mut HeaderMap, extensions: &http::Extensions, encrypter: &Encrypter) {
        if !headers.contains_key(header::COOKIE) {
            return;
        }
        let plaintext = extensions.get::<PlaintextCookies>();
        // Encode again so a decrypted `;` can't split a value in two...
        let cookies: Vec<String> = parse(headers)
            .filter_map(|cookie| {
                let (name, value) = cookie.name_value();
                let value =
                    if !self.encrypts(name) || plaintext.is_some_and(|plaintext| plaintext.contains(name, value)) {
                        value.to_owned()
                    } else {
                        decrypt_value(name, value, encrypter)?
                    };

                Some(::cookie::Cookie::new(name, value).encoded().to_string())
            })
            .collect();

        headers.remove(header::COOKIE);

        if !cookies.is_empty()
            && let Ok(value) = HeaderValue::try_from(cookies.join("; "))
        {
            headers.insert(header::COOKIE, value);
        }
    }

    pub(crate) fn begin_http(&self, parts: &mut http::request::Parts) -> Result<(Encrypter, QueuedCookies)> {
        let encrypter = crate::crypt::of_request(&parts.extensions)?;
        self.decrypt_parts(&mut parts.headers, &parts.extensions, &encrypter);
        parts.extensions.insert(self.clone());
        let queued = QueuedCookies::default();
        parts.extensions.insert(queued.clone());
        Ok((encrypter, queued))
    }

    pub(crate) fn finish_http(
        &self,
        response: &mut Response,
        encrypter: &Encrypter,
        queued: &QueuedCookies,
    ) -> Result<()> {
        let raw_queued = queued.attach_to_response(response);
        let mut encrypted = response.extensions_mut().remove::<Encrypted>();
        self.encrypt(response.headers_mut(), encrypter, &mut encrypted)?;
        for mut cookie in raw_queued {
            if self.encrypts(cookie.name()) {
                let ciphertext = match encrypted.take_if(|e| e.name == cookie.name() && e.plaintext == cookie.value()) {
                    Some(e) => e.ciphertext,
                    None => encrypt_value(cookie.name(), cookie.value(), encrypter)?,
                };
                cookie.set_value(ciphertext);
            }
            let header = to_header(&cookie).ok_or_else(|| {
                crate::error::fail(format!("the encrypted `{}` cookie isn't a valid header", cookie.name()))
            })?;
            response.headers_mut().append(header::SET_COOKIE, header);
        }
        Ok(())
    }

    fn encrypt(&self, headers: &mut HeaderMap, encrypter: &Encrypter, encrypted: &mut Option<Encrypted>) -> Result<()> {
        let header::Entry::Occupied(entry) = headers.entry(header::SET_COOKIE) else {
            return Ok(());
        };

        let (_, cookies) = entry.remove_entry_mult();
        let cookies: Vec<HeaderValue> = cookies.collect();

        for value in cookies {
            // Drop unparseable cookies because sending them unchanged could leak a value requiring encryption...
            let Some(mut cookie) = parse_set_cookie(&value) else {
                tracing::error!(header = ?value, "a cookie that can't be parsed wasn't sent");
                continue;
            };

            if !self.encrypts(cookie.name()) {
                headers.append(header::SET_COOKIE, value);
                continue;
            }

            let ciphertext = match encrypted
                .take_if(|encrypted| encrypted.name == cookie.name() && encrypted.plaintext == cookie.value())
            {
                Some(encrypted) => encrypted.ciphertext,
                None => encrypt_value(cookie.name(), cookie.value(), encrypter)?,
            };
            cookie.set_value(ciphertext);

            let encrypted = to_header(&cookie).ok_or_else(|| {
                crate::error::fail(format!("the encrypted `{}` cookie isn't a valid header", cookie.name()))
            })?;

            headers.append(header::SET_COOKIE, encrypted);
        }

        Ok(())
    }
}

/// A cookie value that a middleware inside [`EncryptCookies`] already encrypted, such as the session cookie, whose
/// size the cookie session driver measures encrypted. EncryptCookies sends it instead of encrypting the value again,
/// as long as the response still sets the cookie to the same value.
#[derive(Debug, Clone)]
pub(crate) struct Encrypted {
    name: String,
    plaintext: String,
    pub(crate) ciphertext: String,
}

impl Encrypted {
    pub(crate) fn new(name: &str, plaintext: &str, encrypter: &Encrypter) -> Result<Self> {
        Ok(Self {
            name: name.to_owned(),
            plaintext: plaintext.to_owned(),
            ciphertext: encrypt_value(name, plaintext, encrypter)?,
        })
    }
}

impl Middleware for EncryptCookies {
    async fn handle(&self, mut request: Request, next: Next) -> Result<Response> {
        let (encrypter, queued) = self.begin_http(request.parts_mut())?;
        let mut response = next.run(request).await;
        self.finish_http(&mut response, &encrypter, &queued)?;

        Ok(response)
    }
}

/// Encrypt a cookie's value, prefixed with a MAC of the cookie's name so the value can't be moved
/// to another cookie.
pub(crate) fn encrypt_value(name: &str, value: &str, encrypter: &Encrypter) -> Result<String> {
    let tag = prefix_bytes(name, encrypter.key());
    let tag_str = std::str::from_utf8(&tag).expect("hex prefix is ASCII");
    let mut payload = String::with_capacity(tag_str.len() + value.len());
    payload.push_str(tag_str);
    payload.push_str(value);
    Ok(encrypter.encrypt_string(&payload)?)
}

/// Decrypt a cookie's value. Returns `None` when the value fails to decrypt or was encrypted for
/// another cookie.
pub fn decrypt_value(name: &str, value: &str, encrypter: &Encrypter) -> Option<String> {
    let decrypted = encrypter.decrypt_string(value).ok()?;

    encrypter
        .keys()
        .find_map(|key| {
            let tag = prefix_bytes(name, key);
            let tag_str = std::str::from_utf8(&tag).ok()?;
            decrypted.strip_prefix(tag_str)
        })
        .map(str::to_owned)
}

fn prefix_bytes(name: &str, key: &[u8]) -> [u8; 41] {
    let mut mac = <Hmac<Sha1> as KeyInit>::new_from_slice(key).expect("HMAC accepts keys of any size");
    mac.update(name.as_bytes());
    mac.update(b"v2");
    let mut out = [0u8; 41];
    hex::encode_to_slice(mac.finalize().into_bytes(), &mut out[..40]).expect("SHA-1 hex is 40 bytes");
    out[40] = b'|';
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypt::Cipher;

    fn encrypter() -> Encrypter {
        Encrypter::new([1; 32], Cipher::Aes256Cbc).unwrap()
    }

    #[test]
    fn cookies_that_cant_be_parsed_arent_sent() {
        let mut headers = HeaderMap::new();
        headers.append(header::SET_COOKIE, HeaderValue::from_static("no-equals-sign"));
        headers.append(header::SET_COOKIE, HeaderValue::from_bytes(b"name=caf\xc3").unwrap());

        EncryptCookies::default()
            .encrypt(&mut headers, &encrypter(), &mut None)
            .unwrap();

        assert!(headers.get(header::SET_COOKIE).is_none());
    }

    #[test]
    fn non_ascii_values_are_encrypted() {
        let encrypter = encrypter();
        let mut headers = HeaderMap::new();
        headers.append(
            header::SET_COOKIE,
            HeaderValue::from_bytes("name=café".as_bytes()).unwrap(),
        );

        EncryptCookies::default()
            .encrypt(&mut headers, &encrypter, &mut None)
            .unwrap();

        let header = headers.get(header::SET_COOKIE).expect("the cookie is sent");
        let cookie = parse_set_cookie(header).expect("a cookie");
        assert_eq!(
            decrypt_value("name", cookie.value(), &encrypter).as_deref(),
            Some("café")
        );
    }

    #[test]
    fn values_moved_to_another_cookie_are_invalid() {
        let encrypter = encrypter();
        let value = encrypt_value("theme", "hello", &encrypter).unwrap();

        assert_eq!(decrypt_value("theme", &value, &encrypter).as_deref(), Some("hello"));
        assert_eq!(decrypt_value("other", &value, &encrypter), None);
    }

    /// A `theme` cookie with the value `dark`, encrypted with the key `[7; 32]` by another Laravel implementation
    /// that shares this cookie format.
    const LARAVEL_COOKIE: &str = "eyJpdiI6InFmNWt0T1ArMnBpRDdmQjZ4eVdzWFE9PSIsInZhbHVlIjoiQzJ1VkMwSmNQSFlvYldrdU1hd1RuVW9ZMTI2S1FGN2JEUlhKaXZxaXBMaEJkOUpnYWg5ZTUxd3VTcDFoS0lrYiIsIm1hYyI6IjQ1OWUzNmM2ZDBkMDFhYWU3YzM5ODAzMjZhYjc2MWY4OGFlODMyMWQyNTU5YTE5Y2Q2MmExZWEwZTQ4ZTQ4NzYiLCJ0YWciOiIifQ==";

    #[test]
    fn decrypts_laravel_cookies() {
        let encrypter = Encrypter::new([7; 32], Cipher::Aes256Cbc).unwrap();

        assert_eq!(
            decrypt_value("theme", LARAVEL_COOKIE, &encrypter).as_deref(),
            Some("dark")
        );
    }
}
