//! The console bridge of laravel-wasi: `POST /__laravel/console` runs one of the application's
//! commands inside the guest, for a caller that signed the request. A guest has no command line, so
//! this is how `migrate` and `db:seed` reach it.
//!
//! The request and its signature are specified in laravel-wasi's `docs/contracts.md`, sections 2.1 and 3.

use std::ffi::OsString;
use std::time::UNIX_EPOCH;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};

use crate::Application;
use crate::config::Section;
use crate::console::{Console, ConsoleInternals as _};
#[cfg(feature = "database")]
use crate::context::{Context, Internals as _};
use crate::crypt::hmac;

/// Where the bridge is mounted.
pub const CONSOLE: &str = "/__laravel/console";

const TIMESTAMP: &str = "x-laravel-wasi-timestamp";
const NONCE: &str = "x-laravel-wasi-nonce";
const SIGNATURE: &str = "x-laravel-wasi-signature";
/// What the signing key is derived from the application's key with.
const DERIVATION: &[u8] = b"laravel-wasi:internal-route:v1";
/// How far a request's timestamp may be from the guest's clock, in seconds.
const WINDOW: u64 = 60;
/// How long a nonce is remembered after its request's timestamp, in seconds.
const REMEMBERED: u64 = 120;

/// The bridge's settings.
#[derive(Debug, Clone, Section)]
pub struct Bridge {
    /// The key requests are signed with. Without it, the key is derived from `APP_KEY`.
    #[env("LARAVEL_WASI_INTERNAL_KEY")]
    pub key: Option<String>,
    /// Whether commands can be run over HTTP at all.
    #[env("LARAVEL_WASI_CONSOLE", default = true)]
    pub console: bool,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    argv: Vec<String>,
    #[serde(default)]
    env: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    ansi: bool,
}

/// `router`, with the bridge mounted on it.
pub fn mount(application: &Application, router: axum::Router) -> axum::Router {
    router.route(CONSOLE, axum::routing::post(console).with_state(application.clone()))
}

async fn console(
    State(application): State<Application>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(bridge) = application.config().get::<Bridge>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !bridge.console {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(key) = signing_key(&application, bridge) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(signed) = Signed::read(&headers) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let now = laravel_rt::system_time()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let target = uri.path_and_query().map_or(uri.path(), |target| target.as_str());
    if now.abs_diff(signed.timestamp) > WINDOW || !signed.matches(&key, &method, target, &body) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match record(&application, signed.nonce, signed.timestamp + REMEMBERED, now).await {
        Ok(true) => {}
        Ok(false) => return StatusCode::UNAUTHORIZED.into_response(),
        Err(error) => {
            tracing::error!(target: "laravel::bridge", "couldn't record the request's nonce: {error:#}");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }

    let Ok(run) = serde_json::from_slice::<Run>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // The guest's environment is its host's to set, and its configuration was read at boot. A terminal's
    // colors are the caller's to add.
    if !run.env.is_empty() || run.ansi {
        return (
            StatusCode::BAD_REQUEST,
            "`env` and `ansi` aren't supported: leave them out",
        )
            .into_response();
    }

    let mut console = Console::captured();
    console.no_interaction = true;
    let arguments = run.argv.into_iter().map(OsString::from).collect();
    let code = application
        .run_command(OsString::from("laravel-wasi"), arguments, &mut console)
        .await;
    let (stdout, stderr) = console.into_output();
    // `migrate:fresh` and `db:wipe` drop the table the nonce was recorded in, so it is recorded again.
    if let Err(error) = record(&application, signed.nonce, signed.timestamp + REMEMBERED, now).await {
        tracing::error!(target: "laravel::bridge", "couldn't record the request's nonce again: {error:#}");
    }

    let mut frames = String::new();
    for frame in [
        serde_json::json!({ "stream": "stdout", "data": stdout }),
        serde_json::json!({ "stream": "stderr", "data": stderr }),
        serde_json::json!({ "exit_code": code }),
    ] {
        frames.push_str(&frame.to_string());
        frames.push('\n');
    }
    (
        [(header::CONTENT_TYPE, HeaderValue::from_static("application/x-ndjson"))],
        frames,
    )
        .into_response()
}

/// The key requests are signed with, when the application has one of at least 32 bytes.
fn signing_key(application: &Application, bridge: &Bridge) -> Option<Vec<u8>> {
    if let Some(key) = &bridge.key {
        let key = match key.strip_prefix("base64:") {
            Some(encoded) => {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD.decode(encoded).ok()?
            }
            None => key.as_bytes().to_vec(),
        };
        return (key.len() >= 32).then_some(key);
    }

    let encrypter = application.encrypter().ok()?;
    hex::decode(hmac::sign(encrypter.key(), [DERIVATION])).ok()
}

/// What a signed request carries in its headers.
struct Signed<'a> {
    timestamp: u64,
    raw_timestamp: &'a str,
    nonce: &'a str,
    signature: &'a str,
}

impl<'a> Signed<'a> {
    fn read(headers: &'a HeaderMap) -> Option<Self> {
        let text = |name: &str| headers.get(name)?.to_str().ok();
        let raw_timestamp = text(TIMESTAMP)?;
        let nonce = text(NONCE)?;
        let signature = text(SIGNATURE)?.strip_prefix("v1=")?;
        let timestamp = raw_timestamp
            .bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| raw_timestamp.parse().ok())??;
        // 16 to 32 bytes, as hex or URL-safe base64.
        let well_formed = (22..=64).contains(&nonce.len())
            && nonce
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'=');

        well_formed.then_some(Self {
            timestamp,
            raw_timestamp,
            nonce,
            signature,
        })
    }

    fn matches(&self, key: &[u8], method: &Method, target: &str, body: &[u8]) -> bool {
        let body = hex::encode(Sha256::digest(body));
        let canonical = format!(
            "{}\n{target}\n{}\n{}\n{body}",
            method.as_str(),
            self.raw_timestamp,
            self.nonce
        );

        hmac::verify(key, [canonical], self.signature)
    }
}

/// Records `nonce` in the default database, and returns whether this is the first time it is seen.
#[cfg(feature = "database")]
async fn record(application: &Application, nonce: &str, expires_at: u64, now: u64) -> crate::Result<bool> {
    let context = Context::new(std::sync::Arc::clone(&application.shared), None);
    context
        .scope(async {
            application.boot().await?;
            let connection = crate::db::default_connection()?;
            connection
                .query(
                    "CREATE TABLE IF NOT EXISTS laravel_internal_nonces (\
                     nonce TEXT PRIMARY KEY, expires_at BIGINT NOT NULL)",
                )
                .statement()
                .await?;
            connection
                .query("DELETE FROM laravel_internal_nonces WHERE expires_at < $1")
                .bind(i64::try_from(now).unwrap_or(i64::MAX))
                .update()
                .await?;
            let recorded = connection
                .query(
                    "INSERT INTO laravel_internal_nonces (nonce, expires_at) VALUES ($1, $2) \
                     ON CONFLICT (nonce) DO NOTHING",
                )
                .bind(nonce)
                .bind(i64::try_from(expires_at).unwrap_or(i64::MAX))
                .update()
                .await?;

            Ok(recorded == 1)
        })
        .await
}

/// Without a database there is nowhere to record a nonce, and a request that could be replayed isn't run.
#[cfg(not(feature = "database"))]
#[expect(clippy::unused_async, reason = "the same signature as with a database")]
async fn record(_: &Application, _: &str, _: u64, _: u64) -> crate::Result<bool> {
    Err(crate::error::fail(
        "the console bridge records nonces in the default database, and the `database` feature is off",
    ))
}
