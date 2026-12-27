//! The defaults every application starts with: the middleware in the global, `web`, and `api` groups, and the
//! renderers for errors that the framework raises. This module assembles them because they draw on every subsystem.

use std::sync::Arc;

use axum::response::IntoResponse;

use crate::cookie::EncryptCookies;
use crate::errors::Errors;
use crate::http::middleware::{
    AfterHook, ConvertEmptyStringsToNull, HandleCors, SecurityHeaders, SpoofMethods, SyncStep, TrimStrings, TrustHosts,
    TrustProxies,
};
use crate::http::{MiddlewareConfig, MiddlewareGroup, Response};
use crate::session::{PreventRequestForgery, StartSession};

fn encrypt_cookies_sync(cookies: &Arc<EncryptCookies>, request: axum::extract::Request) -> SyncStep {
    let (mut parts, body) = request.into_parts();
    match cookies.begin_http(&mut parts) {
        Ok((encrypter, queued)) => {
            let middleware = Arc::clone(cookies);
            SyncStep::Continue {
                request: axum::extract::Request::from_parts(parts, body),
                after: Some(AfterHook::Custom(Box::new(move |response| {
                    let mut wrapped = Response::from_http(std::mem::take(response));
                    match middleware.finish_http(&mut wrapped, &encrypter, &queued) {
                        Ok(()) => *response = wrapped.into_http(),
                        Err(error) => *response = error.into_response(),
                    }
                }))),
            }
        }
        Err(error) => SyncStep::Respond(error.into_response()),
    }
}

fn prevent_forgery_sync(forgery: &Arc<PreventRequestForgery>, request: axum::extract::Request) -> SyncStep {
    let (parts, body) = request.into_parts();
    let sync = forgery.try_sync_http(&parts);
    let request = axum::extract::Request::from_parts(parts, body);
    match sync {
        Some(Some(xsrf)) => SyncStep::Continue {
            request,
            after: Some(AfterHook::Custom(Box::new(move |response| {
                xsrf.apply(response.headers_mut());
            }))),
        },
        Some(None) => SyncStep::Continue { request, after: None },
        None => SyncStep::Async(request),
    }
}

impl Default for MiddlewareConfig {
    fn default() -> Self {
        Self {
            global: MiddlewareGroup::new()
                .with(SecurityHeaders)
                .with(TrustHosts::default())
                .with(HandleCors::default())
                .with(SpoofMethods)
                .with(TrimStrings::default())
                .with(ConvertEmptyStringsToNull::default()),
            web: MiddlewareGroup::new()
                .with_sync(EncryptCookies::default(), encrypt_cookies_sync)
                .with(StartSession)
                .with_sync(PreventRequestForgery::default(), prevent_forgery_sync),
            api: MiddlewareGroup::new(),
            stateful_api: None,
            proxies: TrustProxies::default(),
        }
    }
}

impl Default for Errors {
    fn default() -> Self {
        let mut errors = Self::bare();
        errors.render_any(crate::auth::redirect_guest);
        errors.render_any(crate::auth::render_challenge);
        errors.render_any(crate::validation::invalid_input::render);
        errors
    }
}
