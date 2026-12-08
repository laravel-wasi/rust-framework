use std::convert::Infallible;
use std::sync::LazyLock;

use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
#[cfg(not(all(target_arch = "wasm32", target_os = "wasi", target_env = "p1")))]
use futures_util::StreamExt;

use crate::context::Context;
#[cfg(not(all(target_arch = "wasm32", target_os = "wasi", target_env = "p1")))]
use crate::context::Internals;

pub const PATH: &str = "/_laravel/reload";

static BOOT: LazyLock<String> = LazyLock::new(|| {
    let mut bytes = [0_u8; 8];

    if getrandom::fill(&mut bytes).is_err() {
        bytes = u64::from(laravel_core::rt::process_id()).to_be_bytes();
    }

    hex::encode(bytes)
});

#[cfg(all(target_arch = "wasm32", target_os = "wasi", target_env = "p1"))]
pub fn stream(_context: &Context) -> Response {
    let boot = Event::default().event("boot").data(BOOT.as_str());
    Sse::new(futures_util::stream::once(async { Ok::<_, Infallible>(boot) })).into_response()
}

#[cfg(not(all(target_arch = "wasm32", target_os = "wasi", target_env = "p1")))]
pub fn stream(context: &Context) -> Response {
    let boot = Event::default().event("boot").data(BOOT.as_str());
    let events = futures_util::stream::once(async { Ok::<_, Infallible>(boot) })
        .chain(futures_util::stream::pending())
        .take_until(context.shutdown());

    let events = Sse::new(events);
    #[cfg(not(all(target_arch = "wasm32", not(all(target_os = "wasi", target_env = "p2")))))]
    let events = events.keep_alive(axum::response::sse::KeepAlive::new().interval(std::time::Duration::from_secs(15)));
    events.into_response()
}

/// The script for the page's side of reloading, sent with Vite's tags while Vite's dev server
/// runs. When the stream answers with another process's ID, the script dispatches a cancelable
/// `laravel:restarted` event on the document, then reloads the page unless a listener prevented
/// it.
pub(super) fn script(nonce: Option<&str>) -> String {
    let nonce = nonce
        .filter(|value| !value.is_empty())
        .map_or_else(String::new, |value| format!(r#" nonce="{}""#, escape_attribute(value)));

    format!(
        r#"<script type="module"{nonce}>
if (!window.__laravelReload) {{
    window.__laravelReload = true;
    let boot = "{boot}";
    const connect = () => {{
        const source = new EventSource("{PATH}");
        source.addEventListener("boot", (event) => {{
            if (event.data === boot) return;
            boot = event.data;
            if (document.dispatchEvent(new Event("laravel:restarted", {{ cancelable: true }}))) location.reload();
        }});
        source.onerror = () => {{
            source.close();
            setTimeout(connect, 500);
        }};
    }};
    connect();
}}
</script>"#,
        boot = BOOT.as_str(),
    )
}

fn escape_attribute(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '"' => escaped.push_str("&quot;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(character),
        }
    }
    escaped
}
