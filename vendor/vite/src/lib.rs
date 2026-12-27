//! [Vite](https://vite.dev) asset tags for server-rendered HTML.
//!
//! ```no_run
//! use vite::Vite;
//!
//! let vite = Vite::with_public_dir("public");
//! let tags = vite.tags(["resources/css/app.css", "resources/js/app.ts"]);
//! ```
//!
//! While the Vite dev server runs, with the `laravel-vite-plugin` or
//! `@inertiajs/vite`, the tags point at it. Otherwise they come from the
//! build manifest.

mod files;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::SystemTime;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct Chunk {
    file: String,
    #[serde(default)]
    css: Vec<String>,
    #[serde(default)]
    imports: Vec<String>,
    #[serde(default)]
    integrity: String,
}

type Manifest = BTreeMap<String, Chunk>;

/// A parsed manifest, with the time its file was modified.
#[derive(Clone)]
struct Loaded {
    modified: SystemTime,
    manifest: Arc<Manifest>,
    /// Subresource Integrity hashes by built `file` path, since a JS chunk names
    /// its stylesheets by their built file rather than their manifest key.
    integrity: Arc<HashMap<String, String>>,
    hash: String,
}

impl Loaded {
    fn parse(bytes: &[u8], modified: SystemTime) -> Result<Self, serde_json::Error> {
        let manifest: Manifest = serde_json::from_slice(bytes)?;
        let integrity: HashMap<String, String> = manifest
            .values()
            .filter(|chunk| !chunk.integrity.is_empty())
            .map(|chunk| (chunk.file.clone(), chunk.integrity.clone()))
            .collect();

        Ok(Self {
            modified,
            manifest: Arc::new(manifest),
            integrity: Arc::new(integrity),
            hash: format!("{:016x}", fnv1a(bytes)),
        })
    }
}

/// Manifests by path, so they're read and parsed once per build rather
/// than on every page render.
static MANIFESTS: LazyLock<RwLock<HashMap<PathBuf, Loaded>>> = LazyLock::new(RwLock::default);

/// Manifests compiled into the binary, by build directory.
static EMBEDDED: LazyLock<RwLock<HashMap<String, Loaded>>> = LazyLock::new(RwLock::default);

/// Renders the `<script>` and `<link>` tags for Vite assets.
///
/// While the Vite dev server is running it writes its URL to a "hot" file
/// (`public/hot` by default), and tags point at the dev server. Otherwise
/// they are resolved from the build manifest: Vite's own,
/// `public/build/.vite/manifest.json`, or `public/build/manifest.json`, where
/// `laravel-vite-plugin` puts it.
#[derive(Debug, Clone)]
pub struct Vite {
    public_dir: PathBuf,
    build_dir: String,
    asset_url: String,
    hot_file: PathBuf,
    watch: bool,
    nonce: Option<String>,
}

impl Default for Vite {
    fn default() -> Self {
        Self::new()
    }
}

impl Vite {
    /// Create a Vite integration with the default `public` directory.
    pub fn new() -> Self {
        Self::with_public_dir("public")
    }

    /// Create a Vite integration for the given public directory.
    pub fn with_public_dir(public_dir: impl Into<PathBuf>) -> Self {
        let public_dir = public_dir.into();

        Self {
            hot_file: public_dir.join("hot"),
            public_dir,
            build_dir: "build".to_owned(),
            asset_url: String::new(),
            watch: true,
            nonce: None,
        }
    }

    /// Use a build manifest compiled into the binary, such as
    /// `include_bytes!("../public/build/manifest.json")`, for the build
    /// directory `build_dir`.
    ///
    /// A watched integration prefers the manifest on disk, so a new build
    /// shows without a rebuild; an unwatched one, and one with no manifest
    /// on disk, uses the embedded manifest.
    ///
    /// # Errors
    ///
    /// Fails when the bytes aren't a Vite manifest.
    pub fn embed_manifest(build_dir: &str, bytes: &[u8]) -> Result<(), serde_json::Error> {
        let loaded = Loaded::parse(bytes, SystemTime::UNIX_EPOCH)?;
        EMBEDDED
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(build_dir.trim_matches('/').to_owned(), loaded);
        Ok(())
    }

    fn embedded(&self) -> Option<Loaded> {
        EMBEDDED
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&self.build_dir)
            .cloned()
    }

    /// Set the build directory, relative to the public directory.
    ///
    /// Leading and trailing slashes are ignored, since the directory is both
    /// a path under the public directory and a URL path relative to the
    /// [asset URL](Self::asset_url). An empty one is the public directory itself.
    #[must_use]
    pub fn build_dir(mut self, build_dir: impl Into<String>) -> Self {
        self.build_dir = build_dir.into().trim_matches('/').to_owned();
        self
    }

    /// Set the base URL before the build directory, such as `https://cdn.example.com`.
    /// An empty URL keeps paths root-relative. The development server ignores this setting.
    #[must_use]
    pub fn asset_url(mut self, url: impl AsRef<str>) -> Self {
        self.asset_url = url.as_ref().trim_end_matches('/').to_owned();
        self
    }

    /// Set the path of the hot file.
    #[must_use]
    pub fn hot_file(mut self, hot_file: impl Into<PathBuf>) -> Self {
        self.hot_file = hot_file.into();
        self
    }

    /// Set whether changes to the hot file and the build manifest are picked
    /// up while running.
    ///
    /// On by default: every render checks for the hot file and the manifest's
    /// modified time, so starting the dev server or a new `npm run build`
    /// takes effect without a restart. Turn it off in production, where both
    /// only change with a deploy, to check each once and skip filesystem calls
    /// on every render. Starting Vite or rebuilding then needs a restart.
    #[must_use]
    pub fn watch(mut self, watch: bool) -> Self {
        self.watch = watch;
        self
    }

    /// Set a Content Security Policy nonce included as a `nonce` attribute on
    /// every `<script>` and `<link>` tag rendered by [`tags`](Self::tags) and
    /// [`react_refresh`](Self::react_refresh).
    ///
    /// Passing an empty string leaves the attribute off.
    #[must_use]
    pub fn csp_nonce(mut self, nonce: impl Into<String>) -> Self {
        let nonce = nonce.into();
        self.nonce = (!nonce.is_empty()).then_some(nonce);
        self
    }

    /// The path of the hot file.
    pub fn hot_file_path(&self) -> &Path {
        &self.hot_file
    }

    /// The path of the build manifest: Vite's own place for it, unless
    /// there's none there but one where `laravel-vite-plugin` puts it.
    pub fn manifest_path(&self) -> PathBuf {
        let [vite, plugin] = self.manifest_paths();

        if !vite.exists() && plugin.exists() {
            plugin
        } else {
            vite
        }
    }

    fn manifest_paths(&self) -> [PathBuf; 2] {
        let build = self.public_dir.join(&self.build_dir);

        [build.join(".vite").join("manifest.json"), build.join("manifest.json")]
    }

    /// The dev server URL, when it is running.
    pub fn hot_url(&self) -> Option<String> {
        files::read(&self.hot_file, self.watch).map(|url| url.trim().trim_end_matches('/').to_owned())
    }

    /// Determine if the Vite dev server is running.
    pub fn is_running_hot(&self) -> bool {
        files::exists(&self.hot_file, self.watch)
    }

    /// The React Fast Refresh preamble, required in development when the HTML
    /// isn't served by Vite itself. Empty when not running hot.
    #[must_use]
    pub fn react_refresh(&self) -> String {
        let Some(url) = self.hot_url() else {
            return String::new();
        };

        let url = attribute(&url);
        let extra = extra_attributes(None, self.nonce.as_deref());

        format!(
            r#"<script type="module"{extra}>
import RefreshRuntime from '{url}/@react-refresh'
RefreshRuntime.injectIntoGlobalHook(window)
window.$RefreshReg$ = () => {{}}
window.$RefreshSig$ = () => (type) => type
window.__vite_plugin_react_preamble_installed__ = true
</script>"#
        )
    }

    /// Render the tags for the given entry points (paths relative to the
    /// project root, e.g. `resources/js/app.tsx`).
    #[must_use]
    pub fn tags<I, S>(&self, entries: I) -> String
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let nonce = self.nonce.as_deref();

        if let Some(url) = self.hot_url() {
            let extra = extra_attributes(None, nonce);
            let url = attribute(&url);
            let mut tags = vec![format!(
                r#"<script type="module" src="{url}/@vite/client"{extra}></script>"#
            )];

            for entry in entries {
                let css = is_css(entry.as_ref());
                let entry = attribute(entry.as_ref());
                tags.push(if css {
                    format!(r#"<link rel="stylesheet" href="{url}/{entry}"{extra}>"#)
                } else {
                    format!(r#"<script type="module" src="{url}/{entry}"{extra}></script>"#)
                });
            }

            return tags.join("\n");
        }

        let loaded = match self.load() {
            Ok(loaded) => loaded,
            Err(error) => {
                tracing::error!(path = %self.manifest_path().display(), %error, "unable to read the Vite manifest; run `npm run build` or `npm run dev`");
                return "<!-- Vite manifest not found -->".to_owned();
            }
        };
        let manifest = &loaded.manifest;

        let mut stylesheets = Vec::new();
        let mut preloads = Vec::new();
        let mut scripts = Vec::new();

        for entry in entries {
            let entry = entry.as_ref();
            let Some(chunk) = manifest.get(entry) else {
                tracing::warn!(entry, "Vite entry not found in the manifest");
                continue;
            };

            let mut visited = Vec::new();
            collect(manifest, entry, &mut visited, &mut stylesheets, &mut preloads);

            if is_css(&chunk.file) {
                push_unique(&mut stylesheets, chunk.file.clone());
            } else {
                push_unique(&mut scripts, chunk.file.clone());
            }
        }

        stylesheets
            .iter()
            .map(|file| {
                let href = attribute(&self.asset(file));
                let integrity = loaded.integrity.get(file).map(String::as_str);
                let mut extra = extra_attributes(integrity, nonce);
                // Unlike modules, stylesheets need an explicit CORS request for cross-origin integrity checks...
                if !self.asset_url.is_empty() && integrity.is_some() {
                    extra.push_str(r#" crossorigin="anonymous""#);
                }

                format!(r#"<link rel="stylesheet" href="{href}"{extra}>"#)
            })
            .chain(preloads.iter().filter(|file| !scripts.contains(file)).map(|file| {
                let href = attribute(&self.asset(file));
                let extra = extra_attributes(loaded.integrity.get(file).map(String::as_str), nonce);
                format!(r#"<link rel="modulepreload" href="{href}"{extra}>"#)
            }))
            .chain(scripts.iter().map(|file| {
                let src = attribute(&self.asset(file));
                let extra = extra_attributes(loaded.integrity.get(file).map(String::as_str), nonce);
                format!(r#"<script type="module" src="{src}"{extra}></script>"#)
            }))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn asset(&self, file: &str) -> String {
        // Avoid `//file` for an empty build directory: browsers treat it as a URL on another host...
        if self.build_dir.is_empty() {
            format!("{}/{file}", self.asset_url)
        } else {
            format!("{}/{}/{file}", self.asset_url, self.build_dir)
        }
    }

    /// The manifest, from the cache unless it's watched and its file changed.
    fn load(&self) -> Result<Loaded, ManifestError> {
        // Unwatched manifests stay cached at either supported path without further filesystem checks...
        let embedded = self.embedded();
        if !self.watch
            && let Some(loaded) = &embedded
        {
            return Ok(loaded.clone());
        }

        if !self.watch {
            let manifests = MANIFESTS.read().unwrap_or_else(PoisonError::into_inner);

            if let Some(loaded) = self.manifest_paths().iter().find_map(|path| manifests.get(path)) {
                return Ok(loaded.clone());
            }
        }

        let path = self.manifest_path();
        let cached = MANIFESTS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&path)
            .cloned();

        let modified = match std::fs::metadata(&path).and_then(|metadata| metadata.modified()) {
            Ok(modified) => modified,
            Err(error) => return embedded.ok_or_else(|| error.into()),
        };
        if let Some(loaded) = cached.filter(|loaded| loaded.modified == modified) {
            return Ok(loaded);
        }

        let bytes = std::fs::read(&path)?;
        let loaded = Loaded::parse(&bytes, modified)?;

        MANIFESTS
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path, loaded.clone());

        Ok(loaded)
    }

    /// A hash of the build manifest, suitable as the Inertia asset version.
    pub fn manifest_hash(&self) -> Option<String> {
        self.load().ok().map(|loaded| loaded.hash)
    }
}

/// Why the build manifest couldn't be loaded.
#[derive(Debug, thiserror::Error)]
enum ManifestError {
    /// It can't be read, usually because there's no build yet.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// It isn't a Vite manifest.
    #[error("it isn't a valid manifest: {0}")]
    Json(#[from] serde_json::Error),
}

fn collect(
    manifest: &Manifest,
    key: &str,
    visited: &mut Vec<String>,
    stylesheets: &mut Vec<String>,
    preloads: &mut Vec<String>,
) {
    if visited.iter().any(|seen| seen == key) {
        return;
    }

    visited.push(key.to_owned());

    let Some(chunk) = manifest.get(key) else { return };

    for import in &chunk.imports {
        if let Some(imported) = manifest.get(import) {
            push_unique(preloads, imported.file.clone());
        }

        collect(manifest, import, visited, stylesheets, preloads);
    }

    // Emit imported styles first at every depth so the chunk's own styles win the cascade...
    for css in &chunk.css {
        push_unique(stylesheets, css.clone());
    }
}

fn extra_attributes(integrity: Option<&str>, nonce: Option<&str>) -> String {
    let mut extra = String::new();
    if let Some(integrity) = integrity.filter(|value| !value.is_empty()) {
        extra.push_str(r#" integrity=""#);
        extra.push_str(&attribute(integrity));
        extra.push('"');
    }
    if let Some(nonce) = nonce.filter(|value| !value.is_empty()) {
        extra.push_str(r#" nonce=""#);
        extra.push_str(&attribute(nonce));
        extra.push('"');
    }
    extra
}

fn is_css(path: &str) -> bool {
    [".css", ".scss", ".sass", ".less", ".styl", ".pcss"]
        .iter()
        .any(|extension| path.ends_with(extension))
}

fn push_unique(items: &mut Vec<String>, item: String) {
    if !items.contains(&item) {
        items.push(item);
    }
}

/// A stable 64-bit FNV-1a hash.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// A value for a double-quoted attribute. Entries and file names come from
/// the application and its build, but a stray quote mustn't end the tag.
fn attribute(value: &str) -> String {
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

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    #[test]
    fn an_embedded_manifest_serves_a_build_directory_with_no_manifest_on_disk() {
        let dir = std::env::temp_dir().join(format!("vite-embedded-{}", std::process::id()));
        let manifest = br#"{"resources/js/app.tsx": {"file": "assets/app-9.js"}}"#;
        Vite::embed_manifest("/embedded-build/", manifest).unwrap();

        for watch in [true, false] {
            let vite = Vite::with_public_dir(&dir).build_dir("embedded-build").watch(watch);
            assert_eq!(
                vite.tags(["resources/js/app.tsx"]),
                r#"<script type="module" src="/embedded-build/assets/app-9.js"></script>"#
            );
            assert!(vite.manifest_hash().is_some());
        }

        assert!(Vite::embed_manifest("broken", b"not json").is_err());
    }

    /// A public directory holding a build manifest with one entry, unique per
    /// test since manifests are cached by path for the whole process.
    fn public_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vite-{name}-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("build/.vite")).unwrap();
        build(&dir, "app-1.js", 1);
        dir
    }

    /// Write a manifest, as `npm run build` would, with an explicit modified
    /// time so the change is seen whatever the filesystem's resolution.
    fn build(dir: &Path, file: &str, seconds: u64) {
        let path = dir.join("build/.vite/manifest.json");
        let manifest = format!(r#"{{"resources/js/app.tsx": {{"file": "assets/{file}"}}}}"#);
        std::fs::write(&path, manifest).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(seconds))
            .unwrap();
    }

    fn tags(vite: &Vite) -> String {
        vite.tags(["resources/js/app.tsx"])
    }

    #[test]
    fn a_watched_manifest_is_reloaded_when_it_changes() {
        let dir = public_dir("watched");
        let vite = Vite::with_public_dir(&dir);
        assert!(tags(&vite).contains("assets/app-1.js"));

        build(&dir, "app-2.js", 2);

        assert!(tags(&vite).contains("assets/app-2.js"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_unwatched_manifest_is_read_once() {
        let dir = public_dir("unwatched");
        let vite = Vite::with_public_dir(&dir).watch(false);
        let version = vite.manifest_hash();
        assert!(tags(&vite).contains("assets/app-1.js"));

        build(&dir, "app-2.js", 2);

        assert!(tags(&vite).contains("assets/app-1.js"));
        assert_eq!(vite.manifest_hash(), version);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn manifests_are_found_where_laravel_vite_plugin_writes_them() {
        let dir = std::env::temp_dir().join(format!("vite-plugin-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("build")).unwrap();
        std::fs::write(
            dir.join("build/manifest.json"),
            r#"{"resources/js/app.tsx": {"file": "assets/app-plugin.js"}}"#,
        )
        .unwrap();

        for watch in [true, false] {
            let vite = Vite::with_public_dir(&dir).watch(watch);
            assert_eq!(vite.manifest_path(), dir.join("build/manifest.json"));
            assert!(tags(&vite).contains("assets/app-plugin.js"), "watch: {watch}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn imported_stylesheets_come_before_the_entrys_own() {
        let dir = public_dir("cascade");
        std::fs::write(
            dir.join("build/.vite/manifest.json"),
            r#"{
                "resources/js/app.tsx": {
                    "file": "assets/app.js",
                    "css": ["assets/app.css"],
                    "imports": ["_vendor.js"]
                },
                "_vendor.js": {
                    "file": "assets/vendor.js",
                    "css": ["assets/vendor.css"],
                    "imports": ["_shared.js"]
                },
                "_shared.js": {
                    "file": "assets/shared.js",
                    "css": ["assets/shared.css"],
                    "imports": ["_vendor.js"]
                }
            }"#,
        )
        .unwrap();

        assert_eq!(
            tags(&Vite::with_public_dir(&dir)),
            [
                r#"<link rel="stylesheet" href="/build/assets/shared.css">"#,
                r#"<link rel="stylesheet" href="/build/assets/vendor.css">"#,
                r#"<link rel="stylesheet" href="/build/assets/app.css">"#,
                r#"<link rel="modulepreload" href="/build/assets/vendor.js">"#,
                r#"<link rel="modulepreload" href="/build/assets/shared.js">"#,
                r#"<script type="module" src="/build/assets/app.js"></script>"#,
            ]
            .join("\n"),
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_build_directory_ignores_surrounding_slashes() {
        let dir = public_dir("slashes");
        let vite = Vite::with_public_dir(&dir).build_dir("/build/");

        assert_eq!(vite.manifest_path(), dir.join("build/.vite/manifest.json"));
        assert_eq!(
            tags(&vite),
            r#"<script type="module" src="/build/assets/app-1.js"></script>"#
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_build_directory_may_be_the_public_directory() {
        let dir = std::env::temp_dir().join(format!("vite-root-{}", std::process::id()));
        std::fs::create_dir_all(dir.join(".vite")).unwrap();
        let manifest = r#"{"resources/js/app.tsx": {"file": "assets/app.js"}}"#;
        std::fs::write(dir.join(".vite/manifest.json"), manifest).unwrap();
        let vite = Vite::with_public_dir(&dir).build_dir("");

        assert_eq!(tags(&vite), r#"<script type="module" src="/assets/app.js"></script>"#);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn tag_attributes_are_escaped() {
        let dir = std::env::temp_dir().join(format!("vite-escaped-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("hot"), "http://localhost:5173").unwrap();
        let vite = Vite::with_public_dir(&dir);

        let tags = vite.tags([r#"x"></script><script>alert(1)</script>"#]);

        assert!(!tags.contains("<script>alert"), "{tags}");
        assert!(tags.contains("x&quot;&gt;&lt;/script&gt;"), "{tags}");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn integrity_and_csp_nonce_are_included_on_built_tags() {
        let dir = public_dir("sri-and-nonce");
        std::fs::write(
            dir.join("build/.vite/manifest.json"),
            r#"{
                "resources/js/app.tsx": {
                    "file": "assets/app.js",
                    "css": ["assets/app.css"],
                    "imports": ["_vendor.js"],
                    "integrity": "sha384-appjs"
                },
                "_vendor.js": {
                    "file": "assets/vendor.js",
                    "integrity": "sha384-vendorjs"
                },
                "resources/css/app.css": {
                    "file": "assets/app.css",
                    "integrity": "sha384-appcss"
                }
            }"#,
        )
        .unwrap();

        let token = std::process::id().to_string();
        let vite = Vite::with_public_dir(&dir).csp_nonce(&token);

        assert_eq!(
            tags(&vite),
            [
                format!(
                    r#"<link rel="stylesheet" href="/build/assets/app.css" integrity="sha384-appcss" nonce="{token}">"#
                ),
                format!(
                    r#"<link rel="modulepreload" href="/build/assets/vendor.js" integrity="sha384-vendorjs" nonce="{token}">"#
                ),
                format!(
                    r#"<script type="module" src="/build/assets/app.js" integrity="sha384-appjs" nonce="{token}"></script>"#
                ),
            ]
            .join("\n"),
        );

        let without_nonce = Vite::with_public_dir(&dir).csp_nonce(String::new());
        assert_eq!(
            tags(&without_nonce),
            [
                r#"<link rel="stylesheet" href="/build/assets/app.css" integrity="sha384-appcss">"#,
                r#"<link rel="modulepreload" href="/build/assets/vendor.js" integrity="sha384-vendorjs">"#,
                r#"<script type="module" src="/build/assets/app.js" integrity="sha384-appjs"></script>"#,
            ]
            .join("\n"),
        );

        let cdn = tags(&without_nonce.asset_url("https://cdn.example.com/shop/"));
        assert!(cdn.contains(r#"href="https://cdn.example.com/shop/build/assets/app.css" integrity="sha384-appcss" crossorigin="anonymous""#));
        assert!(cdn.contains(r#"href="https://cdn.example.com/shop/build/assets/vendor.js""#));
        assert!(cdn.contains(r#"src="https://cdn.example.com/shop/build/assets/app.js""#));

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn csp_nonce_is_escaped_and_applies_to_dev_server_tags_and_react_refresh() {
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("vite-hot-nonce-{pid}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("hot"), "http://localhost:5173").unwrap();

        let mut token = pid.to_string();
        token.push('"');
        token.push_str(&pid.to_string());
        let escaped = format!("{pid}&quot;{pid}");

        let vite = Vite::with_public_dir(&dir)
            .asset_url("https://cdn.example.com")
            .csp_nonce(&token);
        let tags = vite.tags(["resources/css/app.css", "resources/js/app.tsx"]);
        let refresh = vite.react_refresh();

        assert_eq!(
            tags,
            [
                format!(r#"<script type="module" src="http://localhost:5173/@vite/client" nonce="{escaped}"></script>"#),
                format!(r#"<link rel="stylesheet" href="http://localhost:5173/resources/css/app.css" nonce="{escaped}">"#),
                format!(r#"<script type="module" src="http://localhost:5173/resources/js/app.tsx" nonce="{escaped}"></script>"#),
            ]
            .join("\n"),
        );
        assert!(
            refresh.starts_with(&format!(r#"<script type="module" nonce="{escaped}">"#)),
            "{refresh}"
        );
        assert!(!tags.contains("integrity="), "{tags}");

        std::fs::remove_dir_all(dir).unwrap();
    }
}
