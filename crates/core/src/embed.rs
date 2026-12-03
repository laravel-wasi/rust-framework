//! `laravel::embed`, which the `laravel-rust` package documents.

use std::borrow::Cow;
use std::fmt;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// A directory's files, embedded in the binary with [`embed!`](crate::embed!), as in
/// `laravel::embed!("resources/views")`.
///
/// When `APP_DEBUG` is on and the original directory still exists, Laravel reads files from that
/// directory instead, so edits show without a rebuild. Otherwise, as in production, Laravel uses
/// the embedded files. `embed!` skips files whose names start with a dot, and a new file needs a
/// rebuild.
#[derive(Clone, Copy)]
pub struct Embedded {
    directory: &'static str,
    /// Sorted by path.
    files: &'static [(&'static str, &'static [u8])],
}

impl Embedded {
    #[doc(hidden)]
    #[must_use]
    pub const fn __new(directory: &'static str, files: &'static [(&'static str, &'static [u8])]) -> Self {
        Self { directory, files }
    }

    /// The directory the files were embedded from, on the machine that built the binary.
    pub(crate) fn directory(&self) -> &Path {
        Path::new(self.directory)
    }

    /// Returns the embedded file at `path` in the directory, such as `css/app.css`, or `None`
    /// when there's no such file.
    #[must_use]
    pub fn get(&self, path: &str) -> Option<&'static [u8]> {
        self.files
            .binary_search_by(|(name, _)| (*name).cmp(path))
            .ok()
            .map(|index| self.files[index].1)
    }
}

/// What Laravel's own crates read from an [`Embedded`] directory.
///
/// The `laravel` crate doesn't export this trait, so applications can't call these methods.
pub trait EmbeddedInternals {
    /// Every embedded file, as `(path, bytes)`.
    fn files(&self) -> impl ExactSizeIterator<Item = (&'static str, &'static [u8])>;

    /// Whether to read files from the source directory on disk instead of the embedded bytes.
    fn on_disk(&self, debug: bool) -> bool;

    /// Read a file from disk when `on_disk(debug)` is true, or from the embedded bytes.
    fn read(&self, path: &str, debug: bool) -> Option<Cow<'static, [u8]>>;

    /// The path to `path` inside the embedded source directory.
    fn path(&self, path: &str) -> PathBuf;
}

impl EmbeddedInternals for Embedded {
    fn files(&self) -> impl ExactSizeIterator<Item = (&'static str, &'static [u8])> {
        self.files.iter().copied()
    }

    fn on_disk(&self, debug: bool) -> bool {
        debug && self.directory().is_dir()
    }

    fn read(&self, path: &str, debug: bool) -> Option<Cow<'static, [u8]>> {
        if !is_plain_path(path) {
            return None;
        }

        if self.on_disk(debug) {
            return std::fs::read(self.path(path)).ok().map(Cow::Owned);
        }

        self.get(path).map(Cow::Borrowed)
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory().join(path)
    }
}

impl fmt::Debug for Embedded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embedded")
            .field("directory", &self.directory)
            .field("files", &self.files.len())
            .finish()
    }
}

pub fn is_plain_path(path: &str) -> bool {
    !path.is_empty()
        && path
            .split('/')
            .all(|part| !part.is_empty() && !part.starts_with('.') && !part.contains(['\\', ':']))
}

pub fn hash(contents: &[u8]) -> String {
    hex::encode(&Sha256::digest(contents)[..8])
}

#[cfg(test)]
mod tests {
    use super::*;

    static FILES: &[(&str, &[u8])] = &[("css/app.css", b"embedded"), ("index.html", b"<p>")];

    fn embedded(directory: &'static str) -> Embedded {
        Embedded::__new(directory, FILES)
    }

    #[test]
    #[cfg_attr(target_arch = "wasm32", ignore = "WebAssembly has no temporary directory")]
    fn debug_mode_reads_the_directory_while_it_exists() {
        let directory = std::env::temp_dir().join(format!("laravel-embedded-{}", std::process::id()));
        std::fs::create_dir_all(directory.join("css")).unwrap();
        std::fs::write(directory.join("css/app.css"), "edited").unwrap();
        let files = embedded(Box::leak(directory.to_str().unwrap().to_owned().into_boxed_str()));

        assert_eq!(files.read("css/app.css", true).as_deref(), Some(&b"edited"[..]));
        assert_eq!(files.read("css/app.css", false).as_deref(), Some(&b"embedded"[..]));

        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(files.read("css/app.css", true).as_deref(), Some(&b"embedded"[..]));
    }

    #[test]
    fn paths_cant_leave_the_directory_or_name_hidden_files() {
        let files = embedded("/nowhere");

        for path in [
            "",
            "../secret",
            "css/../app.css",
            "/etc/passwd",
            ".env",
            "css//app.css",
            "a\\b",
        ] {
            assert_eq!(files.read(path, true), None, "{path}");
            assert!(!is_plain_path(path), "{path}");
        }
    }
}
