//! A WebAssembly disk's keys: paths normalized to keys, and listings grouped from them. On WebAssembly they are
//! `storage/wasm.rs`'s; natively only their tests use them, so they run where the HTTP crate's tests do.

use crate::Result;

/// The paths under `prefix` that a listing returns, from every key under it.
pub(super) fn entries(prefix: &str, keys: &[String], recursive: bool, directories: bool) -> Vec<String> {
    let mut found = std::collections::BTreeSet::new();
    for key in keys {
        let Some(rest) = key.strip_prefix(prefix) else {
            continue;
        };
        let segments: Vec<_> = rest.split('/').collect();
        let (folders, _file) = segments.split_at(segments.len() - 1);
        if directories {
            let depth = if recursive { folders.len() } else { folders.len().min(1) };
            for end in 1..=depth {
                found.insert(format!("{prefix}{}", folders[..end].join("/")));
            }
        } else if recursive || folders.is_empty() {
            found.insert(key.clone());
        }
    }
    found.into_iter().collect()
}

/// Normalizes a path to a key: relative, with no `.`, `..`, empty segments, backslashes or control characters.
#[track_caller]
pub(super) fn normalize(path: &str, allow_empty: bool) -> Result<String> {
    if path.starts_with('/') || path.contains('\\') || path.chars().any(char::is_control) {
        return Err(super::error::invalid_path(
            path,
            "storage paths must be relative and contain no control characters or backslashes",
        ));
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => return Err(super::error::invalid_path(path, "parent traversal is forbidden")),
            _ => parts.push(part),
        }
    }
    if parts.is_empty() && !allow_empty {
        return Err(super::error::invalid_path(path, "an object path is required"));
    }
    Ok(parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::{entries, normalize};

    #[test]
    fn paths_become_keys_inside_the_disk() {
        assert_eq!(normalize("a//./b/c.txt", false).unwrap(), "a/b/c.txt");
        assert_eq!(normalize("", true).unwrap(), "");
        for path in ["", "/a", "a/../b", "..", "a\\b", "a\nb", "./"] {
            assert!(normalize(path, false).is_err(), "{path:?} was allowed");
        }
    }

    #[test]
    fn listings_group_keys_into_directories() {
        let keys = ["a.txt", "docs/b.txt", "docs/deep/c.txt", "docs/deep/er/d.txt"].map(String::from);
        assert_eq!(entries("", &keys, false, false), ["a.txt"]);
        assert_eq!(entries("docs/", &keys, false, false), ["docs/b.txt"]);
        assert_eq!(entries("docs/", &keys, true, false).len(), 3);
        assert_eq!(entries("", &keys, false, true), ["docs"]);
        assert_eq!(entries("", &keys, true, true), ["docs", "docs/deep", "docs/deep/er"]);
        assert_eq!(entries("docs/", &keys, false, true), ["docs/deep"]);
    }
}
