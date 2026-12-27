use std::sync::Arc;

use bytes::Bytes;
use futures_util::TryStreamExt as _;
use futures_util::future::BoxFuture;
use laravel::Application;
use laravel::storage::{
    self, BlobBackend, BlobEntry, DeleteFailed, Disk, InvalidPath, MemoryBlobBackend, Metadata, NotFound, TooLarge,
};

fn boot() -> Application {
    Application::configure().create()
}

#[tokio::test]
async fn put_get_metadata_limits_json_and_delete() {
    let app = boot();
    app.scope(async || {
        let disk = storage::register_backend("uploads", Arc::new(MemoryBlobBackend::new()));
        assert_eq!(disk.name(), "uploads");
        assert!(disk.missing("notes/hello.txt").await.unwrap());

        disk.put("notes/hello.txt", "Hello Wasm Storage").await.unwrap();
        assert!(disk.exists("notes/hello.txt").await.unwrap());
        assert_eq!(disk.get("notes/hello.txt").await.unwrap(), "Hello Wasm Storage");
        assert_eq!(disk.size("notes/hello.txt").await.unwrap(), 18);
        assert_eq!(
            disk.mime_type("notes/hello.txt").await.unwrap().as_deref(),
            Some("text/plain")
        );

        let err = disk.get_with_limit("notes/hello.txt", 5).await.unwrap_err();
        assert!(err.is::<TooLarge>(), "expected TooLarge, got {err}");

        let missing_err = disk.get("notes/absent.txt").await.unwrap_err();
        assert!(missing_err.is::<NotFound>(), "expected NotFound, got {missing_err}");

        disk.put("data/item.json", r#"{"count":42}"#).await.unwrap();
        let parsed: serde_json::Value = disk.json("data/item.json").await.unwrap();
        assert_eq!(parsed["count"], 42);

        disk.delete("notes/hello.txt").await.unwrap();
        assert!(disk.missing("notes/hello.txt").await.unwrap());
        // Deleting a missing file succeeds.
        disk.delete("notes/hello.txt").await.unwrap();
    })
    .await;
}

/// A backend that can't delete `locked.txt`.
#[derive(Debug, Default)]
struct Locked(MemoryBlobBackend);

impl BlobBackend for Locked {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, laravel::Result<Option<BlobEntry>>> {
        self.0.get(key)
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, laravel::Result<Option<Metadata>>> {
        self.0.head(key)
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        content_type: Option<String>,
    ) -> BoxFuture<'a, laravel::Result<()>> {
        self.0.put(key, bytes, content_type)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, laravel::Result<()>> {
        if key == "locked.txt" {
            return Box::pin(async { Err(laravel::Error::msg("the file is locked")) });
        }
        self.0.delete(key)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, laravel::Result<Vec<String>>> {
        self.0.list(prefix)
    }
}

#[tokio::test]
async fn delete_many_deletes_what_it_can_and_names_the_rest() {
    let app = boot();
    app.scope(async || {
        let disk = Disk::from_backend("locked", Arc::new(Locked::default()));
        for path in ["a.txt", "locked.txt", "b.txt"] {
            disk.put(path, "kept").await.unwrap();
        }

        let invalid = disk.delete_many(["a.txt", "../escape.txt"]).await.unwrap_err();
        assert!(invalid.is::<InvalidPath>(), "expected InvalidPath, got {invalid}");
        assert!(disk.exists("a.txt").await.unwrap());

        let error = disk
            .delete_many(["a.txt", "locked.txt", "absent.txt", "b.txt"])
            .await
            .unwrap_err();
        let failures = error.downcast_ref::<DeleteFailed>().unwrap().failures();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].0, "locked.txt");

        let left: Vec<String> = disk.all_files("").try_collect().await.unwrap();
        assert_eq!(left, ["locked.txt"]);
    })
    .await;
}

#[tokio::test]
async fn streaming_read_and_write() {
    let app = boot();
    app.scope(async || {
        let disk = Disk::from_backend("stream", Arc::new(MemoryBlobBackend::new()));
        let chunks = vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"chunk-1:")),
            Ok(Bytes::from_static(b"chunk-2")),
        ];
        disk.write_stream("streams/report.csv", futures_util::stream::iter(chunks))
            .await
            .unwrap();

        let opened = disk.read_stream("streams/report.csv").await.unwrap();
        assert_eq!(opened.metadata.size, 15);
        assert_eq!(opened.metadata.content_type.as_deref(), Some("text/csv"));
        let collected: Vec<Bytes> = opened.stream.try_collect().await.unwrap();
        let combined: Vec<u8> = collected.into_iter().flat_map(|b| b.to_vec()).collect();
        assert_eq!(combined, b"chunk-1:chunk-2");
    })
    .await;
}

#[tokio::test]
async fn module_functions_use_the_default_disk() {
    let app = boot();
    app.scope(async || {
        // No disk is served yet, and that is an error rather than a panic.
        assert!(storage::get("notes/hello.txt").await.is_err());

        let name = laravel::config().filesystems.default.clone();
        let disk = storage::register_backend(name, Arc::new(MemoryBlobBackend::new()));

        storage::put("notes/hello.txt", "Hello").await.unwrap();
        assert_eq!(disk.get("notes/hello.txt").await.unwrap(), "Hello");
        assert_eq!(storage::get("notes/hello.txt").await.unwrap(), "Hello");
        assert_eq!(storage::size("notes/hello.txt").await.unwrap(), 5);

        storage::move_to("notes/hello.txt", "archive/hello.txt").await.unwrap();
        assert!(storage::missing("notes/hello.txt").await.unwrap());
        assert!(storage::directory_exists("archive").await.unwrap());

        let chunks = [Ok::<Bytes, std::io::Error>(Bytes::from_static(br#"{"count":42}"#))];
        storage::write_stream("item.json", futures_util::stream::iter(chunks))
            .await
            .unwrap();
        let item: serde_json::Value = storage::json("item.json").await.unwrap();
        assert_eq!(item["count"], 42);

        let files: Vec<String> = storage::all_files("").unwrap().try_collect().await.unwrap();
        assert_eq!(files, ["archive/hello.txt", "item.json"]);

        storage::delete("item.json").await.unwrap();
        assert!(!storage::exists("item.json").await.unwrap());
    })
    .await;
}

#[tokio::test]
async fn copy_move_cross_disk_and_self_transfer_guard() {
    let app = boot();
    app.scope(async || {
        let primary = Disk::from_backend("primary", Arc::new(MemoryBlobBackend::new()));
        let archive = Disk::from_backend("archive", Arc::new(MemoryBlobBackend::new()));

        primary.put("a.txt", "alpha").await.unwrap();
        primary.copy("a.txt", "b.txt").await.unwrap();
        assert_eq!(primary.get("b.txt").await.unwrap(), "alpha");

        primary.move_to("b.txt", "c.txt").await.unwrap();
        assert!(primary.missing("b.txt").await.unwrap());
        assert_eq!(primary.get("c.txt").await.unwrap(), "alpha");

        primary.copy_to_disk(&archive, "c.txt").await.unwrap();
        assert_eq!(archive.get("c.txt").await.unwrap(), "alpha");

        primary.move_to_disk(&archive, "a.txt").await.unwrap();
        assert!(primary.missing("a.txt").await.unwrap());
        assert_eq!(archive.get("a.txt").await.unwrap(), "alpha");

        let err = primary.copy("c.txt", "c.txt").await.unwrap_err();
        assert!(err.is::<InvalidPath>(), "expected InvalidPath, got {err}");

        // Two independent backends that happen to share a disk name can still transfer files.
        let other_primary = Disk::from_backend("primary", Arc::new(MemoryBlobBackend::new()));
        primary.copy_to_disk(&other_primary, "c.txt").await.unwrap();
        assert_eq!(other_primary.get("c.txt").await.unwrap(), "alpha");
    })
    .await;
}

#[tokio::test]
async fn directory_listing_deletion_and_invalid_paths() {
    let app = boot();
    app.scope(async || {
        let disk = Disk::from_backend("tree", Arc::new(MemoryBlobBackend::new()));
        disk.make_directory("docs").await.unwrap();
        disk.put("root.txt", "r").await.unwrap();
        disk.put("docs/a.md", "a").await.unwrap();
        disk.put("docs/sub/b.md", "b").await.unwrap();

        assert!(disk.directory_exists("docs").await.unwrap());
        assert!(!disk.directory_exists("empty").await.unwrap());

        let root_files: Vec<String> = disk.files("").try_collect().await.unwrap();
        assert_eq!(root_files, vec!["root.txt"]);

        let all: Vec<String> = disk.all_files("").try_collect().await.unwrap();
        assert_eq!(all, vec!["docs/a.md", "docs/sub/b.md", "root.txt"]);

        let dirs: Vec<String> = disk.directories("").try_collect().await.unwrap();
        assert_eq!(dirs, vec!["docs"]);

        let all_dirs: Vec<String> = disk.all_directories("").try_collect().await.unwrap();
        assert_eq!(all_dirs, vec!["docs", "docs/sub"]);

        disk.delete_directory("docs").await.unwrap();
        assert!(!disk.directory_exists("docs").await.unwrap());
        assert!(disk.exists("root.txt").await.unwrap());

        let bad = disk.put("../escape.txt", "nope").await.unwrap_err();
        assert!(bad.is::<InvalidPath>(), "expected InvalidPath, got {bad}");
    })
    .await;
}

#[tokio::test]
async fn public_urls_and_fake_disk_assertions() {
    let app = boot();
    app.scope(async || {
        let fake = storage::fake("public").unwrap();
        fake.put("avatars/user 1.png", b"png-bytes").await.unwrap();
        fake.assert_exists("avatars/user 1.png").await;
        fake.assert_contents("avatars/user 1.png", b"png-bytes").await;
        fake.assert_missing("avatars/none.png").await;

        let resolved = storage::disk("public").unwrap();
        assert_eq!(resolved.get("avatars/user 1.png").await.unwrap(), "png-bytes");

        assert!(resolved.url("avatars/user 1.png").is_err());
        let with_url = resolved.with_public_url("https://cdn.example.com/");
        assert_eq!(
            with_url.url("avatars/user 1.png").unwrap(),
            "https://cdn.example.com/avatars/user%201.png"
        );
    })
    .await;
}
