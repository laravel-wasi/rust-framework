//! Stands in for [`storage`](https://docs.rs/laravel-rust/latest/laravel/storage) on WebAssembly, where there is no
//! local directory to keep files in. Disks there are backed by the host's blob stores, and arrive with the platform
//! adapters; until then no file response can exist, and this keeps the code that looks for one compiling.

pub(crate) mod web {
    use http::{HeaderMap, Method};

    /// A file response waiting to be served. None can be made on WebAssembly.
    #[derive(Clone)]
    pub(crate) struct PendingStorage(pub Unservable);

    #[derive(Clone, Copy)]
    pub(crate) enum Unservable {}

    impl Unservable {
        #[expect(
            clippy::unused_async,
            reason = "the same shape as the file response it stands in for"
        )]
        pub(crate) async fn serve(
            self,
            _method: &Method,
            _headers: &HeaderMap,
        ) -> crate::Result<crate::http::Response> {
            match self {}
        }
    }
}
