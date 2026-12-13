//! Process-wide runtime for blocking store-gateway entry points.
//!
//! The synchronous bucket-store API (block sync worker threads, series/label reads issued from
//! plain OS threads) has to drive async bucket and index-header I/O. Running that I/O on a
//! throw-away runtime would also kill every task spawned onto it, such as the control loop of a
//! lazily loaded index-header reader, as soon as the runtime is dropped. Everything that has no
//! ambient multi-thread runtime therefore blocks on this long-lived one.

use std::sync::OnceLock;

pub(crate) fn shared_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("storegateway-io")
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(err) => panic!("failed to create the shared store-gateway I/O runtime: {err}"),
        }
    })
}
