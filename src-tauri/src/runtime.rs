use std::future::Future;
use std::sync::OnceLock;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::JoinHandle;

/// Returns the active Tokio runtime handle if already entered, or a shared lazy
/// multi-threaded runtime when invoked from Tauri setup or synchronous commands.
pub fn handle() -> Handle {
    if let Ok(h) = Handle::try_current() {
        return h;
    }
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .enable_all()
                .thread_name("velocity-async")
                .build()
                .expect("failed to build Velocity Tokio runtime")
        })
        .handle()
        .clone()
}

pub fn spawn<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    handle().spawn(fut)
}

pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    handle().spawn_blocking(f)
}
