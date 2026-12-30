//! Work that would hold up the threads for connections.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use crate::Result;

/// Runs something that reads files or takes long. It is told to stop if the answer isn't awaited
/// any more.
pub async fn run_blocking<T: Send + 'static>(
    work: impl FnOnce(&AtomicBool) -> T + Send + 'static,
) -> Result<T> {
    struct StopOnDrop(Arc<AtomicBool>);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Relaxed);
        }
    }
    let awaited = StopOnDrop(Arc::default());
    let stop = awaited.0.clone();
    Ok(tokio::task::spawn_blocking(move || work(&stop)).await?)
}
