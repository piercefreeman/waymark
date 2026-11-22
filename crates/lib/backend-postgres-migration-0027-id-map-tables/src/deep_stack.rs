//! Work that recurses as deep as a snapshot's values nest, on a thread of
//! its own with a stack sized for it.
//!
//! Reading a snapshot into a tree of values, writing the tree back and
//! dropping it each recurse once for every level of nesting, up to the
//! depth `snapshot_rewrite` allows. The stack of a thread of the async
//! runtime is too small for that depth in a build without optimizations.

/// The stack of the thread the work runs on: room for the deepest
/// snapshot `snapshot_rewrite` reads, with no optimizations. Most of it is
/// only reserved, never touched.
pub const STACK_SIZE: usize = 64 * 1024 * 1024;

/// Error returned by [`run`].
#[derive(Debug, thiserror::Error)]
pub enum DeepStackError {
    /// The thread could not be started.
    #[error("starting the thread of the work: {0}")]
    Spawn(#[source] std::io::Error),

    /// The thread stopped before the work returned.
    #[error("the thread of the work stopped before the work returned")]
    Stopped,
}

/// Run `work` on a thread of its own with a stack of [`STACK_SIZE`]
/// bytes, and wait for what it returns without holding up the async
/// runtime's thread.
pub async fn run<Output>(
    work: impl FnOnce() -> Output + Send + 'static,
) -> Result<Output, DeepStackError>
where
    Output: Send + 'static,
{
    let (sender, receiver) = tokio::sync::oneshot::channel();

    std::thread::Builder::new()
        .stack_size(STACK_SIZE)
        .spawn(move || {
            // An error here means nothing waits for the output any more:
            // the future of `run` was dropped.
            let _unsent = sender.send(work());
        })
        .map_err(DeepStackError::Spawn)?;

    receiver.await.map_err(|_stopped| DeepStackError::Stopped)
}
