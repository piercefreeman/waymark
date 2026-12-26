//! Batched durable storing of VM runtime snapshots.
//!
//! Every VM's [`SnapshotAdapter`](crate::SnapshotAdapter) submits its
//! snapshot into one shared
//! [`deduplicating_write_batcher`](waymark_batcher::deduplicating_write_batcher)
//! keyed by the vm id and awaits its own outcome, so persist-before-ack
//! still holds per VM while many single-row updates coalesce into one
//! multi-row [`store_snapshots`](waymark_state_vm_runtimes_backend::StoreSnapshots::store_snapshots)
//! statement.
//!
//! The concrete backend error is logged in full at the flush — the one
//! place that has it — and the waiters receive the
//! [`SnapshotBatchError`] category: their drive loops fail and the
//! workloads re-pin either way.

use std::hash::Hash;
use std::sync::Arc;

use nonempty_collections::{IntoNonEmptyIterator as _, NonEmptyIterator as _};

/// The batcher item: VM id, generation and snapshot bytes. The bytes must be
/// owned because the batcher holds them until the batch flushes.
pub type SnapshotJob<VmId> = (VmId, i64, Vec<u8>);

/// The per-submission result the snapshot batcher hands back.
pub type SnapshotOutcome = Result<(), SnapshotBatchError>;

/// Handle for submitting snapshots to the shared snapshot batcher.
pub type SnapshotBatcherHandle<VmId> =
    waymark_batcher::BatcherHandle<SnapshotJob<VmId>, SnapshotOutcome>;

/// Error from persisting a snapshot through the shared batcher.
#[derive(Debug, Clone, Copy, thiserror::Error)]
pub enum SnapshotBatchError {
    /// A newer driver revived this VM. The old driver must stop before ack.
    #[error("snapshot writer superseded")]
    Superseded,

    /// The batched store failed; nothing of the batch was persisted.
    #[error("batched snapshot store failed")]
    Store,

    /// The snapshot batcher has shut down and can no longer persist.
    #[error("snapshot batcher is closed")]
    Closed,
}

/// A driver awaits each submission, so competing submissions come from
/// different revivals. Only the driver whose bytes were written may ack.
struct NewestSnapshotWins;

impl<VmId>
    waymark_batcher::deduplicating_write::ConflictResolver<SnapshotJob<VmId>, SnapshotOutcome>
    for NewestSnapshotWins
{
    type Placeholder = ();

    fn resolve_conflict<'a>(
        &self,
        slot: waymark_batcher::deduplicating_write::ConflictedSlot<
            'a,
            SnapshotJob<VmId>,
            SnapshotOutcome,
            (),
        >,
        newcomer: SnapshotJob<VmId>,
    ) -> waymark_batcher::deduplicating_write::ConflictResolvedToken<'a> {
        if slot.incumbent().1 > newcomer.1 {
            return slot.keep(());
        }
        let (_superseded, resolving) = slot.replace(newcomer);
        resolving.resolve(())
    }

    fn settle_conflict(
        &self,
        _conflicted_out: (),
        _winner_out: &SnapshotOutcome,
    ) -> SnapshotOutcome {
        Err(SnapshotBatchError::Superseded)
    }
}

/// Create the shared snapshot batcher: a handle for the per-VM
/// [`SnapshotAdapter`](crate::SnapshotAdapter)s, and the batcher future
/// for the caller to spawn.
///
/// The future resolves once `shutdown` fires (or every handle is
/// dropped) and the last buffered batch has been flushed.
pub fn snapshot_batcher<Backend>(
    backend: Arc<Backend>,
    policy: waymark_batcher::Policy,
    shutdown: impl Future<Output = ()>,
) -> (
    SnapshotBatcherHandle<Backend::VmId>,
    impl Future<Output = ()>,
)
where
    Backend: waymark_state_vm_runtimes_backend::StoreSnapshots,
    Backend::VmId: Clone + Hash + Eq,
{
    waymark_batcher::deduplicating_write_batcher(
        policy,
        |(vm_id, _, _): &SnapshotJob<Backend::VmId>| vm_id.clone(),
        NewestSnapshotWins,
        move |batch: nonempty_collections::NEVec<SnapshotJob<Backend::VmId>>| {
            let backend = Arc::clone(&backend);
            async move {
                let outcome = {
                    let items: Vec<_> = batch
                        .iter()
                        .map(|(vm_id, generation, snapshot)| {
                            waymark_state_vm_runtimes_backend::StoreSnapshotsItem {
                                vm_id,
                                generation: *generation,
                                snapshot: snapshot.as_slice(),
                            }
                        })
                        .collect();
                    backend.store_snapshots(&items).await
                };
                match outcome {
                    Ok(stale) => batch
                        .into_nonempty_iter()
                        .map(|(vm_id, _, _)| {
                            if stale.contains(&vm_id) {
                                Err(SnapshotBatchError::Superseded)
                            } else {
                                Ok(())
                            }
                        })
                        .collect(),
                    Err(error) => {
                        tracing::warn!(?error, "storing a snapshot batch failed");
                        nonempty_collections::NEVec::from_elem(
                            Err(SnapshotBatchError::Store),
                            batch.len(),
                        )
                    }
                }
            }
        },
        shutdown,
    )
}
