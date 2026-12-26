//! Request recording trait and error classification.

use nonempty_collections::{NESlice, NEVec};

use super::common::{
    ActionCallRequestLockFor, ActionCallRequestRecord, HasLockOwnerId, HasTimestamp, HasVmId,
};

/// A request submitted by a particular revival. Adoption only needs the stored record.
#[derive(Debug, Clone)]
pub struct Submission<VmId> {
    /// The generation from the snapshot this driver revived.
    pub generation: i64,
    /// The action-call request to record.
    pub record: ActionCallRequestRecord<VmId>,
}

/// Backend capability for durably recording action-call requests.
pub trait RecordActionCallRequests: HasVmId + HasLockOwnerId + HasTimestamp {
    /// The error type for record operations.
    type Error: Error + core::fmt::Debug;

    /// Durably record a batch of requests, born locked with `lock`.
    ///
    /// Return one status per submission in input order. Only the current
    /// generation may insert, even after a previous completion was acknowledged.
    /// Freshly inserted rows are owned by `lock.owner` until
    /// `lock.expires_at`; the caller is expected to deliver exactly those
    /// calls to its local worker pool.
    ///
    /// `now` is the caller-clock instant `lock.expires_at` was computed
    /// against.  Implementations keep expiry on the store's clock alone:
    /// the born lock's expiry is stored as the store's now plus the
    /// remaining duration `expires_at - now` — a difference of two
    /// caller-clock values, so no cross-node clock agreement is needed.
    ///
    /// Recording is idempotent per key: a record whose key already exists
    /// with a byte-identical payload is silently accepted, its row is left
    /// **untouched** (including its lock), and the key is reported via
    /// [`RecordingStatus::AlreadyRecorded`] — the caller must NOT
    /// deliver those calls (an existing row means the VM is replaying a
    /// previously emitted effect, and what becomes of the existing row was
    /// already decided when it was recorded or relocked).
    ///
    /// A durable completion for the same key and effect also counts as
    /// already recorded. Replay must not dispatch a call with a known result.
    ///
    /// A record whose key exists with a **different payload** violates
    /// replay determinism (VM replay or codec nondeterminism) and must
    /// fail with [`ErrorKind::DivergentPayload`] — a data-integrity bug
    /// that must never be retried, unlike [`ErrorKind::Internal`]
    /// failures which are retryable.  When such an error is returned,
    /// fresh records from current drivers have already been durably
    /// recorded. Callers must not retry the batch.
    fn record_action_call_requests<'a>(
        &'a self,
        now: Self::Timestamp,
        lock: ActionCallRequestLockFor<Self>,
        records: NESlice<'a, Submission<Self::VmId>>,
    ) -> impl Future<Output = Result<NEVec<RecordingStatus>, Self::Error>> + Send + 'a;
}

/// The decision for one submission, including when different drivers submit the same key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingStatus {
    /// Inserted and locked. Only this status authorizes delivery.
    Recorded,

    /// A matching request or durable completion already exists.
    AlreadyRecorded,

    /// The originating driver was replaced or the VM was deleted.
    Superseded,
}

/// Classification interface for request-recording errors.
pub trait Error {
    /// Classify this error into a stable [`ErrorKind`].
    fn kind(&self) -> ErrorKind;
}

/// Stable categories for request-recording failures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// A record's key already exists with a different payload — replay
    /// determinism is broken.  A data-integrity violation — never retry.
    DivergentPayload,

    /// An internal backend failure (database, connection, etc.) —
    /// retryable.
    Internal,
}

impl Error for core::convert::Infallible {
    fn kind(&self) -> ErrorKind {
        match *self {}
    }
}
