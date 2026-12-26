//! Observe the effects of real transactions separately from what callers are told.
//! A stale save that silently succeeds is just as dangerous as a stale overwrite.

use nonempty_collections::nev;
use waymark_action_completions_reconciler_backend::{
    AckCompletions as _, CompletionKey, CompletionRecord, PollCompletions as _,
    RecordCompletions as _,
};
use waymark_action_effect_reconciler_backend::{
    ActionCallRequestLock, ActionCallRequestRecord, RecordActionCallRequests as _,
    record_action_call_requests::{RecordingStatus, Submission},
};
use waymark_state_vm_runtimes::{SnapshotBatchError, snapshot_batcher};
use waymark_state_vm_runtimes_backend::{
    LoadForRevive as _, StoreSnapshots as _, StoreSnapshotsItem,
};
use waymark_vm_runtime_effect::EffectNumber;
use waymark_vm_runtime_promise_core::PromiseStateId;

use crate::PostgresBackend;
use crate::test_helpers::{register_test_vm, setup_backend};

async fn observe_store(backend: &PostgresBackend, stale: bool) -> (bool, bool) {
    let (vm_id, _) = register_test_vm(backend).await;
    let driver = backend.load_for_revive(&vm_id).await.unwrap();
    if stale {
        backend.load_for_revive(&vm_id).await.unwrap();
    }
    // Observe the verdict the driver gets, including the batcher's mapping
    // from rejected VM ids to individual results.
    let (batcher, run) = snapshot_batcher(
        std::sync::Arc::new(backend.clone()),
        waymark_batcher::Policy {
            max_batch: std::num::NonZeroUsize::MIN,
            max_delay: std::time::Duration::from_secs(1).try_into().unwrap(),
        },
        std::future::pending(),
    );
    let task = tokio::spawn(run);
    let verdict = batcher
        .submit((vm_id, driver.generation, b"candidate".to_vec()))
        .await
        .unwrap();
    drop(batcher);
    task.await.unwrap();
    assert!(matches!(
        verdict,
        Ok(()) | Err(SnapshotBatchError::Superseded)
    ));
    let recovered = backend.load_for_revive(&vm_id).await.unwrap();
    let written = recovered.snapshot == b"candidate";
    assert!(written || recovered.snapshot == driver.snapshot);
    (written, verdict.is_ok())
}

struct Replay {
    retained_request: bool,
    requeued: bool,
    authorized: bool,
    preserved_result: bool,
    late_request: bool,
    late_dispatch: bool,
}

async fn observe_replay(backend: &PostgresBackend) -> Replay {
    let (vm_id, _) = register_test_vm(backend).await;
    let promise_state_id = PromiseStateId::from_raw(0);
    let old = backend.load_for_revive(&vm_id).await.unwrap();
    let current = backend.load_for_revive(&vm_id).await.unwrap();
    let effect_number = EffectNumber(0);
    let request = ActionCallRequestRecord {
        vm_id,
        promise_state_id,
        effect_number,
        request: vec![1],
    };
    let record = async |generation| {
        let requests = nev![Submission {
            generation,
            record: request.clone()
        }];
        let now = chrono::Utc::now();
        let lock = ActionCallRequestLock {
            owner: uuid::Uuid::new_v4(),
            expires_at: now + chrono::Duration::minutes(1),
            nonce: 1,
        };
        backend
            .record_action_call_requests(now, lock, requests.as_nonempty_slice())
            .await
            .unwrap()[0]
    };
    assert_eq!(record(current.generation).await, RecordingStatus::Recorded);
    let results = nev![CompletionRecord {
        vm_id,
        promise_state_id,
        effect_number,
        execution_result: vec![2],
    }];
    backend
        .record_completions(results.as_nonempty_slice())
        .await
        .unwrap();
    let request_exists = async || {
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM action_call_requests WHERE vm_id = $1)")
            .bind(vm_id)
            .fetch_one(backend.pool())
            .await
            .unwrap()
    };
    let retained_request = request_exists().await;
    let authorized = record(current.generation).await == RecordingStatus::Recorded;
    let requeued = request_exists().await;
    let keys = nev![CompletionKey {
        vm_id,
        promise_state_id
    }];
    let remaining = backend
        .poll_completions(keys.as_nonempty_slice())
        .await
        .unwrap();
    // Once the new driver acks, neither table remembers the action. Let an
    // earlier driver's delayed insert arrive at exactly that point.
    let rejected = backend
        .store_snapshots(&[StoreSnapshotsItem {
            vm_id: &vm_id,
            generation: current.generation,
            snapshot: b"applied",
        }])
        .await
        .unwrap();
    assert!(rejected.is_empty());
    backend
        .ack_completions(keys.as_nonempty_slice())
        .await
        .unwrap();
    assert!(
        backend
            .poll_completions(keys.as_nonempty_slice())
            .await
            .unwrap()
            .is_empty()
    );
    let late_dispatch = record(old.generation).await == RecordingStatus::Recorded;
    Replay {
        retained_request,
        authorized,
        requeued,
        preserved_result: remaining.iter().eq(results.iter()),
        late_dispatch,
        late_request: request_exists().await,
    }
}

#[serial_test::serial(postgres)]
#[tokio::test]
async fn recovery_protocol() {
    let backend = setup_backend().await;
    let (writes, accepts) = observe_store(&backend, false).await;
    let (overwrites, accepts_stale) = observe_store(&backend, true).await;
    let replay = observe_replay(&backend).await;

    if std::env::var_os("WAYMARK_VERIFY_RECOVERY").is_some() {
        let status = std::process::Command::new("kani")
            .args(["proofs/recovery.rs", "--output-format", "terse"])
            .env("CURRENT_WRITES", writes.to_string())
            .env("CURRENT_ACCEPTS", accepts.to_string())
            .env("STALE_WRITES", overwrites.to_string())
            .env("STALE_ACCEPTS", accepts_stale.to_string())
            .env(
                "COMPLETION_RETAINS_REQUEST",
                replay.retained_request.to_string(),
            )
            .env("REPLAY_QUEUES", replay.requeued.to_string())
            .env("REPLAY_DISPATCHES", replay.authorized.to_string())
            .env("STALE_QUEUES", replay.late_request.to_string())
            .env("STALE_DISPATCHES", replay.late_dispatch.to_string())
            .env(
                "REPLAY_PRESERVES_RESULT",
                replay.preserved_result.to_string(),
            )
            .status()
            .expect("run Kani on observed Postgres behavior");
        assert!(status.success(), "recovery protocol verification failed");
    }

    assert!(writes && accepts);
    assert!(!overwrites && !accepts_stale);
    assert!(!replay.retained_request && !replay.requeued && !replay.authorized);
    assert!(replay.preserved_result);
    assert!(!replay.late_request && !replay.late_dispatch);
}
