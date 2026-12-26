//! Postgres backend for durably-stored action-call requests.
//!
//! Implements the `waymark_action_effect_reconciler_backend` traits:
//! requests are recorded born-locked at effect emission, relocked once
//! their locks lapsed, kept alive by lock renewal, unlocked
//! by the renewal heartbeat when their calls never went through (or left
//! to lapse when the statement that took their locks reported failure).
//! Rows of a deleted VM are swept by the snapshot-deletion cleanup
//! trigger, so there is no purge operation here.
//! Removal happens in the schema itself: the trigger installed by
//! migration `0017` deletes a request row the moment its completion is
//! recorded.

pub mod error;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use nonempty_collections::{NESlice, NEVec, NonEmptyIterator as _};
use sqlx::Row;
use waymark_action_effect_reconciler_backend::record_action_call_requests::{
    RecordingStatus, Submission,
};
use waymark_action_effect_reconciler_backend::renew_action_call_request_locks::{
    ActionCallRequestLockRenewal, ActionCallRequestLockRenewalStatus,
};
use waymark_action_effect_reconciler_backend::{
    ActionCallRequestKey, ActionCallRequestLock, ActionCallRequestLockId, ActionCallRequestRecord,
    lock_action_call_requests::PerVmActionCallRequestLockingOutcome,
};
use waymark_ids::InstanceId;
use waymark_observability::obs;
use waymark_timed_future::TimedFutureExt as _;
use waymark_vm_runtime_effect::EffectNumber;
use waymark_vm_runtime_promise_core::PromiseStateId;

use crate::PostgresBackend;

impl waymark_action_effect_reconciler_backend::HasVmId for PostgresBackend {
    type VmId = InstanceId;
}

impl waymark_action_effect_reconciler_backend::HasLockOwnerId for PostgresBackend {
    type LockOwnerId = uuid::Uuid;
}

impl waymark_action_effect_reconciler_backend::HasTimestamp for PostgresBackend {
    type Timestamp = DateTime<Utc>;
}

/// Bind-ready column arrays for a batch of lock ids.
struct LockIdColumns {
    vm_ids: Vec<InstanceId>,
    promise_state_ids: Vec<i64>,
    lock_nonces: Vec<i64>,
}

fn lock_id_columns<'a>(
    lock_ids: impl Iterator<Item = &'a ActionCallRequestLockId<InstanceId>>,
) -> Result<LockIdColumns, std::num::TryFromIntError> {
    let mut vm_ids = Vec::new();
    let mut promise_state_ids = Vec::new();
    let mut lock_nonces = Vec::new();
    for lock_id in lock_ids {
        vm_ids.push(lock_id.request.vm_id);
        promise_state_ids.push(i64::try_from(lock_id.request.promise_state_id.to_raw())?);
        lock_nonces.push(nonce_column(lock_id.nonce));
    }
    Ok(LockIdColumns {
        vm_ids,
        promise_state_ids,
        lock_nonces,
    })
}

/// The nonce as stored: the same bits in the signed column type.  A nonce
/// is never ordered or counted, only compared, so the bit pattern is all
/// that has to survive the round trip.
fn nonce_column(nonce: u64) -> i64 {
    i64::from_ne_bytes(nonce.to_ne_bytes())
}

fn nonce_from_column(column: i64) -> u64 {
    u64::from_ne_bytes(column.to_ne_bytes())
}

fn lock_id_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ActionCallRequestLockId<InstanceId>, std::num::TryFromIntError> {
    let promise_state_id: i64 = row.get("promise_state_id");
    Ok(ActionCallRequestLockId {
        request: ActionCallRequestKey {
            vm_id: row.get("vm_id"),
            promise_state_id: PromiseStateId::from_raw(usize::try_from(promise_state_id)?),
        },
        nonce: nonce_from_column(row.get("lock_nonce")),
    })
}

fn record_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ActionCallRequestRecord<InstanceId>, std::num::TryFromIntError> {
    let promise_state_id: i64 = row.get("promise_state_id");
    let effect_number: i64 = row.get("effect_number");
    Ok(ActionCallRequestRecord {
        vm_id: row.get("vm_id"),
        promise_state_id: PromiseStateId::from_raw(usize::try_from(promise_state_id)?),
        effect_number: EffectNumber(usize::try_from(effect_number)?),
        request: row.get("request"),
    })
}

impl waymark_action_effect_reconciler_backend::RecordActionCallRequests for PostgresBackend {
    type Error = error::RecordError;

    #[obs]
    #[function_name::named]
    async fn record_action_call_requests(
        &self,
        now: DateTime<Utc>,
        lock: ActionCallRequestLock<uuid::Uuid, DateTime<Utc>>,
        records: NESlice<'_, Submission<InstanceId>>,
    ) -> Result<NEVec<RecordingStatus>, Self::Error> {
        let mut generations = Vec::with_capacity(records.len().get());
        let mut vm_ids = Vec::with_capacity(records.len().get());
        let mut promise_state_ids = Vec::with_capacity(records.len().get());
        let mut effect_numbers = Vec::with_capacity(records.len().get());
        let mut requests = Vec::with_capacity(records.len().get());
        for submission in records.iter() {
            generations.push(submission.generation);
            let record = &submission.record;
            vm_ids.push(record.vm_id);
            promise_state_ids.push(
                i64::try_from(record.promise_state_id.to_raw()).map_err(Self::Error::OutOfRange)?,
            );
            effect_numbers
                .push(i64::try_from(record.effect_number.0).map_err(Self::Error::OutOfRange)?);
            requests.push(record.request.clone());
        }

        Self::count_query(&self.query_counts, "insert:action_call_requests");
        Self::count_batch_size(
            &self.batch_size_counts,
            "insert:action_call_requests",
            vm_ids.len(),
        );
        let rows = sqlx::query(
            r#"
            -- An acknowledgement removes the completion that suppresses a
            -- replay. Hold the generation stable until the insert commits.
            WITH locked AS MATERIALIZED (
                SELECT vm_id, generation
                FROM vm_runtime_snapshots
                WHERE vm_id = ANY($1::uuid[])
                ORDER BY vm_id
                FOR SHARE
            ), inserted AS (
                INSERT INTO action_call_requests
                    (vm_id, promise_state_id, effect_number, request,
                     locked_by, lock_expires_at, lock_nonce)
                SELECT t.vm_id, t.promise_state_id, t.effect_number, t.request,
                       $5, NOW() + ($6 * interval '1 microsecond'), $7
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[], $4::bytea[], $8::bigint[])
                    WITH ORDINALITY AS t(vm_id, promise_state_id, effect_number, request, generation, position)
                JOIN locked USING (vm_id, generation)
                -- A replay can race the trigger moving a request to completions.
                -- Inspect both at one statement snapshot. ON CONFLICT alone can
                -- wait for the trigger's DELETE and then reinsert the request.
                WHERE NOT EXISTS (
                    SELECT FROM action_call_requests r
                    WHERE (r.vm_id, r.promise_state_id) = (t.vm_id, t.promise_state_id)
                ) AND NOT EXISTS (
                    SELECT FROM action_call_completions c
                    WHERE (c.vm_id, c.promise_state_id) = (t.vm_id, t.promise_state_id)
                )
                -- Canonical lock order: replayed keys contend on existing
                -- rows through the conflict arbiter, so insert in primary
                -- key order like every other multi-row writer on the
                -- trigger-swept tables.
                ORDER BY t.vm_id, t.promise_state_id, t.position
                ON CONFLICT (vm_id, promise_state_id) DO NOTHING
                RETURNING vm_id, promise_state_id
            )
            SELECT l.vm_id, l.generation, i.promise_state_id
            FROM locked l LEFT JOIN inserted i USING (vm_id)
            "#,
        )
        .bind(&vm_ids)
        .bind(&promise_state_ids)
        .bind(&effect_numbers)
        .bind(&requests)
        .bind(lock.owner)
        .bind(crate::remaining_micros(now, lock.expires_at))
        .bind(nonce_column(lock.nonce))
        .bind(&generations)
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "insert:action_call_requests"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        // The common case needs no per-key maps. A locked VM with no
        // insertion contributes one row with a null promise id.
        if rows.len() == vm_ids.len()
            && rows
                .iter()
                .all(|row| row.get::<Option<i64>, _>("promise_state_id").is_some())
        {
            return Ok(NEVec::from_elem(RecordingStatus::Recorded, records.len()));
        }

        let mut current = HashMap::with_capacity(rows.len());
        let mut inserted = HashSet::with_capacity(rows.len());
        for row in rows {
            let vm_id: InstanceId = row.get("vm_id");
            current.insert(vm_id, row.get::<i64, _>("generation"));
            if let Some(promise) = row.get::<Option<i64>, _>("promise_state_id") {
                inserted.insert((vm_id, promise));
            }
        }

        // Two generations can submit the same key in one batch. Only the first
        // current submission may consume its insertion and dispatch the call.
        let mut statuses = NEVec::from_elem(RecordingStatus::AlreadyRecorded, records.len());
        let mut conflicted_vm_ids = Vec::new();
        let mut conflicted_promise_state_ids = Vec::new();
        let mut conflicted_effect_numbers = Vec::new();
        let mut conflicted_requests = Vec::new();
        for (index, vm_id) in vm_ids.iter().enumerate() {
            if current.get(vm_id) != Some(&generations[index]) {
                statuses[index] = RecordingStatus::Superseded;
                continue;
            }
            if inserted.remove(&(*vm_id, promise_state_ids[index])) {
                statuses[index] = RecordingStatus::Recorded;
                continue;
            }
            conflicted_vm_ids.push(*vm_id);
            conflicted_promise_state_ids.push(promise_state_ids[index]);
            conflicted_effect_numbers.push(effect_numbers[index]);
            conflicted_requests.push(requests[index].clone());
        }
        if conflicted_vm_ids.is_empty() {
            return Ok(statuses);
        }

        Self::count_query(&self.query_counts, "select:action_call_requests_divergence");
        let divergent = sqlx::query(
            r#"
            SELECT t.vm_id, t.promise_state_id
            FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[], $4::bytea[])
                AS t(vm_id, promise_state_id, effect_number, request)
            LEFT JOIN action_call_requests existing
                USING (vm_id, promise_state_id)
            LEFT JOIN action_call_completions completed
                USING (vm_id, promise_state_id)
            WHERE (existing.effect_number, existing.request) <> (t.effect_number, t.request)
               OR completed.effect_number <> t.effect_number
            "#,
        )
        .bind(&conflicted_vm_ids)
        .bind(&conflicted_promise_state_ids)
        .bind(&conflicted_effect_numbers)
        .bind(&conflicted_requests)
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "select:action_call_requests_divergence"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        let mut divergent_keys = Vec::new();
        for row in &divergent {
            let promise_state_id: i64 = row.get("promise_state_id");
            divergent_keys.push(ActionCallRequestKey {
                vm_id: row.get("vm_id"),
                promise_state_id: PromiseStateId::from_raw(
                    usize::try_from(promise_state_id).map_err(Self::Error::OutOfRange)?,
                ),
            });
        }

        if let Some(keys) = NEVec::try_from_vec(divergent_keys) {
            return Err(Self::Error::DivergentPayload(keys));
        }
        Ok(statuses)
    }
}

impl waymark_action_effect_reconciler_backend::LockActionCallRequests for PostgresBackend {
    type Error = error::LockError;

    #[obs]
    #[function_name::named]
    async fn lock_action_call_requests<'a>(
        &'a self,
        now: DateTime<Utc>,
        lock: ActionCallRequestLock<uuid::Uuid, DateTime<Utc>>,
        vm_ids: NESlice<'a, InstanceId>,
    ) -> Result<NEVec<PerVmActionCallRequestLockingOutcome<InstanceId>>, Self::Error> {
        Self::count_query(&self.query_counts, "update:action_call_requests_lock");
        Self::count_batch_size(
            &self.batch_size_counts,
            "update:action_call_requests_lock",
            vm_ids.len().get(),
        );
        let locked_rows = sqlx::query(
            r#"
            -- Canonical lock order: take every target row lock in
            -- primary key order before mutating, so multi-row writers
            -- can never deadlock with each other on overlapping sets.
            -- The FOR UPDATE requalifies the predicate on the current
            -- row version after a lock wait, so a row renewed while we
            -- waited correctly drops out.
            WITH locked AS MATERIALIZED (
                SELECT r.vm_id, r.promise_state_id
                FROM action_call_requests r
                WHERE r.vm_id = ANY($1)
                    AND (r.locked_by IS NULL OR r.lock_expires_at <= NOW())
                ORDER BY r.vm_id, r.promise_state_id
                FOR UPDATE
            )
            UPDATE action_call_requests r
            SET locked_by = $2,
                lock_expires_at = NOW() + ($3 * interval '1 microsecond'),
                lock_nonce = $4
            FROM locked l
            WHERE r.vm_id = l.vm_id AND r.promise_state_id = l.promise_state_id
            RETURNING r.vm_id, r.promise_state_id, r.effect_number, r.request
            "#,
        )
        .bind(vm_ids.as_ref())
        .bind(lock.owner)
        .bind(crate::remaining_micros(now, lock.expires_at))
        .bind(nonce_column(lock.nonce))
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "update:action_call_requests_lock"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        Self::count_query(
            &self.query_counts,
            "select:action_call_requests_held_elsewhere",
        );
        // Every row of the VMs, with whether this owner holds it and under
        // which lock; the rows this call just locked are subtracted below.
        // A row unlocked since the lock statement reads as held elsewhere,
        // the bucket that keeps the caller watching.
        let held_rows = sqlx::query(
            r#"
            SELECT vm_id, promise_state_id, lock_nonce,
                   locked_by IS NOT DISTINCT FROM $2 AS held_by_this_owner
            FROM action_call_requests
            WHERE vm_id = ANY($1)
            "#,
        )
        .bind(vm_ids.as_ref())
        .bind(lock.owner)
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "select:action_call_requests_held_elsewhere"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        // Group the flat row sets into one outcome per input VM, in input
        // order; VMs with no rows keep their (empty, no-op) outcome.
        let mut outcomes: NEVec<PerVmActionCallRequestLockingOutcome<InstanceId>> = vm_ids
            .nonempty_iter()
            .map(|vm_id| PerVmActionCallRequestLockingOutcome {
                vm_id: *vm_id,
                locked: Vec::new(),
                held_elsewhere: Vec::new(),
                held_by_this_owner: Vec::new(),
            })
            .collect();
        let index_of: std::collections::HashMap<InstanceId, usize> = vm_ids
            .iter()
            .enumerate()
            .map(|(index, vm_id)| (*vm_id, index))
            .collect();

        let mut locked_keys: std::collections::HashSet<ActionCallRequestKey<InstanceId>> =
            std::collections::HashSet::new();
        for row in &locked_rows {
            let record = record_from_row(row).map_err(Self::Error::OutOfRange)?;
            locked_keys.insert(ActionCallRequestKey {
                vm_id: record.vm_id,
                promise_state_id: record.promise_state_id,
            });
            let index = *index_of
                .get(&record.vm_id)
                .expect("every returned row belongs to an input vm");
            outcomes[index].locked.push(record);
        }

        for row in &held_rows {
            let vm_id: InstanceId = row.get("vm_id");
            let promise_state_id: i64 = row.get("promise_state_id");
            let held_by_this_owner: bool = row.get("held_by_this_owner");
            let key = ActionCallRequestKey {
                vm_id,
                promise_state_id: PromiseStateId::from_raw(
                    usize::try_from(promise_state_id).map_err(Self::Error::OutOfRange)?,
                ),
            };
            if locked_keys.contains(&key) {
                continue;
            }

            let index = *index_of
                .get(&vm_id)
                .expect("every returned row belongs to an input vm");
            if held_by_this_owner {
                let lock_nonce: i64 = row
                    .get::<Option<i64>, _>("lock_nonce")
                    .expect("a locked row carries its lock's nonce (paired by CHECK)");
                outcomes[index]
                    .held_by_this_owner
                    .push(ActionCallRequestLockId {
                        request: key,
                        nonce: nonce_from_column(lock_nonce),
                    });
            } else {
                outcomes[index].held_elsewhere.push(key);
            }
        }

        Ok(outcomes)
    }
}

impl waymark_action_effect_reconciler_backend::RenewActionCallRequestLocks for PostgresBackend {
    type Error = error::RenewError;

    #[obs]
    #[function_name::named]
    async fn renew_action_call_request_locks(
        &self,
        now: DateTime<Utc>,
        owner: &uuid::Uuid,
        expires_at: DateTime<Utc>,
        lock_ids: NESlice<'_, ActionCallRequestLockId<InstanceId>>,
    ) -> Result<NEVec<ActionCallRequestLockRenewal<InstanceId>>, Self::Error> {
        let columns = lock_id_columns(lock_ids.iter()).map_err(Self::Error::OutOfRange)?;

        Self::count_query(&self.query_counts, "update:action_call_requests_renew");
        Self::count_batch_size(
            &self.batch_size_counts,
            "update:action_call_requests_renew",
            columns.vm_ids.len(),
        );
        // One statement: extend the expiry where the row still holds the
        // very lock, and report every input lock's state as of this
        // statement.  The per-lock row set (matched via the left join)
        // tells the caller which rows are gone entirely (their completion
        // was recorded, or the VM was purged) and which hold another lock.
        let rows = sqlx::query(
            r#"
            WITH input(vm_id, promise_state_id, lock_nonce) AS (
                SELECT * FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
            ),
            -- Canonical lock order: take every target row lock in
            -- primary key order before mutating, so multi-row writers
            -- can never deadlock with each other on overlapping sets.
            -- The lock predicate lives here — a row is renewed only
            -- while it holds the very lock being renewed, so the update
            -- needs no re-check.  FOR UPDATE is stronger than the FOR NO KEY
            -- UPDATE a plain UPDATE takes implicitly; nothing references
            -- these tables by foreign key (0020 rejects them), so
            -- nothing can newly block — revisit the strength if an FK
            -- ever appears.
            locked AS MATERIALIZED (
                SELECT r.vm_id, r.promise_state_id
                FROM action_call_requests r
                JOIN input i
                    ON r.vm_id = i.vm_id AND r.promise_state_id = i.promise_state_id
                WHERE r.locked_by = $4 AND r.lock_nonce = i.lock_nonce
                ORDER BY r.vm_id, r.promise_state_id
                FOR UPDATE OF r
            ),
            renewed AS (
                UPDATE action_call_requests r
                SET lock_expires_at = NOW() + ($5 * interval '1 microsecond')
                FROM locked l
                WHERE r.vm_id = l.vm_id
                    AND r.promise_state_id = l.promise_state_id
                RETURNING r.vm_id, r.promise_state_id
            )
            SELECT i.vm_id, i.promise_state_id, i.lock_nonce,
                   (n.vm_id IS NOT NULL) AS renewed,
                   (e.vm_id IS NOT NULL) AS present
            FROM input i
            LEFT JOIN renewed n
                ON n.vm_id = i.vm_id AND n.promise_state_id = i.promise_state_id
            LEFT JOIN action_call_requests e
                ON e.vm_id = i.vm_id AND e.promise_state_id = i.promise_state_id
            "#,
        )
        .bind(&columns.vm_ids)
        .bind(&columns.promise_state_ids)
        .bind(&columns.lock_nonces)
        .bind(owner)
        .bind(crate::remaining_micros(now, expires_at))
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "update:action_call_requests_renew"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        let mut renewals = Vec::with_capacity(rows.len());
        let mut unrenewed_but_present = Vec::new();
        for row in &rows {
            let lock_id = lock_id_from_row(row).map_err(Self::Error::OutOfRange)?;
            if row.get::<bool, _>("renewed") {
                renewals.push(ActionCallRequestLockRenewal {
                    lock_id,
                    status: ActionCallRequestLockRenewalStatus::Renewed,
                });
            } else if row.get::<bool, _>("present") {
                unrenewed_but_present.push(lock_id);
            } else {
                renewals.push(ActionCallRequestLockRenewal {
                    lock_id,
                    status: ActionCallRequestLockRenewalStatus::Missing,
                });
            }
        }

        // `present` above comes from the renewal statement's snapshot,
        // which may predate a concurrent completion's row removal — the
        // update then skips the deleted row while the snapshot still shows
        // it, which must NOT read as the lock being gone.  Classify these
        // locks from a fresh read instead: gone means the completion won
        // (`Missing`), the very lock still on the row means the extension
        // went unconfirmed this pass (`Unconfirmed`), another lock of ours
        // on the row is `Relocked`, and only a different owner on the
        // current row is a real `HeldElsewhere`.
        if let Some(unverified) = NESlice::try_from_slice(&unrenewed_but_present) {
            let columns = lock_id_columns(unverified.iter()).map_err(Self::Error::OutOfRange)?;

            Self::count_query(&self.query_counts, "select:action_call_requests_verify");
            let verify_rows = sqlx::query(
                r#"
                SELECT i.vm_id, i.promise_state_id, i.lock_nonce,
                       (r.vm_id IS NOT NULL) AS present,
                       r.locked_by,
                       r.lock_nonce AS row_lock_nonce
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS i(vm_id, promise_state_id, lock_nonce)
                LEFT JOIN action_call_requests r
                    ON r.vm_id = i.vm_id AND r.promise_state_id = i.promise_state_id
                "#,
            )
            .bind(&columns.vm_ids)
            .bind(&columns.promise_state_ids)
            .bind(&columns.lock_nonces)
            .fetch_all(&self.pool)
            .timed(crate::query_timing_histogram!(
                "select:action_call_requests_verify"
            ))
            .await
            .map_err(Self::Error::Sqlx)?;

            for row in &verify_rows {
                let lock_id = lock_id_from_row(row).map_err(Self::Error::OutOfRange)?;
                let status = if !row.get::<bool, _>("present") {
                    ActionCallRequestLockRenewalStatus::Missing
                } else {
                    let row_lock_nonce = row
                        .get::<Option<i64>, _>("row_lock_nonce")
                        .map(nonce_from_column);
                    match row.get::<Option<uuid::Uuid>, _>("locked_by") {
                        Some(locked_by) if locked_by == *owner => {
                            if row_lock_nonce == Some(lock_id.nonce) {
                                ActionCallRequestLockRenewalStatus::Unconfirmed
                            } else {
                                ActionCallRequestLockRenewalStatus::Relocked
                            }
                        }
                        // A row we no longer own — relocked by another
                        // owner, or unlocked and up for relocking by
                        // anyone. Either way our authorization is gone.
                        Some(_) | None => ActionCallRequestLockRenewalStatus::HeldElsewhere,
                    }
                };
                renewals.push(ActionCallRequestLockRenewal { lock_id, status });
            }
        }

        Ok(NEVec::try_from_vec(renewals)
            .expect("the input keys are non-empty and each yields one row"))
    }
}

impl waymark_action_effect_reconciler_backend::UnlockActionCallRequests for PostgresBackend {
    type Error = error::UnlockError;

    #[obs]
    #[function_name::named]
    async fn unlock_action_call_requests(
        &self,
        owner: &uuid::Uuid,
        lock_ids: NESlice<'_, ActionCallRequestLockId<InstanceId>>,
    ) -> Result<(), Self::Error> {
        let columns = lock_id_columns(lock_ids.iter()).map_err(Self::Error::OutOfRange)?;

        Self::count_query(&self.query_counts, "update:action_call_requests_unlock");
        Self::count_batch_size(
            &self.batch_size_counts,
            "update:action_call_requests_unlock",
            columns.vm_ids.len(),
        );
        sqlx::query(
            r#"
            -- Canonical lock order: see the renewal statement.  The nonce
            -- pins the unlock to the lock it was issued for: a lock the
            -- owner took on the row since carries another one.
            WITH locked AS MATERIALIZED (
                SELECT r.vm_id, r.promise_state_id
                FROM action_call_requests r
                JOIN UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS d(vm_id, promise_state_id, lock_nonce)
                    ON r.vm_id = d.vm_id AND r.promise_state_id = d.promise_state_id
                WHERE r.locked_by = $4 AND r.lock_nonce = d.lock_nonce
                ORDER BY r.vm_id, r.promise_state_id
                FOR UPDATE OF r
            )
            UPDATE action_call_requests r
            SET locked_by = NULL, lock_expires_at = NULL, lock_nonce = NULL
            FROM locked l
            WHERE r.vm_id = l.vm_id
                AND r.promise_state_id = l.promise_state_id
            "#,
        )
        .bind(&columns.vm_ids)
        .bind(&columns.promise_state_ids)
        .bind(&columns.lock_nonces)
        .bind(owner)
        .execute(&self.pool)
        .timed(crate::query_timing_histogram!(
            "update:action_call_requests_unlock"
        ))
        .await
        .map_err(Self::Error::Sqlx)?;

        Ok(())
    }
}
