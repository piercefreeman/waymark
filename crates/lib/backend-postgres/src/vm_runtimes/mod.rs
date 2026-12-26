//! Postgres backend for VM runtime snapshot persistence.

pub mod error;

#[cfg(test)]
mod tests;

use sqlx::Row;
use waymark_ids::{InstanceId, WorkflowVersionId};
use waymark_observability::obs;
use waymark_timed_future::TimedFutureExt as _;

use crate::PostgresBackend;

impl waymark_state_vm_runtimes_backend::HasVmId for PostgresBackend {
    type VmId = InstanceId;
}

impl waymark_state_vm_runtimes_backend::HasExecutableId for PostgresBackend {
    type ExecutableId = WorkflowVersionId;
}

impl waymark_state_vm_runtimes_backend::StoreSnapshots for PostgresBackend {
    type Error = error::StoreSnapshotsError;

    #[obs]
    #[function_name::named]
    async fn store_snapshots<'a>(
        &'a self,
        snapshots: &'a [waymark_state_vm_runtimes_backend::StoreSnapshotsItem<'a, InstanceId>],
    ) -> Result<std::collections::HashSet<InstanceId>, Self::Error> {
        Self::count_query(&self.query_counts, "update:vm_runtime_snapshots_snapshot");
        Self::count_batch_size(
            &self.batch_size_counts,
            "update:vm_runtime_snapshots_snapshot",
            snapshots.len(),
        );

        let mut vm_ids = Vec::with_capacity(snapshots.len());
        let mut generations = Vec::with_capacity(snapshots.len());
        let mut blobs: Vec<&[u8]> = Vec::with_capacity(snapshots.len());
        for item in snapshots {
            vm_ids.push(*item.vm_id);
            generations.push(item.generation);
            blobs.push(item.snapshot);
        }

        // Check the generation on the locked row, including when we waited
        // for a concurrent revival. Only stale writers need a response row.
        let stale = sqlx::query_scalar(
            r#"
            WITH locked AS MATERIALIZED (
                SELECT s.vm_id, s.generation = b.generation AS current_generation
                FROM vm_runtime_snapshots s
                JOIN UNNEST($1::uuid[], $3::bigint[]) AS b(vm_id, generation)
                    ON s.vm_id = b.vm_id
                ORDER BY s.vm_id
                FOR UPDATE OF s
            ), stored AS (
                UPDATE vm_runtime_snapshots AS s
                SET snapshot = b.snapshot, updated_at = NOW()
                FROM UNNEST($1::uuid[], $2::bytea[]) AS b(vm_id, snapshot)
                JOIN locked l ON l.vm_id = b.vm_id
                WHERE s.vm_id = b.vm_id AND l.current_generation
            )
            SELECT vm_id FROM locked WHERE NOT current_generation
            "#,
        )
        .bind(&vm_ids)
        .bind(&blobs)
        .bind(&generations)
        .fetch_all(&self.pool)
        .timed(crate::query_timing_histogram!(
            "update:vm_runtime_snapshots_snapshot"
        ))
        .await
        .map_err(error::StoreSnapshotsError::Sqlx)?;

        Ok(stale.into_iter().collect())
    }
}

impl waymark_state_vm_runtimes_backend::LoadForRevive for PostgresBackend {
    type Error = error::LoadForReviveError;

    #[obs]
    #[function_name::named]
    async fn load_for_revive<'a>(
        &'a self,
        vm_id: &'a InstanceId,
    ) -> Result<waymark_state_vm_runtimes_backend::RevivePayload<WorkflowVersionId>, Self::Error>
    {
        Self::count_query(&self.query_counts, "update:vm_runtime_snapshots_for_revive");
        let row = sqlx::query(
            r#"
            UPDATE vm_runtime_snapshots
            SET generation = nextval('vm_runtime_generation')
            WHERE vm_id = $1
            RETURNING snapshot, executable_id, generation
            "#,
        )
        .bind(vm_id)
        .fetch_optional(&self.pool)
        .timed(crate::query_timing_histogram!(
            "update:vm_runtime_snapshots_for_revive"
        ))
        .await
        .map_err(error::LoadForReviveError::Sqlx)?
        .ok_or(error::LoadForReviveError::NotFound(*vm_id))?;

        let snapshot: Vec<u8> = row.get("snapshot");
        let executable_id: WorkflowVersionId = row.get("executable_id");

        Ok(waymark_state_vm_runtimes_backend::RevivePayload {
            generation: row.get("generation"),
            snapshot,
            executable_id,
        })
    }
}
