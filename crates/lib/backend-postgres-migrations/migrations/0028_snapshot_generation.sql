-- revision: snapshot-generation-1

-- A new driver fences earlier writers, even if a VM id is registered again.
ALTER TABLE vm_runtime_snapshots ADD COLUMN generation BIGINT NOT NULL DEFAULT 0;
CREATE SEQUENCE vm_runtime_generation OWNED BY vm_runtime_snapshots.generation;
