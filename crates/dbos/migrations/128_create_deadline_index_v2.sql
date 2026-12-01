-- Migration 128: Migration 122's deadline index, with a predicate that also
-- covers SUSPENDED workflows, so the workflow-timeout sweep reaches those
-- through it too. The predicate's status list has to match the sweep's
-- literals for the planner to use the index. Online.

CREATE INDEX {{concurrently}} IF NOT EXISTS "idx_workflow_status_deadline_v2" ON {{schema}}."workflow_status" ("workflow_deadline_epoch_ms") WHERE "status" IN ('ENQUEUED', 'PENDING', 'DELAYED', 'SUSPENDED') AND "workflow_deadline_epoch_ms" IS NOT NULL;
