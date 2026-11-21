-- Migration 127: Index SUSPENDED workflows on their wake time, so a pass that
-- resumes the due ones reads just those. Online.

CREATE INDEX {{concurrently}} IF NOT EXISTS "idx_workflow_status_suspended" ON {{schema}}."workflow_status" ("delay_until_epoch_ms") WHERE "status" = 'SUSPENDED';
