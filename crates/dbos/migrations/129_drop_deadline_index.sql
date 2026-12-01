-- Migration 129: Drop idx_workflow_status_deadline, which migration 128's v2
-- supersedes. Online.

DROP INDEX {{concurrently}} IF EXISTS {{schema}}."idx_workflow_status_deadline";
