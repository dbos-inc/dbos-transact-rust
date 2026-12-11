-- Migration 135: Index the workflows awaiting archival, so each application's
-- archiver scans its own rows in completion order. Empty unless archiving is
-- configured. Online.

CREATE INDEX {{concurrently}} IF NOT EXISTS "idx_workflow_status_archive_pending" ON {{schema}}."workflow_status" ("application_name", "completed_at", "workflow_uuid") WHERE "archive_pending" IS TRUE;
