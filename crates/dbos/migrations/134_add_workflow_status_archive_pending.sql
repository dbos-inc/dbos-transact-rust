-- Migration 134: Add archive_pending to workflow_status, set with completed_at
-- while workflow archiving is configured and cleared once the workflow is
-- archived. A nullable column with a NULL default is catalog-only, so no
-- CONCURRENTLY is needed.

ALTER TABLE {{schema}}."workflow_status" ADD COLUMN IF NOT EXISTS "archive_pending" BOOLEAN DEFAULT NULL;
