-- Migration 126: Add suspend_key to workflow_status, the topic a SUSPENDED
-- receive waits on, so a send on that topic can find the workflow and wake it.
-- A nullable column with a NULL default is catalog-only, so no CONCURRENTLY is
-- needed.

ALTER TABLE {{schema}}."workflow_status" ADD COLUMN IF NOT EXISTS "suspend_key" TEXT DEFAULT NULL;
