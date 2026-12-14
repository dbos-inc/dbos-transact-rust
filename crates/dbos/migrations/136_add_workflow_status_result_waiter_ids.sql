-- Migration 136: Add result_waiter_ids to workflow_status, the workflows
-- SUSPENDED awaiting this one's result, so completing it can find and wake
-- them. A nullable column with a NULL default is catalog-only, so no
-- CONCURRENTLY is needed.

ALTER TABLE {{schema}}."workflow_status" ADD COLUMN IF NOT EXISTS "result_waiter_ids" TEXT[] DEFAULT NULL;
