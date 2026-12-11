-- Migration 133: Default workflow_input.retention_timestamp to
-- clock_timestamp(), when the row is written, rather than now(), when its
-- transaction began. An input follows its status row, so this keeps an input
-- written through the default from being stamped before its workflow's
-- created_at, which migration 132 moved to statement time.

ALTER TABLE {{schema}}."workflow_input"
    ALTER COLUMN "retention_timestamp" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint;
