-- Migration 132 (tail, every dialect): default workflow_status.created_at and
-- updated_at to clock_timestamp(), when the row is written, rather than now(),
-- when its transaction began. Follows the Postgres-only search_path tail, so
-- the statements run in the same order on every database that shares the
-- schema. Changing a default rewrites no rows, so no CONCURRENTLY is needed.

ALTER TABLE {{schema}}."workflow_status"
    ALTER COLUMN "created_at" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint,
    ALTER COLUMN "updated_at" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint;
