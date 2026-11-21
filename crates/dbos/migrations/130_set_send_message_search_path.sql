-- Migration 130 (Postgres-only tail): re-pin search_path on the recreated
-- send_message, as migration 20 did; dropping the function discarded the
-- setting. Skipped on CockroachDB, which does not support ALTER FUNCTION ...
-- SET.

ALTER FUNCTION {{schema}}.send_message(
    TEXT, JSON, TEXT, TEXT
) SET search_path = pg_catalog, pg_temp;
