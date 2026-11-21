-- Migration 130: Rewrite send_message so it also wakes a SUSPENDED receive
-- waiting on the message's topic, in the same transaction as the insert. The
-- status is tested in SET, not WHERE, so the planner probes the primary key
-- rather than scanning migration 127's index over suspended rows.
--
-- The argument types are migration 14's, but a database may carry the fourth
-- parameter under another name (idempotency_key rather than message_id), and
-- CREATE OR REPLACE cannot rename an input parameter. So the function is
-- dropped and created again, which leaves it named message_id on every
-- database. Dropping it resets its owner and grants, as migration 105 did for
-- enqueue_workflow.

DROP FUNCTION IF EXISTS {{schema}}.send_message(TEXT, JSON, TEXT, TEXT);

CREATE FUNCTION {{schema}}.send_message(
    destination_id TEXT,
    message JSON,
    topic TEXT DEFAULT NULL,
    message_id TEXT DEFAULT NULL
) RETURNS VOID AS $$
DECLARE
    v_topic TEXT := COALESCE(topic, '__null__topic__');
    v_message_id TEXT := COALESCE(message_id, gen_random_uuid()::TEXT);
BEGIN
    INSERT INTO {{schema}}.notifications (
        destination_uuid, topic, message, message_uuid, serialization
    ) VALUES (
        destination_id, v_topic, message, v_message_id, 'portable_json'
    )
    ON CONFLICT (message_uuid) DO NOTHING;
    UPDATE {{schema}}.workflow_status
    -- Status is tested in SET, not WHERE, so the planner cannot scan idx_workflow_status_suspended.
    SET delay_until_epoch_ms = CASE WHEN status = 'SUSPENDED' THEN 0 ELSE delay_until_epoch_ms END
    WHERE workflow_uuid = destination_id
        AND suspend_key = v_topic;
EXCEPTION
    WHEN foreign_key_violation THEN
        RAISE EXCEPTION 'DBOS non-existent workflow'
            USING DETAIL = format('Destination workflow %s does not exist', destination_id),
                ERRCODE = 'foreign_key_violation';
END;
$$ LANGUAGE plpgsql;
