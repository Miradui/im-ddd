-- Keep projected mode independent of a message's send-time routing hint.
ALTER TABLE group_timeline_meta
    ADD COLUMN IF NOT EXISTS fanout_mode SMALLINT CHECK (fanout_mode IN (1, 2)),
    ADD COLUMN IF NOT EXISTS fanout_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS revision BIGINT NOT NULL DEFAULT 0;

-- Count timeline changes since this member's last personal update. A fast
-- personal clock must not raise other members' cursors.
ALTER TABLE user_conversations
    ADD COLUMN IF NOT EXISTS group_revision BIGINT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_group_conversation_members
    ON user_conversations (conversation_id, user_id) WHERE conv_type = 2;

CREATE TABLE IF NOT EXISTS group_member_versions (
    conversation_id VARCHAR(64) NOT NULL,
    user_id BIGINT NOT NULL,
    group_version BIGINT NOT NULL,
    active BOOLEAN NOT NULL,
    self_read_seq BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (conversation_id, user_id)
);

-- A legacy message could overwrite every member's mode. NULL forces one
-- authoritative directory reconciliation, even for unanimous legacy rows.
-- Never copy a member's private settings timestamp into the shared cursor.
INSERT INTO group_timeline_meta
    (conversation_id, max_seq, last_msg_id, last_msg_preview, last_msg_at, updated_at)
SELECT DISTINCT ON (conversation_id)
    conversation_id, max_seq, last_msg_id, last_msg_preview, last_msg_at, 'epoch'::TIMESTAMPTZ
FROM user_conversations WHERE conv_type = 2
ORDER BY conversation_id, max_seq DESC, sync_version DESC, user_id
ON CONFLICT (conversation_id) DO NOTHING;
