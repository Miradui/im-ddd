-- A recall can arrive before any conversation row exists. Keep it across event replays.
-- As in last_msg_id, BIGINT stores the uint64 bit pattern, including the high bit.
CREATE TABLE IF NOT EXISTS message_recalls (
    conversation_id VARCHAR(64) NOT NULL,
    msg_id          BIGINT      NOT NULL CHECK (msg_id <> 0),
    PRIMARY KEY (conversation_id, msg_id)
);
