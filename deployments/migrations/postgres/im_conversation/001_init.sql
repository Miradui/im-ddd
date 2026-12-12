-- im_conversation: Conversation & Sync bounded context schema

CREATE TABLE IF NOT EXISTS user_conversations (
    user_id          BIGINT       NOT NULL,
    conversation_id  VARCHAR(64)  NOT NULL,
    conv_type        SMALLINT     NOT NULL, -- 1=Single, 2=Group
    fanout_mode      SMALLINT     NOT NULL DEFAULT 1, -- 1=WriteFanout, 2=ReadFanout
    peer_id          BIGINT       NOT NULL DEFAULT 0,
    read_seq         BIGINT       NOT NULL DEFAULT 0,
    max_seq          BIGINT       NOT NULL DEFAULT 0, -- Maintained in WriteFanout mode
    min_visible_seq  BIGINT       NOT NULL DEFAULT 0, -- Clear-history watermark
    unread_count     INT          NOT NULL DEFAULT 0,
    is_pinned        BOOLEAN      NOT NULL DEFAULT FALSE,
    is_muted         BOOLEAN      NOT NULL DEFAULT FALSE,
    draft            TEXT         NOT NULL DEFAULT '',
    last_msg_id      BIGINT       NOT NULL DEFAULT 0,
    last_msg_preview VARCHAR(512) NOT NULL DEFAULT '',
    last_msg_at      TIMESTAMPTZ  NULL,
    sync_version     BIGINT       NOT NULL, -- Per-user incremental version for SyncConversations
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, conversation_id)
);

CREATE INDEX IF NOT EXISTS idx_user_conv_sync ON user_conversations (user_id, sync_version);
CREATE INDEX IF NOT EXISTS idx_user_conv_sort ON user_conversations (user_id, is_pinned DESC, last_msg_at DESC);

-- Shared metadata for large-group read-fanout (single row per group)
CREATE TABLE IF NOT EXISTS group_timeline_meta (
    conversation_id  VARCHAR(64)  PRIMARY KEY,
    max_seq          BIGINT       NOT NULL DEFAULT 0,
    last_msg_id      BIGINT       NOT NULL DEFAULT 0,
    last_msg_preview VARCHAR(512) NOT NULL DEFAULT '',
    last_msg_at      TIMESTAMPTZ  NULL,
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Transactional Outbox
CREATE TABLE IF NOT EXISTS outbox_events (
    id            BIGSERIAL    PRIMARY KEY,
    event_id      UUID         NOT NULL UNIQUE,
    topic         VARCHAR(128) NOT NULL,
    partition_key VARCHAR(128) NOT NULL,
    event_type    VARCHAR(128) NOT NULL,
    payload       BYTEA        NOT NULL,
    status        SMALLINT     NOT NULL DEFAULT 0, -- 0=PENDING, 1=SENT, 2=FAILED
    retry_count   INT          NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    sent_at       TIMESTAMPTZ  NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events (id) WHERE status = 0;

-- Consumer idempotency deduplication
CREATE TABLE IF NOT EXISTS consumed_events (
    event_id       UUID         NOT NULL,
    consumer_group VARCHAR(128) NOT NULL,
    consumed_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, consumer_group)
);
