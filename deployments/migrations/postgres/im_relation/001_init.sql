-- im_relation: Relationship bounded context schema

CREATE TABLE IF NOT EXISTS friend_requests (
    id         BIGINT       PRIMARY KEY,
    from_uid   BIGINT       NOT NULL,
    to_uid     BIGINT       NOT NULL,
    status     SMALLINT     NOT NULL DEFAULT 0, -- 0=Pending, 1=Accepted, 2=Rejected, 3=Expired
    message    VARCHAR(255) NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_friend_requests_to_status ON friend_requests (to_uid, status);
CREATE INDEX IF NOT EXISTS idx_friend_requests_from_to ON friend_requests (from_uid, to_uid);

CREATE TABLE IF NOT EXISTS contact_relations (
    owner_id   BIGINT       NOT NULL,
    peer_id    BIGINT       NOT NULL,
    is_friend  BOOLEAN      NOT NULL DEFAULT FALSE,
    is_blocked BOOLEAN      NOT NULL DEFAULT FALSE,
    remark     VARCHAR(128) NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (owner_id, peer_id)
);

CREATE INDEX IF NOT EXISTS idx_contact_relations_owner_friend ON contact_relations (owner_id) WHERE is_friend = TRUE;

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
