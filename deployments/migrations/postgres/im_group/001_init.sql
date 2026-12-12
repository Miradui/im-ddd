-- im_group: Group bounded context schema

CREATE TABLE IF NOT EXISTS groups (
    group_id     BIGINT       PRIMARY KEY,
    name         VARCHAR(128) NOT NULL,
    avatar       VARCHAR(512) NOT NULL DEFAULT '',
    owner_id     BIGINT       NOT NULL,
    member_count INT          NOT NULL DEFAULT 0,
    max_members  INT          NOT NULL DEFAULT 500,
    fanout_mode  SMALLINT     NOT NULL DEFAULT 1, -- 1=WriteFanout, 2=ReadFanout
    mute_all     BOOLEAN      NOT NULL DEFAULT FALSE,
    status       SMALLINT     NOT NULL DEFAULT 1, -- 1=Active, 2=Dismissed
    version      BIGINT       NOT NULL DEFAULT 1,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id    BIGINT      NOT NULL,
    user_id     BIGINT      NOT NULL,
    role        SMALLINT    NOT NULL DEFAULT 1, -- 1=Member, 2=Admin, 3=Owner
    muted_until TIMESTAMPTZ NULL,
    join_seq    BIGINT      NOT NULL DEFAULT 0,
    status      SMALLINT    NOT NULL DEFAULT 1, -- 1=Active, 2=Left, 3=Kicked
    joined_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_group_members_user_status ON group_members (user_id, status);
CREATE INDEX IF NOT EXISTS idx_group_members_group_status ON group_members (group_id, status);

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
