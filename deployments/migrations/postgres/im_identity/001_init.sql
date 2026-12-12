-- im_identity: Identity & Access bounded context schema

CREATE TABLE IF NOT EXISTS users (
    user_id       BIGINT       PRIMARY KEY,
    username      VARCHAR(64)  NOT NULL UNIQUE,
    phone         VARCHAR(32)  NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    nickname      VARCHAR(128) NOT NULL DEFAULT '',
    avatar        VARCHAR(512) NOT NULL DEFAULT '',
    bio           VARCHAR(255) NOT NULL DEFAULT '',
    status        SMALLINT     NOT NULL DEFAULT 1, -- 1=Active, 2=Disabled
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS device_sessions (
    session_id         VARCHAR(64)  PRIMARY KEY,
    user_id            BIGINT       NOT NULL,
    platform           SMALLINT     NOT NULL, -- 1=Web, 2=iOS, 3=Android, 4=Desktop
    device_id          VARCHAR(128) NOT NULL,
    refresh_token_hash VARCHAR(255) NOT NULL,
    push_token         VARCHAR(255) NOT NULL DEFAULT '',
    revoked            BOOLEAN      NOT NULL DEFAULT FALSE,
    expires_at         TIMESTAMPTZ  NULL,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_device_sessions_user_platform_device UNIQUE (user_id, platform, device_id)
);

CREATE INDEX IF NOT EXISTS idx_device_sessions_user_id ON device_sessions (user_id);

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
