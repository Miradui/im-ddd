-- im_media: Media asset bounded context schema

CREATE TABLE IF NOT EXISTS media_assets (
    media_id    VARCHAR(64)  PRIMARY KEY,
    uploader_id BIGINT       NOT NULL,
    kind        VARCHAR(32)  NOT NULL, -- image, voice, file
    object_key  VARCHAR(512) NOT NULL,
    sha256      VARCHAR(64)  NOT NULL DEFAULT '',
    mime_type   VARCHAR(128) NOT NULL DEFAULT '',
    size_bytes  BIGINT       NOT NULL DEFAULT 0,
    meta_json   JSONB        NOT NULL DEFAULT '{}'::jsonb,
    status      SMALLINT     NOT NULL DEFAULT 0, -- 0=Pending, 1=Ready, 2=Deleted
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_media_assets_sha256 ON media_assets (sha256);
CREATE INDEX IF NOT EXISTS idx_media_assets_uploader ON media_assets (uploader_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_media_assets_object_key ON media_assets (object_key);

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
