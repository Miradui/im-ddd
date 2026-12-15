# 04. 通信协议契约与存储模型设计

本篇定义客户端与服务端的长连接二进制帧协议、内部 gRPC 与领域事件 Protobuf 契约、控制面 REST API、PostgreSQL 分域表与 MongoDB 消息集合模型、Redis 数据结构、Kafka Topic 拓扑以及媒体/搜索存储结构。

---

## 1. 客户端长连接协议（WebSocket Binary Frame）

为兼顾跨端调试便利性与未来扩展 Raw TCP/QUIC 接入，长连接统一使用**二进制 Protobuf 封包**（WebSocket `BinaryMessage` 承载完整 `Envelope`；若未来切 Raw TCP，只需在外层加 4 字节 Big-Endian 长度前缀即可零改动复用编解码器）。

### 1.1 通用帧封包（`api/proto/gateway/v1/frame.proto`）

```protobuf
syntax = "proto3";
package im.gateway.v1;

enum Command {
  CMD_UNSPECIFIED        = 0;
  // 连接管理
  CMD_AUTH_REQ           = 1;
  CMD_AUTH_RESP          = 2;
  CMD_PING               = 3;
  CMD_PONG               = 4;
  CMD_KICK_NOTIFY        = 5;

  // 消息收发（推拉结合）
  CMD_SEND_MSG_REQ       = 10;
  CMD_SEND_MSG_ACK       = 11; // ServerAck (含 msg_id + seq)
  CMD_PUSH_MSG           = 12; // 完整消息下推 (单聊/小群/多端自同步)
  CMD_CLIENT_ACK         = 13; // 客户端接收确认
  CMD_SYNC_NOTIFY        = 14; // 大群轻信号通知 (conv_id + max_seq)

  // 会话状态与回执
  CMD_MARK_READ_REQ      = 20;
  CMD_READ_RECEIPT_NOTIFY = 21; // 多端清红点 & 单聊对方已读回执
  CMD_RECALL_NOTIFY      = 22; // 消息撤回实时通知

  // 系统与社交实时通知
  CMD_SYSTEM_NOTIFY      = 30; // 好友申请/群成员变更/禁言等通知
  CMD_PRESENCE_NOTIFY    = 31; // 订阅好友在线状态变更

  CMD_ERROR              = 99;
}

message Frame {
  uint32  version    = 1; // 协议版本，当前为 1
  Command command    = 2;
  string  request_id = 3; // 请求关联 ID，用于 ACK 匹配与链路追踪
  int64   timestamp  = 4; // 毫秒时间戳
  uint32  flags      = 5; // bit0: gzip压缩; bit1: 预留端到端加密
  bytes   payload    = 6; // 对应 Command 的 Protobuf 序列化字节
}
```

### 1.2 核心消息载荷（`api/proto/common/v1/message.proto`）

```protobuf
syntax = "proto3";
package im.common.v1;

enum ConversationType {
  CONV_TYPE_UNSPECIFIED = 0;
  CONV_TYPE_SINGLE      = 1; // 单聊 c2c:<min>_<max>
  CONV_TYPE_GROUP       = 2; // 群聊 grp:<group_id>
}

enum MessageType {
  MSG_TYPE_UNSPECIFIED = 0;
  MSG_TYPE_TEXT        = 1;
  MSG_TYPE_IMAGE       = 2;
  MSG_TYPE_VOICE       = 3;
  MSG_TYPE_FILE        = 4;
  MSG_TYPE_SYSTEM      = 10;
}

message MessagePayload {
  oneof body {
    TextBody   text   = 1;
    ImageBody  image  = 2;
    VoiceBody  voice  = 3;
    FileBody   file   = 4;
    SystemBody system = 5;
  }
}

message TextBody {
  string content = 1;
  repeated uint64 mentioned_user_ids = 2; // @提醒列表
  bool mention_all = 3;
}

message ImageBody {
  string media_id    = 1;
  uint32 width       = 2;
  uint32 height      = 3;
  string mime_type   = 4;
  uint64 size_bytes  = 5;
}

message VoiceBody {
  string media_id     = 1;
  uint32 duration_sec = 2;
  uint64 size_bytes   = 3;
}

message FileBody {
  string media_id   = 1;
  string file_name  = 2;
  string mime_type  = 3;
  uint64 size_bytes = 4;
}

message SystemBody {
  string event_code = 1; // e.g. "GROUP_MEMBER_JOINED"
  bytes  params_json = 2;
}
```

---

## 2. 内部 gRPC 服务与领域事件契约

### 2.1 核心内部 gRPC 接口清单

| 服务 | 核心 RPC 方法 | 调用方 |
| --- | --- | --- |
| `identity.v1.IdentityService` | `Register`, `Login`, `RefreshToken`, `Logout`, `GetUsersProfile`, `RegisterPushToken` | `api-gateway`, `push-svc`, 其他服务 |
| `relation.v1.RelationService` | `SendFriendRequest`, `HandleFriendRequest`, `ListFriends`, `BlockUser`, `UnblockUser`, `CheckCanSendSingle` | `api-gateway`, `message-svc`(ACL) |
| `group.v1.GroupService` | `CreateGroup`, `InviteMembers`, `KickMember`, `LeaveGroup`, `MuteMember`, `TransferOwner`, `CheckCanSendGroup`, `ListMemberIDs` | `api-gateway`, `message-svc`(ACL), `delivery-svc` |
| `message.v1.MessageService` | `SendMessage`, `RecallMessage`, `SyncMessagesByRange`, `GetMessagesByIDs` | `gateway-svc`, `api-gateway` |
| `conversation.v1.ConversationService` | `SyncConversations`, `MarkRead`, `UpdateSettings(pin/mute/draft)`, `ClearHistory`, `GetUserMuteStatus` | `gateway-svc`, `api-gateway`, `delivery-svc` |
| `presence.v1.PresenceService` | `RegisterSession`, `UnregisterSession`, `RefreshHeartbeat`, `BatchQueryOnlineSessions`, `KickUserPlatform` | `gateway-svc`, `delivery-svc`, `identity-svc` |
| `gateway.v1.GatewayInternalService` | `BatchPush(repeated PushTarget)`, `KickConnection(conn_id, reason)` | `delivery-svc`, `presence-svc` |
| `media.v1.MediaService` | `CreatePresignedUpload`, `CompleteUpload`, `GetDownloadURL`, `VerifyMediaReady` | `api-gateway`, `message-svc`(ACL) |
| `search.v1.SearchService` | `SearchMessages(user_id, conv_id_opt, keyword, cursor, limit)` | `api-gateway` |

### 2.2 统一领域事件信封（`api/proto/events/v1/envelope.proto`）

所有通过 Transactional Outbox 投递到 Kafka 的事件均包裹在统一信封中，确保版本演进、幂等去重与链路追踪：

```protobuf
message EventEnvelope {
  string event_id       = 1; // 全局唯一 UUID/ULID，用于消费端幂等
  string event_type     = 2; // e.g. "im.message.accepted.v1"
  string aggregate_id   = 3; // e.g. conversation_id / group_id / user_id
  string trace_id       = 4; // OpenTelemetry TraceID 透传
  int64  occurred_at_ms = 5;
  bytes  payload        = 6; // 具体事件 Protobuf 载荷
}
```

---

## 3. 控制面 REST API 契约（经由 `api-gateway`）

| 域 | 方法与路径 | 说明 |
| --- | --- | --- |
| 认证 | `POST /api/v1/auth/register`<br>`POST /api/v1/auth/login`<br>`POST /api/v1/auth/refresh` | 注册、登录（返回 JWT + WebSocket 接入点列表）、刷新令牌 |
| 用户 | `GET /api/v1/users/me`<br>`PATCH /api/v1/users/me`<br>`POST /api/v1/users/batch` | 个人资料与批量资料查询 |
| 关系 | `POST /api/v1/friends/requests`<br>`POST /api/v1/friends/requests/{id}/decide`<br>`GET /api/v1/friends`<br>`POST /api/v1/blocks/{user_id}` | 好友申请审批、联系人列表、拉黑/取消拉黑 |
| 群组 | `POST /api/v1/groups`<br>`POST /api/v1/groups/{id}/members`<br>`DELETE /api/v1/groups/{id}/members/{uid}`<br>`PATCH /api/v1/groups/{id}/mute` | 建群、成员管理、禁言与群资料 |
| 会话与同步 | `GET /api/v1/conversations/sync?since_ver=...`<br>`POST /api/v1/conversations/{conv_id}/read`<br>`PATCH /api/v1/conversations/{conv_id}/settings`<br>`GET /api/v1/conversations/{conv_id}/messages?from_seq=...&to_seq=...&limit=50` | 会话列表增量同步、已读上报、置顶/免打扰、**离线与空洞消息区间拉取** |
| 消息操作 | `POST /api/v1/messages/{msg_id}/recall` | 消息撤回（也可走 WS，REST 便于幂等重放） |
| 媒体 | `POST /api/v1/media/presign`<br>`POST /api/v1/media/{media_id}/complete`<br>`GET /api/v1/media/{media_id}/url` | 预签名上传、完成确认、获取临时签名下载链接 |
| 搜索 | `GET /api/v1/search/messages?q=...&conv_id=...` | 全文检索历史消息（受用户权限与 `min_visible_seq` 过滤） |

---

## 4. 数据存储模型（PostgreSQL + MongoDB，Database-per-Service）

结合各限界上下文的读写特征，采用**关系型 + 文档型双引擎分工**：
- **PostgreSQL 16（5 个独立 Database）**：承担强事务、复杂关系、状态机与同步游标域（`im_identity`、`im_relation`、`im_group`、`im_conversation`、`im_media`）。
- **MongoDB 7（单节点副本集 `rs0`，生产可水平分片）**：承担海量多态消息时间线（`im_message`），天然适配多类型消息载荷与高频顺序写入，并依托副本集多文档事务实现原生 Transactional Outbox。

---

### 4.1 MongoDB：`im_message` 库（核心域：消息权威存储）

#### `messages` 集合文档模型与索引

```json
{
  "_id": 7283910421889024001,            // msg_id (Snowflake int64)
  "conversation_id": "c2c:1001_1002",    // 或 "grp:90001"
  "conv_type": 1,                        // 1=Single, 2=Group
  "seq": 42,                             // 会话内严格单调递增 int64
  "sender_id": 1001,
  "client_msg_id": "01J8X...",           // 发送幂等 ID
  "msg_type": 1,                         // 1=Text, 2=Image, 3=Voice, 4=File, 10=System
  "payload": {                           // BSON 原生多态载荷（兼存 Protobuf bytes 或结构化子文档）
    "text": { "content": "hello", "mentioned_user_ids": [], "mention_all": false }
  },
  "ext": {},                             // 预留业务扩展字段，免改表结构
  "status": 1,                           // 1=Normal, 2=Recalled
  "recalled_by": null,
  "recalled_at": null,
  "created_at": ISODate("2026-12-11T09:00:00.123Z")
}
```

**关键索引（初始化脚本强制创建）**：
1. `{ conversation_id: 1, seq: 1 }`（**Unique**）：支撑高效区间补拉（`seq: {$gte: from, $lte: to}`）、倒序获取最大 `seq`（Redis 恢复）以及生产 Sharding Shard Key `{conversation_id: "hashed"}` 或范围分片。
2. `{ sender_id: 1, client_msg_id: 1 }`（**Unique**）：发送端重试幂等兜底。
3. `{ created_at: 1 }`：用于审计或冷数据归档/TTL 治理。

#### `outbox_events` 集合（与 `messages` 在同一 MongoDB 副本集 Session 事务内写入）

```json
{
  "_id": "01J8X-event-uuid",             // event_id (Unique)
  "topic": "im.message.accepted",
  "partition_key": "c2c:1001_1002",
  "event_type": "im.message.accepted.v1",
  "payload": BinData(0, "..."),          // Protobuf EventEnvelope bytes
  "status": 0,                           // 0=PENDING, 1=PROCESSING, 2=SENT, 3=FAILED
  "retry_count": 0,
  "locked_until": null,                  // 过期后允许其他 Relay 重新领取
  "lease_id": "<batch-uuid>",            // 只在批量领取期间存在，结算时移除
  "created_at": ISODate("..."),
  "sent_at": null
}
```
- 索引：`{ status: 1, locked_until: 1, created_at: 1 }`；已发送文档可加部分 TTL 索引（如 `sent_at` 7 天后自动清理）。
- [M6.1 消息 Relay](11-outbox-performance.md) 批量领取、逐条核对 Kafka 确认，按 `_id + status + lease_id` 回写。租约标识无需历史回填，发布与回写之间仍允许重复投递。

---

### 4.2 PostgreSQL 公共基础设施表（各 PG 业务库各自拥有）

```sql
-- Transactional Outbox 表（与聚合根同事务原子写入）
CREATE TABLE outbox_events (
  id             BIGSERIAL    PRIMARY KEY,
  event_id       UUID         NOT NULL UNIQUE,
  topic          VARCHAR(128) NOT NULL,
  partition_key  VARCHAR(128) NOT NULL,
  event_type     VARCHAR(128) NOT NULL,
  payload        BYTEA        NOT NULL,
  status         SMALLINT     NOT NULL DEFAULT 0, -- 0=PENDING, 1=SENT, 2=FAILED
  retry_count    INT          NOT NULL DEFAULT 0,
  created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
  sent_at        TIMESTAMPTZ  NULL
);
CREATE INDEX idx_outbox_pending ON outbox_events (id) WHERE status = 0; -- PG 部分索引，极小体积！

-- 消费幂等去重表（按需在消费者业务库建立）
CREATE TABLE consumed_events (
  event_id       UUID         NOT NULL,
  consumer_group VARCHAR(128) NOT NULL,
  consumed_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);
```

### 4.3 PostgreSQL：`im_conversation` 库（核心域：用户会话与同步状态）

除下列会话和时间线表外，[迁移 002](../../deployments/migrations/postgres/im_conversation/002_message_recalls.sql) 新增 `message_recalls`，以 `(conversation_id, msg_id)` 为联合主键。撤回可以先于会话行到达，因此不依赖个人会话外键。该表不保存正文。

[迁移 003](../../deployments/migrations/postgres/im_conversation/003_group_fanout.sql) 增加群成员查询索引和时间线变更计数。`group_member_versions` 按 `(conversation_id, user_id)` 记录成员版本、是否在群及 `self_read_seq`。离群后保留该记录，用于识别迟到的成员事件，并处理自发消息早于入群事件的情况。

```sql
CREATE TABLE user_conversations (
  user_id          BIGINT       NOT NULL,
  conversation_id  VARCHAR(64)  NOT NULL,
  conv_type        SMALLINT     NOT NULL, -- 1=Single, 2=Group
  fanout_mode      SMALLINT     NOT NULL DEFAULT 1, -- 1=WriteFanout, 2=ReadFanout
  peer_id          BIGINT       NOT NULL DEFAULT 0,
  read_seq         BIGINT       NOT NULL DEFAULT 0,
  max_seq          BIGINT       NOT NULL DEFAULT 0, -- WriteFanout 模式维护
  min_visible_seq  BIGINT       NOT NULL DEFAULT 0, -- 清空记录水位线
  unread_count     INT          NOT NULL DEFAULT 0,
  is_pinned        BOOLEAN      NOT NULL DEFAULT FALSE,
  is_muted         BOOLEAN      NOT NULL DEFAULT FALSE,
  draft            TEXT         NOT NULL DEFAULT '',
  last_msg_id      BIGINT       NOT NULL DEFAULT 0,
  last_msg_preview VARCHAR(512) NOT NULL DEFAULT '',
  last_msg_at      TIMESTAMPTZ  NULL,
  sync_version     BIGINT       NOT NULL, -- 用户级增量版本号，支撑 SyncConversations
  group_revision   BIGINT       NOT NULL DEFAULT 0, -- 上次个人更新时的群时间线变更计数
  updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
  PRIMARY KEY (user_id, conversation_id)
);
CREATE INDEX idx_user_conv_sync ON user_conversations (user_id, sync_version);
CREATE INDEX idx_user_conv_sort ON user_conversations (user_id, is_pinned DESC, last_msg_at DESC);

-- 两种群扩散模式共用时间线，每群一行
CREATE TABLE group_timeline_meta (
  conversation_id  VARCHAR(64)  PRIMARY KEY,
  fanout_mode      SMALLINT     CHECK (fanout_mode IN (1, 2)), -- NULL 表示旧群待校准
  fanout_version   BIGINT       NOT NULL DEFAULT 0,
  revision         BIGINT       NOT NULL DEFAULT 0, -- 共享消息摘要变更次数
  max_seq          BIGINT       NOT NULL DEFAULT 0,
  last_msg_id      BIGINT       NOT NULL DEFAULT 0,
  last_msg_preview VARCHAR(512) NOT NULL DEFAULT '',
  last_msg_at      TIMESTAMPTZ  NULL,
  updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);
```

### 4.4 PostgreSQL：`im_group`、`im_relation`、`im_identity`、`im_media` 核心表摘要

| 库 | 核心表 | 关键字段与索引 |
| --- | --- | --- |
| `im_identity` | `users`, `device_sessions` | `users(user_id PK, username UK, phone UK, password_hash, nickname, avatar, status, created_at)`；`device_sessions(session_id PK, user_id, platform, device_id, refresh_token_hash, push_token, revoked, UK(user_id, platform, device_id))` |
| `im_relation` | `friend_requests`, `contact_relations` | `friend_requests(id PK, from_uid, to_uid, status, message, INDEX(to_uid, status))`；`contact_relations(owner_id, peer_id PK, is_friend, is_blocked, remark)` |
| `im_group` | `groups`, `group_members` | `groups(group_id PK, name, owner_id, member_count, max_members, fanout_mode, mute_all, status, version)`；`group_members(group_id, user_id PK, role, muted_until, join_seq, status, INDEX(user_id, status))` |
| `im_media` | `media_assets` | `media_assets(media_id PK, uploader_id, kind, object_key, sha256, mime_type, size_bytes, meta_json JSONB, status, INDEX(sha256))` |

---

## 5. Redis Key 设计规范

所有 Key 遵循 `im:<domain>:<entity>:<id>` 命名空间，明确数据类型与淘汰策略：

| Key | 类型 | Value 内容 | TTL | 所属服务 |
| --- | --- | --- | --- | --- |
| `im:presence:user:{uid}` | Hash | `{platform}:{device_id} -> JSON{gw_id, conn_id, platform, ts}` | 120s（心跳续期） | `presence-svc` |
| `im:seq:conv:{conv_id}` | String(Int) | 会话当前最新 `seq` | 持久化 + 缺失时 DB 恢复 | `message-svc` |
| `im:idemp:msg:{uid}:{client_msg_id}` | String | JSON `{msg_id, seq, server_ts}` | 10 min | `message-svc` |
| `im:acl:block:{recipient}:{sender}` | String | `"0"` / `"1"`（订阅 `relation.user.blocked` 失效） | 5 min | `message-svc` |
| `im:group:members:{gid}` | Set | 小群成员 `user_id` 集合（≤ 500 人热缓存） | 10 min（变更事件更新） | `group-svc` / `delivery-svc` |
| `im:group:meta:{gid}` | Hash | `fanout_mode`, `mute_all`, `status` | 10 min | `group-svc` |
| `im:conv:muted:{uid}` | Set | 用户开启免打扰的 `conv_id` 集合（离线推送快速判断） | 15 min | `conversation-svc` |
| `im:jwt:revoked:{jti}` | String | `"1"`（登出/踢下线黑名单） | 剩余 AccessToken TTL | `identity-svc` / `gateway-svc` |

---

## 6. Kafka Topic 与分区规范

| Topic | 分区数（本地/生产建议） | Partition Key | 生产者 | 消费者组（Consumer Groups） |
| --- | --- | --- | --- | --- |
| `im.message.accepted` | 6 / 32+ | `conversation_id`（分区内按 Kafka 位点消费，业务顺序以 Seq 为准） | `message-svc` | `cg-conversation-updater`, `cg-delivery-router`, `cg-search-indexer` |
| `im.message.recalled` | 6 / 16 | `conversation_id` | `message-svc` | `cg-conversation-updater`, `cg-delivery-router`, `cg-search-indexer` |
| `im.conversation.read` | 6 / 16 | `conversation_id` | `conversation-svc` | `cg-delivery-router` |
| `im.group.events` | 3 / 12 | `group_id` | `group-svc` | `cg-conversation-group-sync`, `cg-delivery-router`, `cg-message-acl-cache` |
| `im.relation.events` | 3 / 12 | `target_user_id` | `relation-svc` | `cg-delivery-router`, `cg-message-acl-cache` |
| `im.identity.events` | 3 / 6 | `user_id` | `identity-svc` | `cg-presence-kick` |
| `im.push.offline` | 3 / 12 | `user_id` | `delivery-svc` | `cg-offline-push-worker` |
| `<topic>.dlq` | 6 / 3 | 原 Key | 各消费组隔离坏记录或重试耗尽记录 | 受控运维工具按精确坐标读取 |
| `im.replay.<consumer_group>` | 6 / 按需 | 原 Key | `cli-dlq` | 仅对应的会话、群同步或搜索投影组 |

表中拓扑含规划项。Compose 自动创建时默认 6 分区，不按主题单独建分区。当前实际订阅、死信末尾的 `im-failure-v1` 头、回放限制及运维步骤见 [Kafka 消费恢复](10-kafka-recovery.md)。

---

## 7. 媒体存储（MinIO）与搜索索引（OpenSearch）

- **MinIO Bucket 规范**：
  - Bucket：`im-media`（私有读写，禁止公开桶；下载一律通过 `media-svc` 鉴权后下发 15 分钟有效期的预签名 GET URL）。
  - Object Key：`{kind}/{yyyy}/{mm}/{dd}/{sha256_prefix}/{media_id}.{ext}`。
- **OpenSearch 索引（`im_messages_v1`）**：
  - 文档主键：`msg_id`。
  - 字段：`conversation_id`（keyword）、`sender_id`（long）、`seq`（long）、`msg_type`（byte）、`content`（text，支持中文分词如 `ik_max_word` / `ngram`）、`created_at`（date）。
  - 权限过滤铁律：查询 `SearchMessages` 前必须先从 `conversation-svc` 核验用户有权访问的目标 `conversation_id` 列表及每个会话对应的 `min_visible_seq`，在 ES/OpenSearch Bool Filter 中严格限定 `seq > min_visible_seq`。
  - 撤回使用同一 `msg_id` 的持久化墓碑。`im.message.recalled` 先到时写入 `{ "recalled": true }`，接受事件后到或重放只能执行 no-op。查询显式排除墓碑，避免 OpenSearch 删除后迟到的接受事件重新建立正文。
