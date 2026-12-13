# 02. DDD 战术设计（Tactical Design）与 Go 工程分层规范

本篇将战略边界落地为具体的聚合根、实体、值对象、领域服务、领域事件、仓储契约与跨进程事务一致性机制，并规定 Go 微服务的统一 **Clean Architecture（同心圆依赖规则）+ 六边形架构（Inbound/Outbound 端口适配器）+ 轻量 CQRS** 代码分层规范。

> **架构形态说明**：
> - **业务域微服务**（`identity` / `relation` / `group` / `message` / `conversation` / `media`）：采用 **DDD + Clean Architecture + 六边形端口适配器 + 轻量 CQRS**。`domain` 与 `usecase` 位于核心同心圆，外部世界按 `adapter/inbound`（驱动内核）与 `adapter/outbound`（被内核驱动）对称接入，依赖严格由外向内单向指向。
> - **纯技术运行面**（`gateway` / `presence` / `delivery` / `api-gateway`）：无复杂业务不变量，采用简洁的**事件/管道分层架构**，避免为套 DDD 而制造伪聚合根。

---

## 1. 核心设计原则与反模式防线

在分布式 IM 中实施 DDD，必须警惕三个经典陷阱：

1. **禁止“巨型聚合根”**：
   - 错误做法：把一个群的 50,000 个成员放进 `Group` 聚合根的 `Members []GroupMember` 切片里，或者把一个会话的所有历史消息放进 `Conversation` 聚合里。
   - 正确做法：**小聚合原则（Vaughn Vernon）**——聚合只包含必须强事务一致保护的核心不变量。`Group` 与 `GroupMember` 拆分为两个独立聚合；`Message` 自身即为独立聚合，通过值对象 `ConversationID` 引用会话。
2. **禁止充血失衡与贫血 Service**：
   - 状态机流转（如好友申请审批、消息撤回时间窗/权限检查、群主转让、`read_seq` 单调推进）必须封装在聚合根方法内，禁止在 Application Service 里直接 `entity.Status = Recalled` 绕过规则。
3. **聚合内部不直接依赖外部基础设施**：
   - `domain` 包严禁 import `gorm`、`sqlx`、`redis`、`kafka`、`grpc` 或 `gin`。跨上下文校验（如发消息时校验是否被拉黑、是否被禁言）抽象为 `domain` 层的接口（Domain Port / Policy Checker），由 `infrastructure` 层提供 ACL 适配器实现。

---

## 2. 各限界上下文战术模型详设

### 2.1 Messaging Context（`message-svc`）【核心域】

#### 聚合与值对象

```mermaid
classDiagram
    class Message {
        <<AggregateRoot>>
        +MessageID id
        +ConversationID conversationID
        +ConversationType convType
        +Seq seq
        +UserID senderID
        +ClientMsgID clientMsgID
        +MessageType msgType
        +MessagePayload payload
        +MessageStatus status
        +time.Time createdAt
        +Recall(operatorID, role, now) error
        +DomainEvents() []DomainEvent
    }

    class ConversationID {
        <<ValueObject>>
        +string value
        +NewSingle(u1, u2 UserID) ConversationID
        +NewGroup(groupID GroupID) ConversationID
    }

    class MessagePayload {
        <<ValueObject>>
        +TextBody *TextBody
        +ImageBody *ImageBody
        +FileBody *FileBody
        +VoiceBody *VoiceBody
        +RecallNotice *RecallNotice
        +Validate() error
    }

    class SequenceAllocator {
        <<DomainPort>>
        +NextSeq(ctx, convID) (Seq, error)
    }

    class SendPolicyChecker {
        <<DomainPort / ACL>>
        +CanSend(ctx, senderID, convID, convType) error
    }

    Message *-- ConversationID
    Message *-- MessagePayload
```

- **值对象（Value Objects）**：
  - `ConversationID`：确定性规则生成。单聊：`c2c:<min(u1,u2)>_<max(u1,u2)>`（天然保证 A→B 与 B→A 共享同一会话与同一条 `seq` 时间线）；群聊：`grp:<group_id>`。
  - `ClientMsgID`：非空校验（1–64 字节 UUID/ULID）。
  - `Seq`：严格正整数 `uint64`，必须 `> 0`。
  - `MessagePayload`：不可变值对象，按 `MessageType` 强制校验结构（例如文本长度 ≤ 4096 字节；图片/文件必须携带合法 `media_id`、尺寸与校验和）。
- **聚合根 `Message` 核心方法与不变量**：
  - `NewMessage(cmd, id, seq, now)`：构造时校验 `Payload.Validate()`，初始状态为 `StatusNormal`，记录领域事件 `MessageAccepted`。
  - `Recall(operatorID UserID, operatorRole GroupRole, recallWindow time.Duration, now time.Time) error`：
    - 若 `m.status == StatusRecalled`，返回幂等成功或领域错误 `ErrAlreadyRecalled`。
    - 单聊：仅允许 `operatorID == m.senderID` 且 `now.Sub(m.createdAt) <= recallWindow`（默认 2 分钟）。
    - 群聊：① 发送者本人在时间窗内可撤回；② 群主可撤回任意成员消息（无时间窗限制）；③ 管理员可撤回普通成员消息，但不可撤回群主或其他管理员消息。
    - 通过后状态迁移为 `StatusRecalled`，保留元数据但脱敏摘要，记录领域事件 `MessageRecalled`。
- **领域服务 `MessageDispatchService`（协调无状态领域规则）**：
  - 编排一次消息发送的纯领域流程：幂等查重 → `SendPolicyChecker.CanSend`（ACL 防腐层）→ 校验媒体资产有效（若为富媒体）→ `SequenceAllocator.NextSeq` 预留候选号 → `AppendWithOutbox` 根据已提交水位确定最终序号，构造 `Message` 并同事务写入 Outbox。
- **仓储接口 `MessageRepository`**：
  - `FindByClientMsgID(ctx, senderID, clientMsgID) (*Message, error)`
  - `AppendWithOutbox(ctx, params NewMessageParams) (*Message, error)`，详见 [M5 提交序号约定](08-message-consistency.md)
  - `FindByID(ctx, msgID) (*Message, error)`
  - `UpdateWithOutbox(ctx, msg *Message, events []DomainEvent) error`
  - **CQRS 读端口 `MessageQueryStore`**（绕过聚合根直接返回只读 DTO）：
    - `ListBySeqRange(ctx, convID, startSeq, endSeq, limit) ([]MessageDTO, error)`

---

### 2.2 Conversation & Sync Context（`conversation-svc`）【核心域】

#### 聚合与不变量

- **聚合根 `UserConversation`**（主键：`(user_id, conversation_id)`）：
  - 属性：`UserID`、`ConversationID`、`ConvType`、`FanoutMode`、`ReadSeq`、`MaxSeq`（写扩散模式维护）、`MinVisibleSeq`（清空聊天记录水位线）、`UnreadCount`、`IsPinned`、`IsMuted`、`Draft`、`LastMsgPreview`（值对象：`MsgID`, `Seq`, `SenderID`, `Summary`, `SentAt`）、`UpdatedAt`、`Version`（乐观锁）。
  - 核心行为与不变量：
    - `OnMessageArrived(seq, senderID, preview, isSelfSender)`：
      - 仅当 `seq > uc.MaxSeq` 时推进 `MaxSeq` 与 `LastMsgPreview`（保证 Kafka 乱序/重投幂等）。
      - 若 `!isSelfSender` 且 `seq > uc.ReadSeq`，递增未读数（或由 `MaxSeq - ReadSeq` 校准，确保不出现负值）。
      - 若为发送者自己发出，自动同步推进 `ReadSeq = max(ReadSeq, seq)`，避免自己发的消息给自己加红点。
    - `MarkRead(targetSeq Seq)`：
      - 不变量：`if targetSeq <= uc.ReadSeq { return nil }`（严格单调向前，防弱网乱序回退）。
      - 更新 `uc.ReadSeq = targetSeq`，重新计算 `uc.UnreadCount = max(0, uc.MaxSeq - uc.ReadSeq)`。
      - 记录领域事件 `ConversationReadUpdated{UserID, ConversationID, ReadSeq, DeviceID}`。
    - `ClearHistory(currentMaxSeq Seq)`：推进 `MinVisibleSeq = max(MinVisibleSeq, currentMaxSeq)`，单向隐藏历史而不影响对方。
    - `Pin(bool)` / `Mute(bool)` / `UpdateDraft(string)`。
- **独立读模型与大群未读计算**：
  - 对于 `FanoutMode == ReadFanout` 的大群，`conversation-svc` 维护一份群级轻状态表/缓存 `GroupTimelineMeta(conversation_id -> max_seq, last_msg_preview)`；查询用户的会话列表时，将用户 `UserConversation.read_seq` 与 `GroupTimelineMeta.max_seq` 合并动态计算未读数 `min(max_seq - read_seq, 999+)`，**完全避免大群每条消息更新数万行 `user_conversations` 表**。

---

### 2.3 Group Context（`group-svc`）

#### 双聚合拆分设计

1. **聚合根 `Group`**：
   - 属性：`GroupID`、`Name`、`Avatar`、`OwnerID`、`MemberCount`、`MaxMembers`、`FanoutMode`（`WriteFanout` / `ReadFanout`，成员数超过阈值如 500 自动升为 `ReadFanout`）、`MuteAll`、`Status`（`Active` / `Dismissed`）、`Version`。
   - 不变量：
     - 已解散的群不可再加人或修改资料。
     - `TransferOwnership(currentOwner, newOwner)`：校验 `currentOwner == g.OwnerID`，触发 `GroupOwnerTransferred`。
     - `AdjustMemberCount(delta)`：校验 `0 <= MemberCount + delta <= MaxMembers`；跨过 `ReadFanoutThreshold`（如 500，带迟滞区间防抖动：>500 切读扩散，<400 才切回写扩散）时触发 `GroupScaleModeChanged`。
2. **聚合根 `GroupMember`**（主键：`(group_id, user_id)`）：
   - 属性：`GroupID`、`UserID`、`Role`（`Owner` / `Admin` / `Member`）、`Nickname`、`MutedUntil`、`JoinSeq`（入群时的群 `seq`，可用于限制新成员是否可见入群前历史）、`Status`（`Active` / `Left` / `Kicked`）。
   - 不变量：
     - `Mute(operatorRole, until)`：操作者权限等级必须严格高于目标成员（`Owner > Admin > Member`）。
     - `IsMuted(now)`：基于 `MutedUntil` 或群级 `MuteAll`（管理员与群主豁免全员禁言）判定。
- **领域服务 `GroupMembershipService`**：在同一数据库本地事务内协调 `Group`（人数变更 + 乐观锁）与 `GroupMember`（增删改）以及 Outbox 事件写入，确保强一致且不把全量成员载入内存。

---

### 2.4 Relationship Context（`relation-svc`）

- **聚合根 `FriendRequest`**：
  - 状态机：`Pending -> Accepted | Rejected | Expired`。
  - 不变量：只有接收者可审批；审批通过时在同事务中生成双向 `Friendship` 记录并发布 `FriendshipEstablished`。
- **聚合根 `ContactRelation`**（以 `(owner_id, peer_id)` 为键，表示单向视角关系）：
  - 属性：`IsFriend`、`IsBlocked`、`Remark`、`UpdatedAt`。
  - 不变量：拉黑操作 `Block()` 立即将 `IsBlocked = true` 并发布 `UserBlocked`；消息准入检查 `IsBlocked(recipient, sender)` 即可 O(1) 判定是否拦截。

---

### 2.5 Identity & Access Context（`identity-svc`）

- **聚合根 `UserAccount`**：
  - 属性：`UserID`、`Username`、`Phone/Email`、`PasswordHash`（Argon2id/bcrypt）、`Profile` 值对象（Nickname, Avatar, Bio）、`Status`（`Active` / `Banned`）。
  - 行为：`VerifyPassword`、`UpdateProfile`、`Ban`。
- **聚合根 `DeviceSession`**：
  - 属性：`SessionID`、`UserID`、`Platform`（iOS/Android/Web/Desktop）、`DeviceID`、`RefreshTokenHash`、`PushToken`、`ExpiresAt`、`Revoked`。
  - 多端互踢规则：同一 `(UserID, Platform)` 仅保留最新活跃会话（允许 Web + iOS + Desktop 并发在线，但新 iOS 登录踢掉旧 iOS），生成 `DeviceKicked` 事件通知 `presence-svc` 与 `gateway-svc` 断开旧连接。

---

### 2.6 Media Context（`media-svc`）

- **聚合根 `MediaAsset`**：
  - 属性：`MediaID`、`UploaderID`、`Kind`（Image/Voice/Video/File）、`ObjectKey`、`SHA256`、`MimeType`、`SizeBytes`、`Metadata`（宽/高/时长/缩略图 Key）、`Status`（`Presigned` -> `Ready` -> `Deleted`）。
  - 流程：客户端申请预签名上传 → 直传 MinIO → 回调 `CompleteUpload`（核验对象存在与大小）→ 状态变 `Ready` → 返回 `media_id` 供发送消息引用。若相同 `SHA256` 已存在且状态 `Ready`，支持秒传复用对象存储引用计数。

---

## 3. 跨服务一致性：Transactional Outbox + 消费幂等

微服务下绝不使用两阶段提交（2PC / XA）。任何状态变更需要对外发布领域事件时，统一采用 **Transactional Outbox 模式**：

```mermaid
sequenceDiagram
    participant App as Application Service
    participant DB as Service DB (PG / Mongo RS)
    participant Relay as Outbox Relay Worker
    participant MQ as Kafka
    participant Sub as Downstream Consumer

    App->>DB: BEGIN TX (PG TX / Mongo Session TX)
    App->>DB: INSERT/UPDATE Aggregate
    App->>DB: INSERT outbox_events (status=PENDING, partition_key)
    App->>DB: COMMIT TX

    loop 每 50ms 批拉取或触发唤醒 (Mongo 可演进 Change Streams)
        Relay->>DB: Fetch PENDING Batch (PG: FOR UPDATE SKIP LOCKED / Mongo: claim)
        Relay->>MQ: Produce(topic, key=partition_key, payload=EventEnvelope)
        MQ-->>Relay: Broker Ack
        Relay->>DB: Mark status=SENT, sent_at=NOW()
    end

    MQ->>Sub: Deliver Event (At-Least-Once)
    Sub->>Sub: 幂等检查 (consumed_events 表 / 业务幂等条件)
    Sub->>MQ: Commit Offset
```

### 幂等性保障分层
1. **业务自然幂等优先**：如 `UPDATE user_conversations SET read_seq = GREATEST(read_seq, ?)`，天然不怕重复消费。
2. **事件去重表兜底**：对非天然幂等操作（如增加积分、系统通知计数），消费者在同一本地事务内执行 `INSERT INTO consumed_events(event_id, consumer_group)`，主键冲突直接跳过。
3. **重投与死信（DLQ）**：消费失败按指数退避重试（如 1s / 5s / 30s），超过阈值转入 `<topic>.dlq` 并触发告警指标，绝不阻塞同分区后续会话消息。

---

## 4. Clean Architecture + 六边形架构目录与依赖铁律

每个业务微服务（如 `services/message/`）内部必须遵循统一的同心圆 + 端口适配器结构，依赖箭头**单向指向内层 `domain`**：

```text
services/<bc-name>/
├── cmd/main.go                    # 【最外圈：Composition Root】装配所有适配器、用例与服务生命周期
└── internal/
    ├── domain/                    # 【Clean 第1圈：Enterprise Business Rules，零外部框架依赖】
    │   ├── model/                 # 聚合根、实体、值对象、领域错误（纯 Go + 标准库）
    │   ├── event/                 # 领域事件结构体定义
    │   └── service/               # 跨聚合/无状态领域服务
    ├── usecase/                   # 【Clean 第2圈：Application Business Rules + 端口契约】
    │   ├── port/
    │   │   ├── inbound/           # 入站端口接口（供 gRPC / Kafka Consumer 调用）
    │   │   └── outbound/          # 出站端口接口（Repository, Outbox, SeqAllocator, ACL）
    │   ├── command/               # 写用例实现（保护聚合不变量 + 写 Outbox）
    │   └── query/                 # 轻量 CQRS 读用例实现（直走只读端口返回 DTO）
    └── adapter/                   # 【Hexagonal 适配器层：入站/出站对称隔离】
        ├── inbound/               # Driving Adapters（驱动内核）
        │   ├── grpc/              # gRPC Server Handler（Protobuf <-> UseCase）
        │   └── subscriber/        # Kafka Event Handler（订阅上游事件）
        └── outbound/              # Driven Adapters（实现 outbound port）
            ├── postgres/          # PG 仓储 + Outbox（message-svc 为 mongo/）
            ├── redis/             # Redis Seq 发号器 / 幂等 / 缓存
            ├── kafka/             # Outbox Relay 生产者适配器
            └── acl/               # 调用上游服务的 gRPC 防腐层客户端
```

### 强约束检查项（由 `pkg/archtest` AST 测试自动守卫）
- `internal/domain/**` 中 **0 个** `database/sql`、`pgx`、`mongo-driver`、`redis`、`franz-go`、`google.golang.org/grpc` 导入，且禁止导入 `internal/usecase` 或 `internal/adapter`。
- `internal/usecase/**` 禁止导入 `internal/adapter` 及底层驱动框架。
- `internal/adapter/inbound/**` 与 `internal/adapter/outbound/**` 严禁互相导入。
- 只守住两道边界转换：`Protobuf/JSON <-> UseCase`、`Domain Aggregate <-> PG/Mongo PO`；`usecase` 可直接复用 `domain` 值对象避免无意义 DTO 拷贝。
- 所有领域不变量必须具备纯 Go 单元测试（不依赖 Docker/DB，执行耗时 < 50ms）。
- Outbox 事件载荷统一序列化为 `api/proto/events/v1` 定义的 Protobuf 结构体，保证跨服务向后兼容。
