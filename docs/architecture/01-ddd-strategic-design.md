# 01. DDD 战略设计（Strategic Design）

战略设计决定系统的边界是否清晰、演进是否可持续。本篇定义全局通用语言、子域划分、限界上下文（Bounded Context）边界、上下文映射（Context Mapping）以及微服务拆分原则。

---

## 1. 通用语言（Ubiquitous Language）

所有代码包名、Protobuf 定义、表名、事件名和团队沟通必须严格对齐以下术语，禁止混用同义词：

| 术语 | 英文标识 | 精确定义 |
| --- | --- | --- |
| 用户账号 | `UserAccount` | 系统的注册主体，拥有全局唯一 `user_id`（Snowflake ID）与登录凭证 |
| 终端设备 | `Device` | 用户登录的物理或逻辑终端，由 `(platform, device_id)` 唯一标识，支持多端并发在线 |
| 连接会话 | `ConnectionSession` | 某个 `Device` 在特定 `Gateway` 节点上建立的活跃长连接实例（含 `conn_id` 与 `gateway_id`） |
| 联系人关系 | `Friendship` / `BlockRelation` | 用户间的社交关系与屏蔽状态；屏蔽（拉黑）直接决定单聊消息发送资格 |
| 群组 | `Group` | 多人通信容器，按规模动态处于 `WriteFanout`（普通群）或 `ReadFanout`（超大群）扩散模式 |
| 会话 | `Conversation` | 一组通信参与者共享的逻辑消息通道，拥有确定性唯一 `conversation_id`（单聊由双方 ID 排序哈希/拼接生成，群聊与 `group_id` 对应） |
| 会话时间线 | `ConversationTimeline` | 归属于某个 `Conversation` 的严格有序消息序列，每条消息拥有该会话内唯一、连续递增的 `seq` |
| 用户会话视图 | `UserConversation` | 站在**单个用户视角**的会话状态（置顶、免打扰、`read_seq`、未读数、最后消息摘要、清空水位线 `min_visible_seq`） |
| 客户端消息 ID | `client_msg_id` | 客户端生成的 UUID/ULID，用于发送重试时的全链路幂等去重 |
| 服务端消息 ID | `msg_id` | 服务端生成的全局唯一 Snowflake ID，用于引用、撤回、回复、检索 |
| 逻辑序号 | `seq` | 会话内单调递增的 64 位整数（1, 2, 3...），是保序、空洞检测、离线同步与已读游标的唯一权威基准 |
| 已读水位线 | `read_seq` | 某用户在某会话中已阅读到的最大 `seq`，用于计算未读数与驱动已读回执 |
| 媒体资产 | `MediaAsset` | 上传至对象存储的富媒体文件元数据（图片/语音/视频/文件），通过 `media_id` 被消息引用 |

---

## 2. 子域分类（Subdomain Classification）

按照业务差异化价值与技术复杂度，将整个分布式 IM 划分为三类子域：

| 子域类型 | 子域名称 | 投入策略 |
| --- | --- | --- |
| **核心域（Core Domain）** | **消息核心（Messaging）**、**会话与多端同步（Conversation & Sync）**、**实时路由与投递（Delivery & Presence）** | 最高工程质量投入；严格运用完整 DDD 战术建模、CQRS、Outbox、分布式一致性与高并发优化 |
| **支撑域（Supporting Subdomain）** | **群组管理（Group）**、**关系链（Relationship）**、**媒体资产（Media）**、**消息搜索（Search）** | 清晰边界与干净的领域模型，按需使用事务脚本或轻量聚合，避免过度设计 |
| **通用域（Generic Subdomain）** | **身份认证（Identity & Access）**、**离线推送通道（Offline Push）**、**可观测与基础组件** | 尽量复用成熟标准方案（JWT、APNs/FCM、OTel、MinIO），通过适配器屏蔽第三方差异 |

---

## 3. 限界上下文（Bounded Contexts）划分

本系统划分为 **6 个业务限界上下文** + **2 个实时通信基础运行面（Gateway 与 Presence/Delivery）**。原则：**一个限界上下文对应一个独立微服务与独立数据库 Schema（Database-per-Service）**。

### 3.1 Identity & Access Context（`identity-svc`）
- **职责**：用户注册/登录、凭证校验、JWT Access/Refresh Token 签发与撤销、多端设备注册与互踢（同平台单端或可配置策略）、用户基础资料维护（昵称、头像、签名）。
- **核心不变量**：账号唯一性；被封禁用户不可签发新 Token；刷新令牌轮换防重放。
- **对外发布事件**：`identity.user.registered`、`identity.user.profile_updated`、`identity.device.kicked`。

### 3.2 Relationship Context（`relation-svc`）
- **职责**：好友申请审批流程、双向好友关系维护、黑名单（拉黑/取消拉黑）、好友备注。
- **核心不变量**：不能添加自己为好友；同一对用户不能同时存在多条 `Pending` 申请；单向拉黑即刻阻断对方发消息资格，无需解除或等待对方同意。
- **对外发布事件**：`relation.friend_request.created`、`relation.friendship.established`、`relation.friendship.removed`、`relation.user.blocked`、`relation.user.unblocked`。

### 3.3 Group Context（`group-svc`）
- **职责**：建群、群资料管理、群成员入群/退群/踢人、群主转让、管理员任免、全员禁言/单人禁言、群规模模式切换（普通群 `WriteFanout` ↔ 大群 `ReadFanout`，默认阈值 500 人）。
- **核心不变量**：
  - 每个群有且仅有一个群主（`Owner`）；群主不可直接退群，必须先转让或解散。
  - 只有群主/管理员可踢人或禁言普通成员；管理员不能踢群主或其他管理员。
  - 成员数不得超过群等级上限；跨过扩散模式阈值时发布模式切换事件。
- **对外发布事件**：`group.created`、`group.member.joined`、`group.member.left`、`group.member.kicked`、`group.member.muted`、`group.dismissed`、`group.scale_mode.changed`。

### 3.4 Messaging Context（`message-svc`）【核心域】
- **职责**：消息权威写入引擎（Source of Truth）。负责消息准入校验（调用 ACL 验证好友/拉黑/群成员/禁言）、`client_msg_id` 幂等去重、生成 `msg_id` 与会话内严格递增 `seq`、消息持久化、消息撤回（Recall）规则校验、按范围查询历史消息（给客户端补拉与漫游）。
- **核心不变量**：
  - 同一 `(sender_id, client_msg_id)` 永远只产生一条权威消息，重试返回相同 `(msg_id, seq)`。
  - 同一 `conversation_id` 内 `seq` 严格递增且单调唯一。
  - 消息撤回仅允许：① 发送者在时间窗口内（默认 2 分钟）撤回自己的消息；② 群聊中群主/管理员撤回成员消息（群主可撤管理员，管理员不可撤群主）。已撤回消息不可重复撤回。
  - **严格边界**：`message-svc` **不关心**用户的在线状态、Gateway 地址、未读红点或置顶状态。
- **对外发布事件**：`message.accepted`、`message.recalled`。

### 3.5 Conversation & Sync Context（`conversation-svc`）【核心域】
- **职责**：以用户为中心的会话状态管理与多端同步引擎（CQRS 读/状态视图）。负责维护用户最近会话列表、置顶/免打扰/草稿、已读水位线 `read_seq`、未读数计算（小群/单聊写扩散增量计数，大群基于 `group_max_seq - read_seq` 动态计算）、单向清空聊天记录水位线 `min_visible_seq`、多端会话增量同步（Sync）。
- **核心不变量**：
  - `read_seq` 只能单调向前推进（`GREATEST(read_seq, new_read_seq)`），防止乱序上报导致未读数倒退。
  - 用户的会话可见消息区间满足 `seq > min_visible_seq`。
  - 撤回消息时若恰好是会话最后一条摘要，异步更新最后消息预览为“撤回提示”。
- **对外发布事件**：`conversation.read_updated`（驱动多端清红点与单聊对方已读回执）。

### 3.6 Media & Extension Contexts（`media-svc` / `search-svc` / `push-svc`）
- **`media-svc`**：预签名上传 URL 生成、文件 SHA256 秒传与元信息确认、文件类型与大小限制、缩略图异步生成、过期孤儿对象清理。
- **`search-svc`**：纯 CQRS 查询侧服务，订阅 `message.accepted` / `message.recalled` 构建倒排索引，查询时校验用户对该会话的访问权限及 `min_visible_seq`。
- **`push-svc`**：消费离线推送任务，依据用户免打扰设置与设备推送 Token（APNs/FCM/Mock）投递系统通知。

### 3.7 实时接入与投递运行面（`gateway-svc` / `presence-svc` / `delivery-svc`）
> 在 DDD 中，长连接维护、在线路由和消息下行扇出属于**高并发基础设施/技术子域**，与业务规则解耦后才能独立弹性伸缩。
- **`gateway-svc`**：有状态 WebSocket 长连接池、心跳超时检测、连接鉴权、流量整形、接收客户端上行帧转发至业务服务、暴露内部 gRPC `PushToConnections` 接口供投递层定向推送。
- **`presence-svc`**：维护全集群多端在线路由表（`user_id -> device_id -> gateway_id/conn_id`）、设备互踢指令下发、好友在线状态订阅节流。
- **`delivery-svc`**：消费 Kafka 业务事件（新消息、撤回、已读回执、好友申请、群系统通知），结合扩散策略与 Presence 路由表，将下行包按 `gateway_id` 合并批量推送到目标 Gateway；对完全离线且非免打扰用户投递离线推送事件。

---

## 4. 上下文映射图（Context Mapping）

明确上下游关系（Upstream / Downstream）与集成模式，避免形成“分布式大泥球”：

```mermaid
flowchart LR
    ID["Identity Context\n(Upstream / OHS)"]
    REL["Relationship Context\n(Upstream / OHS)"]
    GRP["Group Context\n(Upstream / OHS)"]
    MEDIA["Media Context\n(Upstream / OHS)"]

    MSG["Messaging Context\n(Core / ACL + Published Language)"]
    CONV["Conversation & Sync\n(Core / ACL)"]
    DELIV["Delivery & Presence\n(Downstream / Event Consumer)"]
    SEARCH["Search Context\n(Downstream / CQRS)"]
    PUSH["Offline Push\n(Downstream / ACL)"]

    ID -- "JWT 公钥验证 / 用户资料 (OHS)" --> MSG & CONV & GRP
    REL -- "发送权限/黑名单校验 (ACL)" --> MSG
    GRP -- "群成员/禁言/规模校验 (ACL)" --> MSG
    MEDIA -- "MediaAsset 元数据校验 (ACL)" --> MSG

    MSG -- "Domain Events\n(Published Language via Kafka)" --> CONV
    MSG -- "Domain Events\n(Published Language via Kafka)" --> DELIV
    MSG -- "Domain Events\n(Published Language via Kafka)" --> SEARCH

    GRP -- "成员/模式变更事件" --> CONV & DELIV
    REL -- "好友通知事件" --> DELIV
    CONV -- "已读回执/会话变更事件" --> DELIV
    DELIV -- "离线通知事件" --> PUSH
```

### 集成模式说明

| 上下游关系 | 模式 | 落地方式 |
| --- | --- | --- |
| `Identity / Relation / Group` → `Messaging` | **OHS（开放主机服务）+ ACL（防腐层）** | 上游提供稳定的 gRPC 内部查询接口；`Messaging` 内部定义纯粹的领域端口（如 `SendPolicyChecker` 接口），由 Infrastructure 层实现 gRPC 调用 + Redis 短缓存，隔离上游模型变化 |
| `Messaging / Group / Conversation` → `Delivery / Search / Conversation` | **Published Language（发布语言，事件契约）** | 所有跨上下文领域事件使用版本化的 Protobuf Event Envelope（存放在 `api/proto/events/v1/`）经 Kafka 发布，杜绝直接暴露数据库表结构 |
| `Delivery` → `Gateway` | **定向 RPC 推模型** | `Delivery` 从 `Presence` 获取目标连接所在的 `gateway_id`，经由 etcd 解析该节点内部地址并执行 gRPC `BatchPush` |

---

## 5. 服务拆分与边界铁律

1. **禁止跨库访问**：每个服务只拥有自己的独立数据库（PostgreSQL 独立 Database/Schema 或 MongoDB 独立 Database）和独立的 Redis Key 前缀，严禁跨服务 JOIN 或直连他域集合。
2. **写操作只走所属上下文**：例如只有 `group-svc` 能修改群成员；`conversation-svc` 通过消费 `group.member.joined` 事件异步创建成员的群会话视图。
3. **同步调用最小化且限时降级**：消息发送核心链路中，仅对**强一致性准入检查**（黑名单、是否群成员、是否禁言）做同步 RPC（并辅以本地事件驱动缓存降低 RT）；其余所有旁路（会话更新、在线推送、离线推送、搜索索引）全部异步事件化。
4. **控制面与数据面分离**：登录/资料/群管/拉取历史走 HTTP API Gateway；实时消息收发/心跳/ACK/推送走有状态 IM Gateway，二者独立扩缩容。
