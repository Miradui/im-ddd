# 03. 分布式核心架构与消息全链路设计

本篇解决分布式 IM 最核心的工程挑战：**海量长连接水平扩展、多节点路由、消息不丢不重有序、单聊/小群/大群混合扩散、多端同步与故障容错**。

---

## 1. 多节点 Gateway 与在线路由（Presence）架构

### 1.1 长连接生命周期与节点注册

1. **Gateway 注册与保活**：每个 `gateway-svc` 实例启动时生成唯一 `gateway_id`（如 `gw-node-1`），向 `etcd` 写入键 `/im/gateways/{gateway_id} -> {grpc_addr, region, load}` 并绑定 `Lease`（TTL = 10s，每 3s 续约）。
2. **连接建立与鉴权**：
   - 客户端发起 WebSocket 握手（或在建连后 5s 内发送首帧 `AuthReq{access_token, device_id, platform}`）。
   - Gateway 本地使用 `identity-svc` 公钥离线验签 JWT（避免登录态高频打爆认证服务；同时通过 Redis 黑名单/版本缓存校验吊销与互踢）。
   - 鉴权通过后，Gateway 为该连接分配唯一 `conn_id`，在本地并发安全注册表（分片 `sync.Map` / Sharded Bucket Map，减少锁竞争）登记连接，并调用 `presence-svc.RegisterSession(user_id, device_id, platform, gateway_id, conn_id)`。
3. **心跳与僵死连接清理**：
   - 客户端每 25s 发送 `Ping` 帧，Gateway 回复 `Pong` 并异步节流刷新 Presence TTL（如每 60s 刷新一次，避免 Redis 写风暴）。
   - 连续 75s 未收到任何读事件，Gateway 主动关闭连接并调用 `presence-svc.UnregisterSession`（携带 `conn_id` 做 CAS 比对，防止误删客户端重连后的新会话）。
4. **多端并发与同端互踢**：
   - Presence Redis Hash 结构为 `presence:user:{user_id}`，Field 为 `device_id`（或 `platform:device_id`），Value 为 `{gateway_id, conn_id, platform, connected_at}`。
   - 当同一 `(user_id, platform)` 从新设备登录触发互踢时，`presence-svc` 查出旧连接的 `(old_gateway_id, old_conn_id)`，向 `old_gateway_id` 发送 gRPC `KickConnection(old_conn_id, reason=LOGIN_ELSEWHERE)`，旧 Gateway 下发 `KickNotify` 帧后断开连接。
5. **Gateway 节点宕机自愈**：
   - 若 `gw-node-1` 进程崩溃或断网，`etcd` Lease 在 10s 内过期。
   - `delivery-svc` 与 `presence-svc` 监听 `/im/gateways/` Watch 事件：发现 `gw-node-1` 下线后，① `delivery-svc` 立即从本地活跃节点表摘除 `gw-node-1`，推送路由命中已下线节点时直接视为离线（并异步清理脏路由 Key）；② 客户端心跳超时后自动重连至健康节点 `gw-node-2`，重连成功后立即执行增量 `Sync` 补齐断网期间遗漏消息。

---

## 2. 端到端消息全链路（上行 → 持久化 → 投递 → 补拉）

### 2.1 单聊 / 小群完整时序图

```mermaid
sequenceDiagram
    autonumber
    participant CA1 as Client A (Device 1)
    participant CA2 as Client A (Device 2)
    participant GW1 as Gateway 1
    participant MSG as message-svc
    participant DB as MongoDB (RS) + Outbox
    participant MQ as Kafka
    participant CONV as conversation-svc
    participant DELIV as delivery-svc
    participant GW2 as Gateway 2
    participant CB as Client B

    CA1->>GW1: SendMsgReq(client_msg_id, conv_id, payload)
    GW1->>MSG: gRPC SendMessage(...)
    MSG->>MSG: 1. 幂等查重 (Redis + DB uk)
    MSG->>MSG: 2. ACL 准入校验 (黑名单/群成员/禁言)
    MSG->>MSG: 3. SequenceAllocator 预留候选 seq
    MSG->>DB: 4. Mongo 事务按已提交尾序号加一，写入 messages + outbox_events(MessageAccepted)
    DB-->>MSG: COMMIT OK
    MSG-->>GW1: SendMsgResp(msg_id, seq, server_ts)
    GW1-->>CA1: ServerAck(client_msg_id, msg_id, seq)

    Note over DB,MQ: Outbox Relay 异步可靠投递 (partition_key = conv_id)
    DB->>MQ: Produce im.message.accepted

    par 异步并行消费（独立 Consumer Group）
        MQ->>CONV: Consume MessageAccepted
        CONV->>CONV: 更新收发双方 UserConversation (max_seq/未读/摘要)
    and
        MQ->>DELIV: Consume MessageAccepted
        DELIV->>DELIV: 查目标用户 (B + A的其他设备) -> 批量查 Presence
        DELIV->>GW1: gRPC BatchPush -> CA2 (A的多端同步)
        DELIV->>GW2: gRPC BatchPush -> CB (B的实时接收)
        GW1-->>CA2: PushMsg(msg_id, conv_id, seq, payload)
        GW2-->>CB: PushMsg(msg_id, conv_id, seq, payload)
        CB-->>GW2: ClientAck(conv_id, seq)
    end
```

---

## 3. 消息可靠性三板斧：不丢、不重、有序

### 3.1 保序机制：会话级逻辑时钟 `Seq`

IM 不需要跨全系统的绝对物理时间排序，只需要**单个会话内的严格全序**。我们以每个 `conversation_id` 独立的单调递增整数 `seq`（1, 2, 3...）作为唯一排序依据。

#### `Seq` 发号器两阶段演进设计

下述两种发号器负责预留候选值。从 M5 起，对外确认的序号由 [MongoDB 追加事务](08-message-consistency.md)确定。
1. **M1–M2 落地版（Redis 原子递增 + DB 冷启动安全恢复）**：
   - 正常路径：执行 `INCR im:seq:conv:{conv_id}`，单次耗时 < 1ms。
   - **防 Redis 重启归零铁律**：Redis 首次访问某个 `conv_id`（不存在该 Key）时，**禁止直接 `INCR` 从 1 开始**！必须先执行 `EXISTS` / Lua 脚本判断：若 Key 缺失，获取会话级短锁 `lock:seq_init:{conv_id}` → 从 MongoDB 按 `{conversation_id: conv_id}` 逆序 `sort({seq: -1}).limit(1)` 查询当前最大 `seq`（索引覆盖查询，O(log N)）→ `SET im:seq:conv:{conv_id} <max_seq> NX` → 再执行 `INCR`。
   - 兜底保护：MongoDB `messages` 集合具备唯一索引 `{conversation_id: 1, seq: 1}`，即使极端故障导致发号冲突也会被数据库拦截并触发重试。
2. **M4 / 生产高可用演进版（DB 号段分配器 Segment Allocator）**：
   - 维护 `conversation_seq_segments(conversation_id PK, max_allocated_seq, step)`，每个 `message-svc` 实例或按 `conv_id` 一致性哈希的分配器批量申请一个号段（如 `step = 100`），内存中原子递增，耗尽 80% 时异步预申请下一段。彻底摆脱对 Redis 持久化的强依赖。

### 3.2 不丢机制：推拉结合（Push + Pull 空洞自愈）

> 工业级 IM 的核心共识：**服务端不要试图靠无限重推来保证弱网下的 100% 投递，而是靠「在线低延迟 Push + 客户端基于 Seq 的空洞检测与断点 Pull」形成绝对闭环。**

- **上行不丢**：客户端未收到 `ServerAck` 时，携带同一 `client_msg_id` 指数退避重试（2s / 4s / 8s）；服务端只有在 MongoDB 副本集事务（`messages` + `outbox_events` 集合）提交成功后才返回 `ServerAck`。
- **下行空洞检测与补拉**：
  - 客户端为每个会话本地持久化 `local_seq`。
  - 收到一条下行推送 `PushMsg(conv_id, seq)` 时：
    - 若 `seq == local_seq + 1`：连续无丢包，直接渲染入库并推进 `local_seq = seq`。
    - 若 `seq <= local_seq`：重复推送，直接幂等丢弃。
    - 若 `seq > local_seq + 1`：**检测到空洞 `[local_seq + 1, seq - 1]`**！客户端暂存乱序包（或展示占位），立即调用控制面 `SyncMessages(conv_id, from_seq=local_seq+1, to_seq=seq-1)` 精准补拉，补齐后按 `seq` 顺序入库展示。
- **断线重连 / 冷启动漫游同步（Two-Phase Sync）**：
  1. 客户端登录后调用 `SyncConversations(since_version)` 获取所有活跃会话的摘要与服务端最新 `max_seq`、`read_seq`。
  2. 对比本地各会话的 `local_seq < server_max_seq`，对存在差值的会话并发/按需分页调用 `SyncMessages(conv_id, local_seq+1, limit=50)` 拉取离线消息（大群按需在用户点进会话时再拉取，避免启动风暴）。

### 3.3 不重机制：三层幂等去重

| 环节 | 幂等键 | 保障方式 |
| --- | --- | --- |
| 发送入口（`message-svc`） | `(sender_id, client_msg_id)` | Redis 短期缓存（TTL 10min，存已生成的 `msg_id/seq`）+ MongoDB 复合唯一索引兜底；重发直接原样返回既有 `ServerAck` |
| 异步事件消费（`conversation-svc` / `delivery-svc` / `search-svc`） | `event_id` + 业务单调条件 | `GREATEST(max_seq, ?)`、`GREATEST(read_seq, ?)`、`consumed_events` 去重表 |
| 客户端本地存储 | `msg_id` / `(conversation_id, seq)` | 客户端 SQLite/IndexedDB 唯一约束去重 |

---

## 4. 单聊、小群与大群的混合扩散模型（Hybrid Fanout）

传统纯写扩散在万人群会引发写库风暴，纯读扩散在普通会话又会导致拉取复杂度飙升。本架构统一采用**“单份消息持久化 + 混合扩散路由”**：

| 会话类型 | 阈值与模式 | 消息正文存储 | 会话视图与未读更新 | 实时推送策略 |
| --- | --- | --- | --- | --- |
| **单聊（C2C）** | 固定 `WriteFanout` | `messages` 表存 1 份 | 异步更新收发双方 2 行 `user_conversations` | 定向推送给对方全部在线设备 + 发送者其他在线设备 |
| **普通群** | 创建时 ≤ 500 人或回落至 < 400 人<br>`WriteFanout` | `messages` 表存 1 份 | 更新群时间线，按每批 100 人更新成员的 `user_conversations` | 按 `gateway_id` 合并为 `BatchPush`，下发完整消息 `PushMsg` |
| **大群** | 超过 500 人后，直到低于 400 人<br>`ReadFanout` | `messages` 表存 1 份 | 推进群时间线和发送者已读进度，其他成员查询时动态计算未读数 | `delivery-svc` 推送轻量 `SyncNotify`，客户端补拉消息 |

### 扩散模式动态切换与迟滞防抖
- 阈值采用**迟滞区间（Hysteresis）**：成员数 `> 500` 触发 `GroupScaleModeChanged(WriteFanout -> ReadFanout)`；只有当成员数降至 `< 400` 才切回 `WriteFanout`，防止在 500 人边界频繁加退群导致模式抖动。
- `group-svc` 在同一次变更的成员事件和切换事件上写入相同的 `group_version`，成员事件也携带变更后的模式。群版本可跳号。会话服务分别跟踪群模式和每个成员的版本，同版本的两类事件可按任意顺序处理。迟到的其他成员事件仍可生效。
- `delivery-svc` 按发送时的模式选推送帧。`conversation-svc` 仅在首次建立时间线时用消息中的模式初始化。后续消息在事务内先锁群时间线，再按当前模式更新会话。写扩散核对成员目录，入群时从共享时间线补齐摘要和已记录的自发已读进度。读扩散保留个人已读、清空水位和设置，切回写扩散时补齐最新序号、摘要和未读数。
- 切换本身会推进同步版本。新消息推进群摘要或撤回最新消息时，共享时间线的 `revision` 递增。读扩散下，个人同步版本加上该成员上次更新以来的时间线变更次数，再与共享时间戳的微秒值取较大者。个人更新从这个版本继续递增，并记录当前 `revision`。这样即使节点时钟有偏差，个人置顶也不会抬高其他成员的同步游标。

**旧库升级**。先执行 [003_group_fanout.sql](../../deployments/migrations/postgres/im_conversation/003_group_fanout.sql)，再启动新消费者。旧群的 `fanout_mode` 初始为空。首次处理群成员、模式或消息接受事件时，消费者通过 `GetGroup` 和 `ListGroupMembers` 核对模式和成员，清除已离群的旧行，补齐缺失的在群成员。两次查询共用超时，群 ID、模式、人数或成员 ID 异常会使事务回滚。这两次 RPC 不提供跨服务原子快照，期间发生的成员变更仍由事件收敛。版本为 0 的历史事件缺少排序信息，升级前宜先处理积压，避免新旧消费者混跑。

**复验**。[双网关测试](../../tests/e2e/m5_fanout_test.go)将上下阈值都设为 3，按 `3 → 4 → 3 → 2` 连跑两轮。人数为 3 时分别保留写、读模式。在下一条消息到来之前先检查切换的增量同步，再校验推送帧、消息历史、摘要、已读、未读、置顶和清空水位。此测试验证边界行为，实际大群容量另行压测。

---

## 5. 多端同步、已读回执与消息撤回链路

### 5.1 已读回执与多端红点同步
1. 用户 A 在设备 1 上阅读了会话 `conv_id` 至 `seq = 120`，发送 `MarkRead(conv_id, read_seq=120)`。
2. `conversation-svc` 执行单调更新 `read_seq = GREATEST(read_seq, 120)`，若 `read_seq` 确实向前推进，则在同事务 Outbox 发布 `conversation.read_updated(user_id=A, conv_id, read_seq=120, source_device=D1)`。
3. `delivery-svc` 消费该事件执行双路推送：
   - **自同步（Self-Sync）**：推送给用户 A 除 D1 外的全部在线设备（D2/D3），即时清零其他端未读红点。
   - **对方回执（Peer Receipt）**：若为单聊，向对方 B 的在线设备推送 `ReadReceiptNotify(conv_id, peer_user_id=A, peer_read_seq=120)`，B 端将 `seq <= 120` 的自己发出的消息标记为“已读”。（群聊已读回执成本高，默认仅展示已读人数统计或按小群配置开启，不在大群广播明细）。

### 5.2 消息撤回（Recall）全链路
1. 客户端发起 `RecallMessage(msg_id)` → `message-svc` 校验聚合不变量（身份/群角色/2 分钟时间窗）→ 更新 `status = RECALLED` 并写入 Outbox 事件 `message.recalled`。
2. 异步三端联动：
   - `delivery-svc` 向在线参与方推送 `RecallNotify`。[Web 客户端](09-web-recovery.md)按会话和序号保存标记。原消息未到时，标记本身不推进连续水位。
   - [会话服务](../../services/conversation/internal/usecase/command/conversation_handler.go)按 `(conversation_id, msg_id)` 保存撤回标记。撤回先到时，原消息仍按原规则推进序号和已读进度，摘要只写 `[消息已撤回]`。原消息先到时，仅更新仍指向它的个人或群摘要。首次撤回推进同步版本，即便原文与提示相同。重放同一撤回不再推进版本。
   - [搜索服务](../../services/search/internal/adapter/outbound/opensearch/index_store.go)用原子脚本把文档替换为仅含 `recalled: true` 的标记。无论哪个事件先创建文档，后续接受事件都不能覆盖已有标记。搜索结果在索引刷新后收敛。内存后端只在进程存活期间保留索引和标记。

接受和撤回分别来自两个 Kafka 主题。会话服务在同一 PostgreSQL 事务内记录消费结果、获取消息级事务锁、读写标记并更新摘要。默认 `READ COMMITTED` 下，取锁和查标记分两条语句执行，等待者能看到刚提交的结果。群聊先锁共享时间线，再锁个人行。个人设置、已读和清空使用共享锁，撤回最新消息取得排他行锁后才分配同步版本。大群无需为每个成员复制撤回记录，代价是群内个人更新会与时间线写入互相等待。

`SyncMessagesByRange` 和 `GetMessagesByIDs` 返回撤回状态、原消息 ID、序号及撤回元数据，载荷为空。MongoDB 仍保留权威消息，撤回不负责物理删除媒体、备份或已下发副本。

**升级与回放**。先应用 [002_message_recalls.sql](../../deployments/migrations/postgres/im_conversation/002_message_recalls.sql)，再切换消费者。建表不会回填旧标记。重建索引或重放旧接受事件前，先用保留的撤回事件恢复标记。旧版本已记录的 `event_id` 也能补写缺失标记。旧消费者可能直接写回原文，应避免混用。现阶段没有自动清理标记，保留期需要覆盖可重放历史。

在专用测试集群中，启用 Compose 的 `search` 配置并等待 OpenSearch 就绪。以下用例自行创建和清理临时 PostgreSQL schema 和搜索索引。未设置测试地址时，相应用例会跳过。

```bash
M5_POSTGRES_DSN='postgres://im_user:im_pass@127.0.0.1:5432/im_conversation?sslmode=disable' \
M5_OPENSEARCH_URL='http://127.0.0.1:9200' \
go test -tags=integration -race -count=1 -v -run '^Test(Recall|Fanout)' \
  ./services/conversation/internal/adapter/outbound/postgres \
  ./services/search/internal/adapter/outbound/opensearch
```

---

## 6. 离线推送、背压限流与分布式故障演练

### 6.1 离线推送触发规则
- `delivery-svc` 为单聊和写扩散群中没有在线连接的接收者查询会话免打扰状态。已静音的用户不推送；查询失败时仍按未静音处理。读扩散群不触发离线推送。
- `delivery-svc` 按 `(msg_id, user_id)` 生成稳定事件 ID，向 Kafka `im.push.offline` 发布精简通知。`push-svc` 默认写入调试环形缓冲区；配置 Webhook 后还需同步收到 2xx 响应。接收方必须按 `Idempotency-Key` 持久去重。详见[通知重试与重放边界](10-kafka-recovery.md#各组如何去重)。

### 6.2 背压与过载保护
- **Gateway 层**：单连接令牌桶限流（如 20 msg/s 防恶意刷屏）、下行写队列有界缓冲（每连接默认 256 帧，满载则丢弃可补拉帧或断开慢消费者连接，防止 OOM）。上行默认逐帧串行调用 `SendMessage`，也可通过 `GATEWAY_SEND_BATCH_SIZE`（默认 1，最大 64）开启[同连接有序突发合并](13-send-ack-performance.md)，在不引入等待定时器的前提下合并同连接排队发送帧并保持 `MARK_READ_REQ` 屏障、逐条权限校验与旧版 `Unimplemented` 降级。
- **业务与 MQ 层**：消息接受事件以 `conversation_id` 为分区键。消费者在同一物理分区内顺序调用处理器，失败分区[暂停退避](10-kafka-recovery.md#提交条件与顺序)时可处理其他分区；同组多实例可分担分区。`delivery-svc` 默认串行，可[并发处理不同分区](12-delivery-performance.md)，不保证跨分区或跨主题顺序。投递按 `gateway_id` 合并推送目标，每次 `BatchPush` 最多 200 个目标，超时 2 秒。

### 6.3 本地多节点分布式故障演练清单（验收基准）
架构落地后，我们在 Docker Compose 环境中通过自动化集成测试验证以下 4 个核心故障场景：
1. **双 Gateway 跨节点通信**：Client A 连 `gateway-1`，Client B 连 `gateway-2`，互发消息与已读回执实时互通。
2. **Gateway 节点宕机自愈**：强杀 `gateway-1`，验证 `etcd` Lease 过期摘除、Client A 自动重连 `gateway-2` 并通过 `Seq` 补齐宕机期间 B 发送的消息。
3. **重复发包与消费重投幂等**：客户端并发发送 5 次相同 `client_msg_id`，验证仅落库 1 条、只提交 1 个 `seq`、未读数仅 +1。
4. **模拟弱网丢推送包自愈**：Gateway 刻意丢弃 `seq=5` 的下行推送，直接推送 `seq=6`，验证客户端检测空洞并自动 `SyncMessages` 补回 `seq=5` 按序展示。
