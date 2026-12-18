# 07. M5–M10 迭代路线图

更新于 2026-12-17 · M5 已完成主要场景的本地验收。M6.3 / M6.3.1 已完成发送路径精简、同连接有序批提交与可靠性加固；M6.4 已完成 Outbox Relay 流水线排水与投递服务分区批合并优化，25 条突发场景下 ACK P99、投递 P50 与投递 P99 均稳定达标；M6.5 已完成 1,000 / 10,000 空闲长连接、独立单聊扩容（100 对）、热点单会话、百人写扩散群、千人读扩散群、多端同步、1,000 连接双波次重连风暴与 3 分钟持续混跑+洪峰压测，并同步将网关空闲单连接协程减半（`4 → 2/conn`）、堆占用降低 59.1%；24 小时无人值守长稳与远端 Reliability CI 待独立环境跑完补录。**M7（Web 日常聊天体验）已完成全部三批次功能落地并通过 `make verify`（128 项前端单测）与 6/6 真实 Chrome 浏览器 E2E 验收**。M8–M10 为规划，各阶段按验收结果推进。

[前五个里程碑](05-repo-and-roadmap.md)建立了双网关、消息与会话服务、Web 客户端、追踪和故障演练能力。接下来先解决一个用户能直接感知的问题。服务重启后，下一条消息应当正常出现，未读只增加一条，刷新后也能恢复同一份历史。随后再验证不同负载下的时延，改善日常聊天体验，并向独立 SDK 和可运营的 IM 服务演进。

## 近期四轮交付

| 顺序 | 交付内容 | 如何验收 |
| --- | --- | --- |
| 1 | 登录注册校验、网关自动分配和调试覆盖、M5.1–M5.2 会话序号 | 浏览器登录、刷新、换账号，检查实际 WebSocket 目标。用真实 MongoDB 副本集复现并验证发号器重建、并发写入、重复请求和事务回滚 |
| 2 | 可靠重试、离线恢复、浏览器 E2E，分布式测试接入 CI | 丢 ACK、强制刷新、丢推送、断线重连后，核对 UI、IndexedDB 和服务端记录。验证异常用例确实执行，单列跳过项 |
| 3 | 端到端性能与容量专项 | 固定环境回放相同负载，提交分段耗时、吞吐、完整率、队列积压和恢复时间的前后对比 |
| 4 | 聊天体验首批功能 | 在长会话中引用、转发、切换草稿、加载历史和回到底部，核对滚动位置、未读分割线与跨会话隔离 |

```mermaid
flowchart LR
    M4[M4 分布式基线] --> M5[M5 可靠性]
    M5 --> M6[M6 性能与容量] --> M8[M8 高可用与运维]
    M5 --> M7[M7 Web 产品化] --> M9[M9 SDK 与多端]
    M8 --> M10[M10 生产发布]
    M9 --> M10
```

M5 的同步契约稳定后，M6 和 M7 可以并行。若提前对外运营，先完成 M10 中适用的安全与恢复检查。

## M5 · 消息可靠性与一致性

### 当前进度

| 范围 | 已验证 | 后续验收 |
| --- | --- | --- |
| 第一轮 · M5.1–M5.2 | 登录和网关选择已回归。[连续序号与幂等回执](08-message-consistency.md)覆盖重启、并发、重投和事务回滚 | 历史空洞修复、多进程热点容量 |
| 第二轮 · M5.3–M5.4 | [Web 消息恢复](09-web-recovery.md)覆盖丢 ACK 后刷新重发、乱序已读和清空期间的新消息。隔离集群实测同账号两个设备各补齐 1,000 条，打开会话后两端未读归零 | 扩展到群聊和多次断网。常规浏览器分页回归使用受控 HTTP 数据 |
| 第二轮 · M5.8 | 浏览器跨网关、丢推送补拉和手动重连已在本地通过。独立集群已跑通序号集成、Go E2E 和混沌演练 | [Reliability 工作流](../../.github/workflows/reliability.yml)已配置，首次远端运行结果待核验 |
| M5.5 | [撤回终态](03-distributed-system-design.md#52-消息撤回recall全链路)覆盖单聊、两种群扩散模式、并发置顶和旧库重放。真实 OpenSearch 与双网关 Chrome 乱序回归通过 | 已缓存的非末条消息若在离线期间被撤回，仍缺少独立的撤回增量同步 |
| M5.6 | [群扩散双向切换](03-distributed-system-design.md#扩散模式动态切换与迟滞防抖)在独立双网关集群完成两轮 `3 → 4 → 3 → 2`。8 条消息的历史、推送、摘要、已读和未读一致。PostgreSQL 覆盖乱序、并发、时钟偏差、迁移与事务回滚 | 测试阈值为 3 和 3。默认阈值 500 和 400 下的容量与延迟留到 M6。无版本旧事件无法还原完整顺序 |
| M5.7 | [Kafka 消费失败与重放](10-kafka-recovery.md)覆盖失败分区回退、死信确认、重启、双实例再均衡和定向重放。同一条会话死信跨重启重放三次，未读仍为 1，首次之后同步版本不变。搜索降级再恢复后，重放没有恢复已撤回的正文 | Kafka 采用至少一次投递。外部 Webhook 依赖接收方按键去重，投递和离线推送组禁止人工重放；远端 CI 尚待核验 |

M5.7 已完成本地验收。[M6 初测](#跨网关初测)发现接收方收到最后一批消息需约 2.3 秒。[M6.1 分段复测](11-outbox-performance.md)定位到消息事务提交后、开始发布前的等待。上表未完成的可靠性边界继续保留。

### 验收矩阵

把投递拆成三个可核查的状态。服务端 ACK 表示消息和 Outbox 已提交，客户端接收确认表示已同步到指定水位，已读回执表示用户阅读进度。由消息、投递和会话上下文分别维护，避免用发送成功推断对方已经收到或读过。

| 编号 | 优先级 | 故障或边界 | 通过条件 |
| --- | --- | --- | --- |
| M5.1 | P0 | 号段长 100，只使用 1–3 后重建发号器。另测发号后写入失败、Outbox 写失败 | 第四条已提交消息为 4。回滚无残留，下一条不跳号，ACK、消息和事件使用同一序号 |
| M5.2 | P0 | 同会话多实例并发、相同 `client_msg_id` 重投、缓存未命中 | N 条唯一消息对应连续 N 个已提交序号。相同发送者重试获得原始消息 ID、序号及时间，只有一个接受事件 |
| M5.3 | P0 | 已提交但 ACK 未返回，浏览器刷新后重试 | 持久化待发队列，重试复用原 ID。界面仅显示一条消息，失败可见、可手动重试 |
| M5.4 | P0 | 离线积累 1,000 条、跨页补拉、乱序已读、多端切换 | 历史按序补齐，无重复。已读不倒退，所有端未读与可见历史一致，清空水位有效 |
| M5.5 | P0 | 撤回早于原消息事件到达，或原事件重放 | 气泡、摘要和搜索最终都保持撤回结果，旧事件不能恢复正文 |
| M5.6 | P1 | 群规模跨过上下阈值并切回 | 读写扩散切换前后历史、摘要与成员已读进度一致，验证迟滞区间 |
| M5.7 | P1 | 消费失败、重启、死信与人工重放 | 记录幂等键、顺序约束、失败恢复和可观测指标。重放后无重复业务效果 |
| M5.8 | P1 | 浏览器跨网关通信、丢推送和网关宕机 | 验证真实 SDK 自动补拉、IndexedDB 水位及 UI。CI 区分轻量回归与需要独立集群的故障演练 |

`make verify` 覆盖静态检查、单测和 Web 构建。[浏览器用例](../../web/e2e/reliability.spec.ts)直接观察 Web SDK、界面、IndexedDB 和服务端历史。[Go E2E](../../tests/e2e/) 和 `make chaos` 另行执行，包含强杀网关的用例仅在专用测试环境运行。

## M6 · 性能与容量

[历史基准](../../README.md#测试故障演练与性能基准)使用 Apple Silicon、双网关、20 对会话、40 个连接、500 条消息和步长 20 的号段模式。下表保留这次样本的口径，以下目标仅用于首轮工程评估。

| 指标 | 历史样本 | 首轮目标 |
| --- | ---: | ---: |
| 发送 ACK P99 | 166.93 ms | < 100 ms |
| 跨网关投递 P50 | 1,322.97 ms | < 100 ms |
| 跨网关投递 P99 | 2,329.28 ms | < 300 ms |
| 完整率 | 500/500 | 扩大样本后仍为 100%，同时报告重复与错误 |
| 并发长连接 | 40 | 先验证 1,000，再验证 10,000 |
| 持续运行 | 未记录 | 24 小时，记录资源增长与积压恢复 |

### 跨网关初测

2026-12-15，M5.7 本地验收版本，Apple M5、32 GiB、Go 1.27.4。独立双网关集群运行 13 个 Go 进程，启用 MongoDB 副本集、Kafka 和 OpenSearch，`SEQ_ALLOCATOR_MODE=segment`、`SEQ_SEGMENT_STEP=20`，未开启 OTLP 导出。原开发集群同机运行。混沌演练与浏览器回归结束后未另做预热，连续三轮使用新账号。每轮 20 对单聊、40 条连接，每对不限速发送 25 条 `bench pair=<编号> seq=<序号>` 文本，全部跨网关。

在测试集群运行 `go run ./clients/cli-bench bench --pairs 20 --msgs 25 --output json`，非默认端口另传 `--api` 和 `--ws`。下表延迟单位为毫秒，吞吐单位为条/秒；每轮均为 500 次发送、500 次 ACK、500 条去重后投递，未报告错误或限流。

| 轮次 | ACK P50 / P99 | 投递 P50 / P99 | ACK 吞吐 | 接收完成吞吐 | 总耗时（毫秒） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 102.35 / 177.46 | 1,295.77 / 2,280.43 | 2,730.69 | 217.91 | 2,294.51 |
| 2 | 97.65 / 174.47 | 1,294.85 / 2,285.75 | 2,830.70 | 217.04 | 2,303.77 |
| 3 | 83.15 / 161.63 | 1,290.74 / 2,277.34 | 3,035.38 | 218.04 | 2,293.12 |

初测从建连完成后开始计时。ACK 吞吐以发送方完成为终点；接收完成吞吐按 `delivered_count × 1000 / duration_ms` 计算，包含等待接收方收齐消息的时间。当时的工具按客户端消息 ID 去重，未单列重复帧，也未采集分段 Trace。这组短时突发样本不代表持续容量。

### M6.1 · 压测校验与 Outbox 批量发布

[性能报告](11-outbox-performance.md)记录了原路径和批量路径各三轮的对照。关闭追踪时，各轮投递 P99 的中位数从 2,809.52 ms 降到 408.08 ms，接收完成吞吐从 177 提高到 1,213 条/秒，但 ACK P99 从 212.86 ms 升至 294.79 ms。**两项 P99 均未达标**。新工具已区分重复、异常与缺失的 ACK 和推送。

### M6.2 · ACK 分段诊断与投递分区并发

[交替复测](12-delivery-performance.md)中，关闭追踪、将投递并发从 1 调到 4，三轮投递 P99 中位数从 399.24 ms 降到 299.37 ms，接收完成吞吐从 1,241 提高到 1,654 条/秒。仍有一轮 P99 为 323.10 ms，投递 P50 和 ACK P99 也高于目标。默认保留单路处理，显式配置 `DELIVERY_PARTITION_WORKERS=4` 才复现四路对照。

### M6.3 · 发送路径精简与同连接有序批提交

[对照报告](13-send-ack-performance.md)在同环境验证了取消新消息前置 `FindByClientMsgID`、新增纯事务序号模式 `SEQ_ALLOCATOR_MODE=tx`，以及网关同连接有序突发合并（`GATEWAY_SEND_BATCH_SIZE=32`）配同会话单事务批提交。关闭追踪且投递四路并发时，25 条突发场景下发送 ACK P99 三轮中位数从 262.29 ms 降至 **49.06 ms**（三轮 45–50 ms，低于 100 ms 目标），ACK 吞吐从 1,828 提高到 10,034 条/秒，跨网关投递 P99 从 271.00 ms 降至 **175.63 ms**（全部批处理轮次低于 300 ms 目标），`message-svc` CPU 下降 75%。单条消息无等待惩罚；逐条权限/媒体校验、同连接顺序、`MARK_READ` 屏障、M5.2 幂等与事务提交后 ACK 均保持不变。投递 P50 仍有轮次高于 100 ms（主因集中入库后 Relay 单批 100 产生约 94 ms 等待），暂不宣布投递 P50 稳定达标。网关默认保留 `GATEWAY_SEND_BATCH_SIZE=1`，[Reliability CI](../../.github/workflows/reliability.yml) 显式开启 `32` 覆盖分布式与浏览器回归。

### M6.3.1 · 发送批处理可靠性修复与稳定性复测

针对 M6.3 代码审查中复现的 1 项 P1 与 4 项 P2 问题，已完成代码、回归测试与本机 Go 1.27.4 / Docker 实跑验收（详见 [M6.3 报告](13-send-ack-performance.md#m631-可靠性修复与五轮稳定性复测)）：

1. **分离客户端 `RequestID` 与内部 `TraceID` 并前置校验 Kafka 记录体积（P1）**：新增 `obs.WithRequestID` 隔离客户端关联 ID，限制 `x-trace-id` 长度，并在 `encodeOutboxRecord` 提交前校验 Kafka v2 单条记录体积不超过 `1,000,012` 字节；批内超限单条回退逐条拒绝，不污染同批正常消息。
2. **网关批量合并增加 3 MiB 序列化字节预算（P2）**：`dispatchLoop` 按条数与估算字节数双重上限分批（低于 gRPC 默认 4 MiB 接收限制），保持单连接 FIFO 顺序与 `MARK_READ` 屏障。
3. **补全 Snowflake 发号失败的幂等 ACK 恢复（P2）**：单条与批量路径在 `NextID()` 失败（如时钟回拨）时通过 `fallbackOrError` 回查已提交消息并恢复原 ACK，仅对新消息报错。
4. **批内按连续会话段校验并落库、对齐 5 秒超时预算（P2）**：`executeUniqueSegment` 改为按连续会话段完成校验与持久化，并在有已校验待提交消息时保留提交预算（上限 1 秒），网关单条与批量 RPC 超时统一收敛在客户端 5 秒 ACK 预算内。
5. **修复 Reliability CI 故障重启配置漂移（P2）**：将 `GATEWAY_SEND_BATCH_SIZE` 与 `GATEWAY_CHAOS_ENABLED` 提升至 job 级 `env`，并在 `gateway-1` SIGKILL 恢复后复核 `send_batch_size` 与双网关 `im_gateway_send_batches_total` 计数。

本机已完成 `make verify`、11 项 MongoDB/Redis 序号与批提交集成测试（`-race -count=3`）、4 项 Kafka 集成测试、4 项 Outbox Relay 集成测试、16 项 PostgreSQL/OpenSearch 投影测试与独立集群 4/4 混沌演练，并在独立集群完成 5 轮 `m63-tx-b16` vs `m63-tx-b32` 交替稳定性复测：两项配置在修复后均无性能回归，且 5 轮中各有 4 轮投递 P50 超过 100 ms（中位数 107.08 vs 103.05 ms），确认仅靠缩小网关批大小无法让投递 P50 稳定达标，瓶颈在下游 Outbox Relay 排水速度。

### M6.4 · Outbox Relay 流水线排水与投递分区批合并

2026-12-17，基线 `f7af537`（`SEQ_ALLOCATOR_MODE=tx`、`GATEWAY_SEND_BATCH_SIZE=32`、`DELIVERY_PARTITION_WORKERS=4`）。围绕 M6.3 追踪定位到的下游排水瓶颈，在保持 M5.7 分区顺序、至少一次投递、租约防覆盖与 DLQ 隔离语义不变的前提下完成两层优化：

1. **MongoDB Outbox Relay 流水线化与往返精简**（[mongo_store.go](../../pkg/outbox/mongo_store.go)、[relay.go](../../pkg/outbox/relay.go)）：`eligibleAt` 对齐联合索引 `{status: 1, locked_until: 1, created_at: 1}`；全为新 `PENDING` 且无争抢时 `claimBatch` 跳过第三次 `Find` 回读（3 → 2 次 MongoDB 往返，遇争抢/重试/过期租约自动回退）；`settleBatch` 将成功记录合并为单条 `UpdateMany`；`drainMongo` 将第 N 批的 MongoDB 结算与第 N+1 批的领取/Kafka 发布流水线重叠（单槽有界，退出前必 `join`，保持严格顺序发布）。默认仍保留 `OUTBOX_BATCH_SIZE=100`，[Reliability CI](../../.github/workflows/reliability.yml) 显式启用 `256` 并覆盖新增 `TestMongoRelayPipelinedDrain`。
2. **投递服务分区内单聊批合并与 3 MiB 推送预算**（[consumer.go](../../pkg/mq/kafka/consumer.go)、[router.go](../../services/delivery/internal/router/router.go)）：`ConsumerGroup` 新增 `RunWithBatch`（拉取上限提至 256，保留逐条 OTLP `kafka.consume` Span 与重试/DLQ 前缀语义）；`delivery-svc` 对同分区连续在线单聊 `im.message.accepted` 合并为单次 `BatchQueryOnlineSessions` 与按网关单次 `BatchPush`（同时受 200 条与 3 MiB 线字节预算约束，保持严格偏移顺序）；遇离线目标、群消息、撤回或异常记录即在边界截断回退逐条路径。

同机端口隔离 13 进程双网关集群（Go 1.27.4 / Docker 29.8.2，原开发集群同机运行）5 轮交替对照（关闭 OTLP，共 10,000 条突发 + 400 条单条，零重复/错误/限流，延迟单位 ms，吞吐单位条/秒）：

| 配置 | 单条 ACK P50 / P99 | 突发 ACK P50 / P99 | 突发投递 P50 / P99 | ACK 吞吐 | 接收完成吞吐 | `message / delivery` CPU（ms） | `message / delivery` 分配（MiB） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `base`（`f7af537`，`ob=100`） | 7.54 / 8.37 | 36.33 / 40.58 | 86.60 / 147.00 | 11,759.2 | 3,322.1 | 79 / 122 | 31.4 / 11.3 |
| `m64-relay`（仅 Relay，`ob=100`） | 6.60 / 6.87 | 35.57 / 37.68 | 87.57 / 132.54 | 13,140.9 | 3,663.0 | 73 / 120 | 26.2 / 11.6 |
| `m64-full-100`（Relay + 批投递，`ob=100`） | 6.92 / 7.20 | 34.95 / 36.80 | **65.38 / 83.44** | 13,331.6 | **5,852.0** | 74 / **17** | 26.3 / **2.9** |
| `m64-full-256`（Relay + 批投递，`ob=256`） | 6.95 / 7.00 | 40.26 / 44.65 | **54.19 / 64.19** | 11,092.0 | **7,649.8** | 71 / **12** | 26.1 / **2.6** |

- `m64-full-256` 全部 5 轮均稳定低于首轮延迟目标：ACK P99 落在 35.44–49.31 ms（< 100 ms），投递 P50 落在 **45.84–60.58 ms**（< 100 ms），投递 P99 落在 **57.72–70.55 ms**（< 300 ms，较基线下降 **56.3%**）；接收完成吞吐提高至 **2.30 倍**，`delivery-svc` 单轮 CPU 下降 **90.2%**、堆分配下降 **77.0%**。
- 开启 OTLP 全采样 3 轮交替对照（每轮回收 **500/500** 完整链路）：`m64-full-256` 相比 `base` 将 `outbox_wait` P99 从 111.09 降至 **27.67 ms（-75.1%）**、`pub_to_poll` P99 从 17.04 降至 **2.55 ms（-85.0%）**、`poll_to_del` P99 从 32.14 降至 **2.41 ms（-92.5%）**，投递 P50 / P99 从 124.89 / 174.66 降至 **54.83 / 68.84 ms**（3 轮全部低于目标）。独立集群 4/4 混沌演练与全套 `-race` 单测/集成测试通过。

### M6.5 · 分级容量与持续稳定性验证

2026-12-17，基于 `9141106`（M6.4）在 `cli-bench` 新增 `capacity` 分级容量与 Prometheus 实时采集套件（[scenarios.go](../../clients/cli-bench/internal/capacity/scenarios.go)、[soak.go](../../clients/cli-bench/internal/capacity/soak.go)），在端口隔离 13 进程双网关集群（`tx` 模式、`GATEWAY_SEND_BATCH_SIZE=32`、`OUTBOX_BATCH_SIZE=256`、`DELIVERY_PARTITION_WORKERS=4`、`GROUP_READ_FANOUT_THRESHOLD=500`）上完成 8 类负载验证，详见 [M6.5 报告](14-capacity-and-soak-performance.md)：

1. **空闲长连接（1,000 / 10,000）与网关容量优化**（[handler.go](../../services/gateway/internal/ws/handler.go)）：基线 10,000 连接暴露每条空闲连接占用 `4.00` 协程与 `43.44 KiB` 堆内存。启用 `WriteBufferPool`、收紧初始读缓冲至 2 KiB，并将 `dispatchLoop` 改为首次 `SEND_MSG_REQ` / `MARK_READ_REQ` 懒启动且去掉冗余取消监听协程后，冷启动 10,000/10,000 全量通过（建连 P50 `6.43 ms`、持连探测 ACK P50 `4.46 ms` / 投递 P50 `8.89 ms`），双网关单连接成本降至 **Heap `17.76 KiB`（-59.1%）**、**RSS `37.27 KiB`（-38.0%）**、**协程 `2.00/conn`（-50.0%，总协程 40,093 → 20,090）**，断连后连接与协程全部归零无泄漏。
2. **分级业务负载全部 100% 完整率、零重复零错误、结束后全分区 Kafka `LAG = 0`**：
   - **独立单聊 100 对 × 25 条**：2,500/2,500，1.047 s 完成（ACK P50/P99 `300.73 / 1,039.62 ms`，下游投递增量仅 ~16 ms，瓶颈转移至单节点 MongoDB 并发事务）。
   - **热点单会话（10 路并发 × 30 条）**：300/300 ACK、3,000/3,000 投递，`seq` 严格连续 1..300（ACK P99 `118.13 ms`、投递 P99 `261.48 ms`）。
   - **百人群写扩散（100 成员、`FANOUT_MODE_WRITE`）**：50 条消息全员 4,950/4,950 `PUSH_MSG`（ACK P99 `49.00 ms`、投递 P99 `117.63 ms`）。
   - **千人群读扩散（1,000 成员、`FANOUT_MODE_READ`）**：15 条消息全员 14,985/14,985 `SYNC_NOTIFY`（ACK P99 `13.82 ms`、通知 P99 `145.51 ms`），10/10 抽样 `SyncMessages` 补拉一致，`conversation-svc` CPU 仅 41.7 ms。
   - **多端同步（20 对 × 3 端跨网关）**：对端 600/600 + 发送端自同步 400/400，源设备回显错误 0（投递 P99 `43.62 ms`）。
   - **重连风暴（1,000 连接强断全量重连 × 2 波）**：114.6 ms / 270.1 ms 全量恢复（重连 P50/P99 `21.48 / 212.53 ms`），风暴后探测 20/20，Presence `UnregisterCAS` 无丢会话。
   - **3 分钟持续混跑 + 洪峰 + 百人群（Soak）**：12 个 15 秒窗口累计 **19,500/19,500 ACK、20,480/20,480 投递（100%）**，全程 ACK P50/P99 `9.07 / 69.34 ms`、投递 P50/P99 `16.91 / 92.95 ms`，各服务 Heap/RSS/协程平稳锯齿无上涨，每次 500 条洪峰后下一窗口即恢复至投递 P99 ~26 ms。

### 下一步验证

1. 在独立常驻环境中执行完整 **24 小时连续 `soak`**（`cli-bench capacity --scenario soak --duration 24h --sample-interval 5m`），补录 24 小时资源曲线与远端 Reliability CI 首次运行结果。
2. 随后按路线图推进 **M7（Web 日常聊天体验）** 或 **M8（多实例高可用与运维）**。

## M7 · Web 日常聊天体验

**状态：已完成本地交付与真实浏览器 E2E 验收（2026-12-17）。** 复用 `im.common.v1.MessagePayload.ext` 零破坏扩展线协议（承载 `reply_to` 引用元数据与 `forward_bundle` 合并转发包），保持与 M5 同步、撤回终态、清空水位和 IndexedDB 账号/设备隔离契约完全兼容。

| 批次 | 功能 | 落地实现与验收结果 |
| --- | --- | --- |
| 高频聊天 | 引用与定位、单条和合并转发、独立草稿、向上分页、虚拟列表、未读分割线、回到底部、粘贴图片、表情回应、上传进度与重试、桌面通知 | 基于 `@tanstack/react-virtual` 动态测高虚拟列表，上翻分页与收到新消息期间通过 `scrollHeight` 锚点补偿保持阅读位置稳定；点击引用块自动定位原消息（含跨页向上补拉），原文撤回/清空时明确提示「原消息已撤回 / 已被清空」；会话草稿按 `conversationId` 持久化隔离并展示 `[草稿]` 标记；支持剪贴板粘贴图片、XHR 上传进度条与失败一键重试、多选单条/合并转发与桌面通知 |
| 社交与群组 | 资料卡、好友备注和分组、群公告、群昵称、邀请审批、二维码、管理通知、置顶消息、`@我` 聚合、小群已读详情、媒体分类 | 新增 `UserProfileModal`（简介、本群昵称、备注与自定义分组）、`MediaGalleryDrawer`（图片/文件/外链三类归档与定位）；`GroupDrawer` 区分群主/管理员与普通成员权限，提供群公告发布、本群昵称、入群审批开关与待审批队列、群二维码名片、管理动态日志；`ChatPanel` 支持群置顶消息条、`@我` 聚合跳转与小群逐成员已读详情弹窗 |
| 交互完善 | 响应式、主题、快捷键、多语言、多选与缓存管理，区分普通使用和 DevTools 调试 | 新增 `SettingsModal` 支持浅色/深色/跟随系统主题、`zh-CN / en-US` 双语切换、桌面通知权限开关、普通聊天视图 vs DevTools 调试抽屉切换、IndexedDB 缓存统计/清理非当前会话/重建同步，以及 `⌘K`、`⌘/`、`⌘⇧D`、`Alt+↑/↓`、`Esc` 全局快捷键与移动端单栏自适应导航 |

- **验证记录**：
  - `make verify` 全绿：Go 全包 `vet` + `-race` 测试、`tsc -b --noEmit`、Vitest **11 个测试文件 / 128 项单测**（含新增 `message-meta.test.ts`、`experienceStore.test.ts`、`m7-experience.test.ts`）以及 Vite 生产构建全部通过。
  - 真实 13 进程双网关集群 + Chrome Playwright E2E **6/6 全部通过**（`18.7s`）：覆盖 [m7-experience.spec.ts](../../web/e2e/m7-experience.spec.ts)（引用回复与跨端渲染、原文撤回联动、表情回应、跨会话草稿隔离、多选合并转发、设置/多语言/缓存管理/模式切换与移动端适配）与全部 4 项 [reliability.spec.ts](../../web/e2e/reliability.spec.ts) 回归用例。

## M8 · 高可用与运维

**状态：已完成多实例高可用演练、优雅摘流、维护 CLI 与独立运维管理端交付（2026-12-18）。** 详见 [M8 高可用与运维报告](15-ha-and-ops-report.md) 与可复现脚本 [scripts/m8-ha-drills.sh](../../scripts/m8-ha-drills.sh)。

- **网关五阶段优雅下线**：`services/gateway` 收到 `SIGTERM`/`SIGINT` 后依次进入 `draining`（`/readyz` 与 `/ws` 返回 `503` + `Retry-After: 1`）→ etcd 反注册 → 缓冲窗口冲刷在途请求 → 分波次冲刷发送队列并下发 RFC 6455 `1001 Going Away`（绝不下发 `KICK_NOTIFY`）→ `WaitDrained` 等待连接清理与 `Presence.UnregisterSession` 完成。单测 [drain_test.go](../../services/gateway/internal/ws/drain_test.go) 通过 `-race`。
- **离线运维维护工具（`clients/cli-ops`）**：默认 Dry-Run，显式 `--execute` 执行 `cleanup-outbox`（对齐 MongoDB `int16` 与 PostgreSQL `SMALLINT` 状态码）、`cleanup-orphan-media`（安全清理 MinIO 孤儿对象与过期 `UPLOADING`）、`rebuild-search`（扫描 MongoDB 重建 OpenSearch 并为已撤回消息写入 `{recalled: true}` 墓碑）。
- **独立授权运维管理端（`services/ops-admin`）**：`operator`/`viewer` Bearer 鉴权（`401`/`403`/`200`）、全请求 JSONL 审计日志与硬编码 `metadata-only` 隐私策略（仅展示服务注册、在线连接、Outbox/Kafka 积压与存储摘要，不暴露消息正文）。
- **8/8 实机演练通过**：2× `message/conversation/delivery/gateway` 稳态 100/100；`delivery-svc-2` 停机重平衡 `2,445 ms`（100/100，P99 `77.16 ms`）；`gateway-1` 优雅摘流 `299 ms` 无中断切换（P99 `65.89 ms` → 回归 `80.35 ms`）；Redis（`307 ms`）、Kafka（`4,377 ms`）、MongoDB `rs0`（`1,290 ms`，重启前后 `2,539 == 2,539` 零丢失）故障自动恢复；PostgreSQL `pg_dump` 隔离恢复 `469 ms`（`606 == 606`、MD5 一致）；实库清理 `93` 条 PG + `696` 条 MongoDB Outbox 与 `4` 个孤儿 MinIO 对象 + `8` 条过期上传记录。

## M9 · SDK 与多端

**状态：已完成独立 TypeScript / Go SDK 抽离、跨版本协议验证与双网关实机跨端互通（2026-12-18）。** 详见 [M9 SDK 与多端报告](16-sdk-and-multiclient.md) 与互通脚本 [scripts/m9-sdk-interop.sh](../../scripts/m9-sdk-interop.sh)。

- **独立 TypeScript SDK（`sdk/ts`，`@im-ddd/sdk`）**：零 React/Zustand/Vite 依赖（仅 `@bufbuild/protobuf`），提供连接状态机、事件总线、可插拔 `IMStorageAdapter`（内置 `MemoryStorageAdapter`）、`SeqGapTracker`、同 `clientMsgId` 幂等重传、`1001 Going Away` 快速节点轮转、SHA-256 媒体上传与无 React Node.js 示例；4/4 Vitest 与 ESM 构建通过。
- **独立 Go SDK（`sdk/go/imclient`）与 CLI 聊天端**：完整对称实现（鉴权、心跳、`1001` 切节点、幂等重传、`GapTracker` 自动补拉、已读与撤回事件）及可交互/脚本化 CLI 示例 [sdk/go/examples/chat/main.go](../../sdk/go/examples/chat/main.go)；`-race` 单测通过。
- **跨版本兼容与实机互通验证**：双 SDK 容忍未知未来命令号（`999`）、高版本帧（`v3`）与扩展键（`ext`）；真实 13 进程双网关集群上 headless Node.js TS SDK（`gw-1`）↔ Go SDK CLI（`gw-2`）完成双向消息、自定义 `ext` 透传、`SEND_MSG_ACK` 缺口自动补拉、实时已读回执与断线后 `syncAll()` 4/4 单调补拉，全仓 `make verify` 全绿。

## M10 · 生产发布

**状态：已完成生产配置/密钥管理、TLS 1.3/WSS、版本化迁移、Helm Chart、安全核验与全流程实机演练，发布 `v1.0.0`（2026-12-18）。** 详见 [M10 生产发布与 SLO 报告](17-production-release-and-slo.md)、[CHANGELOG.md](../../CHANGELOG.md) 与 [scripts/m10-release-drill.sh](../../scripts/m10-release-drill.sh)。

- **分环境配置与密钥管理**：新增 [dev / staging / prod 环境模板](../../deployments/env/) 及 `pkg/config.ResolveSecret`（支持 Kubernetes/Docker `*_FILE` 密钥文件挂载，无生产明文默认值）。
- **TLS 1.3 / WSS 全链路加密**：`api-gateway`（HTTPS）、`gateway`（WSS + `GATEWAY_RELEASE_VERSION` etcd 版本元数据）与 `ops-admin`（HTTPS）原生支持 TLS 1.2/1.3；`sdk/go/imclient` 同步支持自定义 CA 校验。
- **版本化迁移**：升级 [scripts/migrate.sh](../../scripts/migrate.sh) 记录 `schema_migrations` 版本与 SHA-256 校验和，支持幂等跳过、防篡改校验与 `--status` 查询。
- **Kubernetes / Helm Chart**：新增 [deployments/helm/im-ddd/](../../deployments/helm/im-ddd/)（含全 13 服务探针/资源上下限/非 root 只读文件系统安全上下文、PDB、HPA、`pre-upgrade` 迁移 Hook Job、TLS 1.3/WSS Ingress、灰度部署与隔离管理端口的 NetworkPolicy）。
- **安全与实机演练证据**：[scripts/security-check.sh](../../scripts/security-check.sh) 19/19 核验 `SECURITY.md` 清单通过；[scripts/m10-release-drill.sh](../../scripts/m10-release-drill.sh) 实测通过全新版本化迁移（`6,235 ms`，二次复跑 8/8 幂等跳过）、TLS 1.3 HTTPS/WSS 跨网关互通（chaos 返回 `404`、`ops-admin` `_FILE` 鉴权 `401/403/200`）、灰度升级 `v1.0.0 ↔ v1.0.1-canary` 与 **`27 ms`** 无损回滚，以及 PostgreSQL（`485 ms`，`620==620` 且 MD5 一致）+ MongoDB（`487 ms`，`2,659==2,659`）灾备恢复。

## 后续决策与备选方向

- 重要设计记录背景、备选方案、取舍、失败路径、验证方法和回滚影响。优先记录 Seq、消息顺序、Outbox 投递、未读计算和扩散切换，再按需沉淀 ADR、压测报告与运维手册。
- 跨域事件逐条明确生产者、消费者、幂等键、乱序行为、重放方式与收敛时间。重点覆盖消息接受和撤回、群成员退出、群规模变化和已读更新。
- Bot/Webhook、组织与多租户、编辑历史、话题、定时消息、冷热分层、AI 摘要、音视频、端到端加密和跨地域部署保留为候选。进入里程碑前再确定用户场景、数据边界与成本。
