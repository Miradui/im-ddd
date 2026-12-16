# 13. 发送路径精简与同连接有序批提交

2026-12-15 · [M6.3](07-iteration-roadmap.md) · 基线 `c8383a9`。关闭追踪、保持投递四路并发时，通过取消新消息前置 MongoDB 幂等读、增加纯事务序号模式 `SEQ_ALLOCATOR_MODE=tx`，并在网关开启同连接有序突发合并（`GATEWAY_SEND_BATCH_SIZE=32`）配同会话单事务批提交，25 条突发场景下发送 ACK P99 三轮中位数从 **262.29 ms** 降至 **49.06 ms**（**-81.3%**），ACK 吞吐提高至 **5.5 倍**；跨网关投递 P99 从 **271.00 ms** 降至 **175.63 ms**（**-35.2%**），且三轮全部低于 300 ms。单条消息无额外等待惩罚。**投递 P50 仍有轮次高于 100 ms（如 `m63-tx-b32` 首轮 117.90 ms），暂不宣布投递 P50 稳定达标**。

## 同环境交替对照

沿用 [M6.2](12-delivery-performance.md) 的硬件与双网关拓扑：Apple M5、32 GiB、Go 1.27.4，独立双网关 13 进程，MongoDB 单节点副本集、Kafka 6 分区、OpenSearch，`DELIVERY_PARTITION_WORKERS=4`，原开发集群同机运行。每轮先预热 20 对 × 1 条，再分别测单条（20 对 × 1 条）与突发（20 对 × 25 条，全部跨网关），使用 `cli-bench --by-pos` 直接按发送位置统计 ACK。

每组按轮换顺序交替运行 3 轮，配置切换时只重启 `message-svc`、`gateway-1` 与 `gateway-2`，其余进程不重启。以下每格为三轮中位数，不合并样本；延迟单位 ms，吞吐单位条/秒。

### 关闭 OTLP 导出（6 配置 × 3 轮，单条 360 条 + 突发 9,000 条）

全部 18 轮突发共 9,000 条消息和 18 轮单条共 360 条消息均收到合法 ACK 与推送，观察窗口内重复、异常、错误和限流均为 0。

| 配置 | 序号模式 | 批上限 | 单条 ACK P50 / P99 | 突发 ACK P50 / P99 | 第 1 条 / 第 25 条 P50 | 突发投递 P50 / P99 | ACK 吞吐 | 接收完成吞吐 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `base-seg-b1`（M6.2 基线） | `segment` (20) | 1 | 14.32 / 20.53 | 128.74 / 262.29 | 19.82 / 253.08 | 157.44 / 271.00 | 1,827.5 | 1,781.2 |
| `m63-seg-b1`（去前置查库） | `segment` (20) | 1 | 16.28 / 23.54 | 188.85 / 328.23 | 19.34 / 318.62 | 208.97 / 342.08 | 1,466.2 | 1,420.8 |
| `m63-tx-b1`（纯事务序号） | `tx` | 1 | 15.67 / 15.86 | 105.52 / 213.61 | 9.92 / 211.28 | 136.35 / 231.48 | 2,317.7 | 2,135.6 |
| `m63-seg-b32`（号段 + 批 32） | `segment` (20) | 32 | 12.11 / 12.37 | 41.04 / 45.81 | 12.34 / 40.57 | 93.42 / 151.26 | 10,701.1 | 3,214.9 |
| `m63-tx-b16`（纯事务 + 批 16） | `tx` | 16 | 7.67 / 7.88 | 37.08 / 51.29 | 11.39 / 49.65 | 93.78 / 137.80 | 9,470.5 | 3,540.1 |
| `m63-tx-b32`（纯事务 + 批 32） | `tx` | 32 | 13.10 / 13.36 | 43.86 / 49.06 | 13.47 / 43.42 | 99.18 / 175.63 | 10,033.6 | 2,794.0 |

按运行先后保留突发测试全部 3 轮的 P99 与投递 P50（ms），不剔除慢样本：

| 配置 | ACK P99（3 轮） | 投递 P50（3 轮） | 投递 P99（3 轮） |
| --- | --- | --- | --- |
| `base-seg-b1` | 262.29、279.33、240.66 | 157.44、159.18、154.97 | 271.00、300.36、259.33 |
| `m63-seg-b1` | 248.58、328.23、335.43 | 130.59、208.97、245.74 | 264.04、342.08、355.33 |
| `m63-tx-b1` | 211.54、221.39、213.61 | 120.57、148.98、136.35 | 222.15、235.16、231.48 |
| `m63-seg-b32` | 47.19、45.81、43.44 | 101.17、90.04、93.42 | 149.19、161.18、151.26 |
| `m63-tx-b16` | 55.75、51.16、51.29 | 93.78、95.96、90.68 | 137.80、137.63、138.17 |
| `m63-tx-b32` | 49.06、45.11、49.51 | 117.90、99.18、98.78 | 189.64、175.63、156.50 |

**单独精简逐条往返无法把 25 条突发压到 100 ms 以下，且 `m63-seg-b1` 样本不足以证明单独取消前置查库带来稳定收益。** 串行模式下，即使改为 `tx` 消除冷启动 3 次号段查询（第 1 条 P50 从 19.82 降至 9.92 ms），剩余 24 条仍须串行经历 24 次 MongoDB 副本集事务提交，ACK P99 仍停在 213.61 ms（`m63-seg-b1` 在本地同机争用下出现两轮抖动至 328–335 ms）。开启同连接有序合并后，无论底层使用 `segment` 还是 `tx`，`batch=16` 和 `batch=32` 全部 9 轮的 ACK P99 均落在 **43–56 ms**、投递 P99 均落在 **137–190 ms**。对比 `m63-tx-b16` 与 `m63-tx-b32`，前者 ACK P99 仅高 2.23 ms，而投递 P99 降低 21.5%（137.80 vs 175.63 ms）、接收完成吞吐提高 26.7%（3,540.1 vs 2,794.0 条/s），且三轮投递 P50 均低于 100 ms，后续优先对两者做多轮交替稳定性复测。

### 开启 OTLP 全采样（3 配置 × 3 轮，4,500 条完整链路）

每轮 500 条消息全部在 Jaeger 回收完整链路（`500/500`），同样零丢失、零重复、零错误。

| 配置 | 单条 ACK P50 / P99 | 突发 ACK P50 / P99 | 第 1 条 / 第 25 条 P50 | 突发投递 P50 / P99 | ACK 吞吐 | 接收完成吞吐 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `base-seg-b1` | 14.68 / 17.16 | 139.40 / 266.38 | 20.31 / 264.37 | 185.22 / 289.30 | 1,804.6 | 1,713.8 |
| `m63-tx-b1` | 11.56 / 12.35 | 124.27 / 227.70 | 12.43 / 226.08 | 152.27 / 252.10 | 2,126.8 | 1,955.1 |
| `m63-tx-b32` | 9.40 / 9.60 | 51.05 / 55.26 | 18.70 / 50.60 | 117.14 / 187.58 | 8,989.9 | 2,628.6 |

## 分段追踪与下一瓶颈

下表为 OTLP 全采样三轮对应区间 P99 的中位数（ms），除标明外均为每轮 500 条的统计；区间存在包含与重叠，不可直接相加。

| 区间 / 指标 | `base-seg-b1` | `m63-tx-b1` | `m63-tx-b32` |
| --- | ---: | ---: | ---: |
| 完整链路数（每轮） | 500 | 500 | 500 |
| 新消息前置 `mongo.find_by_client_msg_id` 次数 | 500 | 0 | 0 |
| 逐条权限校验 `CheckCanSendSingle` 次数 / P99 | 500 / 2.31 | 500 / 2.53 | 500 / 3.00 |
| 客户端帧时间至 `ws.send_msg` 开始（总体 P99） | 257 | 221 | 21 |
| 其中第 1 条 / 第 25 条处理前等待 P50 | 0 / 256 | 0 / 220 | 0 / 18 |
| 网关 `ws.send_msg` | 28.90 | 17.15 | 37.55 |
| 单条事务 `mongo.append_with_outbox` | 12.78 | 14.76 | 12.81（首条） |
| 批量事务 `mongo.append_batch_with_outbox`（中位批大小 23） | — | — | P50 11.20 / P99 16.57 |
| 其中批量 Outbox 写入后至事务结束（提交与清理） | — | — | 11.63 |
| 事务/请求结束至 `outbox.publish` 开始 | 44.40 | 38.81 | 94.45 |
| `outbox.publish` 至 Kafka 确认 | 2.38 | 2.46 | 3.74 |
| 发布开始至投递服务 `PollRecords` 返回 | 3.86 | 2.71 | 26.43 |
| `PollRecords` 返回至投递处理器开始 | 20.41 | 17.70 | 30.22 |
| 投递服务消费处理器 | 2.38 | 1.86 | 1.91 |

**诊断结论：**

1. **写入侧 500 次串行事务压缩为约 30 次批事务。** `m63-tx-b32` 每轮发出约 29–33 批（覆盖 491–493 条，中位批大小 23），每批 20 余条消息共享一次 MongoDB 副本集事务提交（P50 11.20 ms、P99 16.57 ms），同时仍保留逐条 `CheckCanSendSingle`（每轮 500/500 次、P50 0.69 ms、P99 3.00 ms，且每条 ACL 与 Outbox 记录均挂在各自消息的独立 W3C `traceparent` 下）。
2. **下一阶段瓶颈已转移至 Outbox Relay 排水速度。** 500 条消息如今在约 45 ms 内集中写入 `outbox_events`，而 Relay 仍为单循环、每批最多领取 100 条，至少需要 5 轮领取-发布-结算循环才能排空，导致 `outbox_wait` P99 从 44.40 ms 升至 **94.45 ms**，`pub_to_poll` 和 `poll_to_del` 亦因突发放大分别升至 26.43 ms 和 30.22 ms。这也是 `m63-tx-b32` 投递 P50 徘徊在 99–118 ms、未能稳定低于 100 ms 的直接原因。

### 资源开销（关闭 OTLP，三轮中位数）

以 `message-svc / delivery-svc` 顺序列出每轮 500 条突发压测前后 `/metrics` 差值（RSS 为结束快照；批次数与批内条数为 `gateway-1 + gateway-2` 合计）。

| 配置 | CPU（ms） | RSS（MiB） | Go 累计分配（MiB） | 批 RPC 数 / 批内条数 |
| --- | ---: | ---: | ---: | ---: |
| `base-seg-b1` | 306 / 106 | 42 / 33 | 49.6 / 11.6 | 0 / 0 |
| `m63-seg-b1` | 275 / 107 | 42 / 33 | 45.3 / 12.0 | 0 / 0 |
| `m63-tx-b1` | 280 / 108 | 42 / 33 | 44.7 / 11.6 | 0 / 0 |
| `m63-seg-b32` | 80 / 122 | 48 / 33 | 32.2 / 11.8 | 31 / 491 |
| `m63-tx-b16` | 91 / 112 | 47 / 33 | 31.9 / 11.4 | 51 / 491 |
| `m63-tx-b32` | 76 / 125 | 48 / 33 | 31.7 / 11.6 | 33 / 493 |

批提交将 `message-svc` 单轮 CPU 从 **306 ms 降至 76 ms（-75.2%）**、累计分配从 **49.6 MiB 降至 31.7 MiB（-36.1%）**。

## 一致性、顺序与升级回滚

- **同连接顺序、字节预算与超时对齐**：[网关处理器](../../services/gateway/internal/ws/handler.go) 在 `GATEWAY_SEND_BATCH_SIZE > 1` 时为每条已认证连接建立有界 FIFO 队列和单个有序分发协程。`PING` 与 `CLIENT_ACK` 在读循环即时响应，不再被发送突发阻塞；限流令牌桶按到达顺序即时返回 429；`MARK_READ_REQ` 与 `SEND_MSG_REQ` 共享同一队列并充当严格屏障，不会越过先到达的发送帧。队列仅做非阻塞排空，单条消息直接走一元 `SendMessage`，无定时器等待；合并时同时受条数上限与 3 MiB 序列化字节预算约束（低于 gRPC 默认 4 MiB 接收限制），且单条与批量 RPC 超时均受客户端 5 秒 ACK 预算约束（扣减队内等待后保留 1 秒下限）。
- **逐条校验、幂等恢复与会话超时隔离**：[发送用例](../../services/message/internal/usecase/command/send_message.go) 在批内逐条执行输入校验、Redis `MGET` 快路径，并按连续会话段依次完成 `CanSend`/`VerifyMediaReady` 与事务提交（存在已校验待提交消息时保留最多 1 秒提交窗口），避免后续其他会话的慢依赖拖累前面已校验会话。校验失败、外部发号器失败、Snowflake 时钟回拨或唯一索引冲突时均回查 MongoDB，保留重试找回原 ACK 语义。若批内出现重复 `(sender_id, client_msg_id)`，在重复位置分段结算，保证“首次失败、二次成功”的重试仍严格排在后续消息之前。
- **单事务批提交、可发布性校验与回滚**：[MongoDB 仓储](../../services/message/internal/adapter/outbound/mongo/repository.go) 与 [Outbox 编码器](../../services/message/internal/adapter/outbound/mongo/outbox_codec.go) 将客户端 `RequestID` 与内部 `TraceID` 隔离（仅透传校验后的 W3C `traceparent` 与有界内部追踪 ID），并在写入前按 Kafka v2 记录格式校验单条事件不超过 `1,000,012` 字节，防止已返回 ACK 的消息在 Outbox 阶段永久 `FAILED`。对同一会话的连续段在单次副本集事务内读取一次尾序号，按序分配 `tail+1..tail+k`，有序 `InsertMany` 写入消息与 Outbox，提交后才唤醒 Relay、写 Redis 管道缓存并返回 ACK。`uk_conv_seq` 冲突时整批重试（最多 32 次带抖动）；`uk_sender_client_msg` 或 `ErrInvalidPayload` 冲突时整批回滚并按原顺序降级逐条落库，零部分提交、零空号。
- **默认配置与滚动升级**：`GATEWAY_SEND_BATCH_SIZE` 默认 **1**（完全沿用原有内联路径，不启额外协程），上限钳制在 64；`SEQ_ALLOCATOR_MODE` 默认仍为 `redis`，新增 `tx` 选项。网关调用 `SendMessageBatch` 若收到 `codes.Unimplemented`（灰度连接旧版 `message-svc`），自动按原顺序逐条回退至 `SendMessage`。开启或回退只需修改环境变量并重启对应服务，无需迁移或清库。`segment`/`redis` 模式下批提交不会推进外部预留号段，后续单条发送会在事务内以 `tail+1` 重建，正确性不受影响；追求最低冷启动延迟时可搭配 `SEQ_ALLOCATOR_MODE=tx`。

## 复测方法与验证覆盖

1. 按 [CONTRIBUTING](../../CONTRIBUTING.md) 启动独立双网关集群，显式配置 `GATEWAY_SEND_BATCH_SIZE=32`（及 `DELIVERY_PARTITION_WORKERS=4`），核对 `gateway-1.log` / `gateway-2.log` 的 `send_batch_size` 字段与 `delivery-svc.log` 的 `partition_workers` 字段。
2. 使用预编译 `cli-bench` 分别执行单条与突发测试，加 `--by-pos` 查看按发送位置的 ACK 与投递延迟：
   ```bash
   ./bin/cli-bench bench --pairs 20 --msgs 1 --by-pos --output json
   ./bin/cli-bench bench --pairs 20 --msgs 25 --by-pos --output json
   ```
3. 通过 `gateway` `/metrics` 的 `im_gateway_send_batches_total` 与 `im_gateway_send_batch_items_total` 核对实际合并批次数与条数。

本地已通过 `make verify`（含 `go vet`、全仓 Go `-race` 单测、架构守卫、117 项 Web 单测与生产构建）、10 项真实 MongoDB/Redis 序号与批提交集成测试（`-race -count=3`，含 `TxMode`、`BatchCommitAndConflicts`、`BatchOutboxRollback`、`ConcurrentBatchDuplicate`）、4 项真实 Kafka 集成测试、4 项 MongoDB Relay 集成测试、16 项 PostgreSQL/OpenSearch 投影测试，以及在 `GATEWAY_SEND_BATCH_SIZE=32` + `DELIVERY_PARTITION_WORKERS=4` 独立集群上通过 6 项 Go E2E（含 `gateway-1` SIGKILL 故障转移）、4 项混沌演练与 4 项浏览器 E2E 回归。远端 CI、千级/万级连接、热点大群与 24 小时持续稳定性尚未验证。

## M6.3.1 可靠性修复与五轮稳定性复测

2026-12-16 针对 M6.3 审查发现的 5 项可靠性边界（1 个 P1 + 4 个 P2）补充了代码与回归测试（含 `TestRequestIDIsolatedFromTraceID`、`TestValidatePublishableRecord`、`TestEncodeOutboxRecord_SanitizesOversizedTraceAndRejectsUnpublishableEvent`、`TestSequenceIntegration_LargeRequestIDAndUnpublishablePayload`、`TestGatewayWS_LargeBatchSplitsWithinGRPCByteBudgetAndAlignsTimeout`、`TestSendMessageHandler_SnowflakeClockRollbackRecoversCommittedAck`、`TestSendMessageHandler_SlowLaterChecksDoNotStarveEarlierValidatedMessages` 以及 [Reliability CI](../../.github/workflows/reliability.yml) 重启后批配置与指标核验）。

### 本机验证覆盖（Go 1.27.4 / Docker 29.8.2）

- `make verify`：`go vet ./...`、全仓 Go `-race` 单测与架构守卫、Web TypeScript 类型检查、117 项 Vitest 单测与 Vite 生产构建全部通过。
- 真实依赖 `-race` 集成测试：11 项 MongoDB/Redis 序号与批提交测试（`-count=3`，含新增 `LargeRequestIDAndUnpublishablePayload`）、4 项 Kafka 集成测试、4 项 MongoDB Outbox Relay 集成测试、15 项 PostgreSQL 撤回/扩散投影测试与 1 项 OpenSearch 撤回重放测试全部通过。
- 端口隔离的 13 进程双网关集群（`SEQ_ALLOCATOR_MODE=tx`、`GATEWAY_SEND_BATCH_SIZE=32`、`DELIVERY_PARTITION_WORKERS=4`、`backend=opensearch`，原开发集群同机未停）：4 项混沌演练全部通过（`Summary: 4/4 scenarios PASSED`）。依赖默认端口 `8080/8881/8882` 并强杀 `gateway-1` 的 6 项 Go E2E 与 Chromium E2E 未在本轮端口隔离集群重复执行，留待推送后由 Reliability CI 核验。

### `m63-tx-b16` vs `m63-tx-b32` 五轮交替稳定性复测（关闭 OTLP）

在同一端口隔离双网关集群上按 `b16 → b32` 交替执行 5 轮（共 10 轮单条 200 条 + 10 轮突发 5,000 条，配置切换仅重启 `message-svc`、`gateway-1` 与 `gateway-2`，其余 10 进程不重启）。全部 10 轮突发与 10 轮单条均 100% 通过，重复、异常、失败与限流均为 0。下表为 5 轮中位数：

| 配置 | 单条 ACK P50 / P99 | 突发 ACK P50 / P99 | 第 1 条 / 第 25 条 P50 | 突发投递 P50 / P99 | ACK 吞吐 | 接收完成吞吐 | `message / delivery` CPU（ms） | RSS（MiB） | 累计分配（MiB） | 批 RPC / 批内条数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `m63-tx-b16` | 7.17 / 7.56 | 37.68 / 56.46 | 12.46 / 50.60 | 107.08 / 160.09 | 8,685.1 | 3,066.3 | 90 / 120 | 47 / 32 | 32.0 / 11.4 | 53 / 493 |
| `m63-tx-b32` | 8.47 / 8.91 | 40.92 / 45.95 | 12.72 / 40.87 | 103.05 / 164.18 | 10,466.6 | 2,967.5 | 83 / 127 | 48 / 33 | 31.3 / 11.7 | 32 / 492 |

保留 5 轮全部突发样本（ms）：

| 配置 | ACK P99（5 轮） | 投递 P50（5 轮） | 投递 P99（5 轮） |
| --- | --- | --- | --- |
| `m63-tx-b16` | 49.06、56.83、43.24、56.46、58.42 | 105.74、107.08、94.30、111.30、116.48 | 155.27、163.74、152.38、167.78、160.09 |
| `m63-tx-b32` | 35.84、47.02、50.76、45.95、36.24 | 89.67、103.05、115.75、130.99、101.22 | 140.62、156.78、195.78、196.17、164.18 |

**复测结论：**

1. **M6.3.1 可靠性修复无性能回归。** 全部 10 轮突发 ACK P99 落在 **35.84–58.42 ms**（远低于 100 ms 目标），跨网关投递 P99 落在 **140.62–196.17 ms**（远低于 300 ms 目标），单条 ACK P99 仍保持在 **6–10 ms**。
2. **仅缩小网关批大小不能使投递 P50 稳定低于 100 ms。** 扩大到 5 轮交替样本后，`m63-tx-b16` 与 `m63-tx-b32` 各有 4 轮投递 P50 高于 100 ms（中位数分别为 107.08 ms 与 103.05 ms），印证主瓶颈在下游 Outbox Relay 单循环 100 条排水，需由 M6.4 优化 Relay 解决。
3. **`b32` 与 `b16` 的取舍明确：** `m63-tx-b32` 写入侧更优（突发 ACK P99 低 18.6%、ACK 吞吐高 20.5%、MongoDB 批事务从 53 次减至 32 次、`message-svc` CPU 更低），`m63-tx-b16` 投递 P99 波动更窄（152–168 vs 141–196 ms）。网关默认继续保持 `GATEWAY_SEND_BATCH_SIZE=1`，Reliability CI 继续沿用 `32`。
