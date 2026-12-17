# M8 · 高可用演练、优雅下线与独立运维管理端报告

> 演练日期：2026-12-18｜演练脚本：[scripts/m8-ha-drills.sh](../../scripts/m8-ha-drills.sh)｜验证环境：本机 Docker 基础设施 + 多实例集群（2× `gateway`、2× `message-svc`、2× `conversation-svc`、2× `delivery-svc` + 其余核心微服务）

## 1. 核心工程交付

### 1.1 网关五阶段优雅下线（Gateway Graceful Drain）

此前 `gateway` 收到 `SIGTERM` 时直接执行 `CloseAll("GATEWAY_SHUTDOWN")`，向在线连接下发 `COMMAND_KICK_NOTIFY`。客户端收到 `KICK_NOTIFY` 会停止自动重连并弹出「被踢下线」提示，无法支撑滚动升级。

M8 在 [services/gateway/internal/connmgr/manager.go](../../services/gateway/internal/connmgr/manager.go)、[services/gateway/internal/ws/handler.go](../../services/gateway/internal/ws/handler.go)、[services/gateway/internal/config/config.go](../../services/gateway/internal/config/config.go) 与 [services/gateway/cmd/server/main.go](../../services/gateway/cmd/server/main.go) 实现五阶段优雅摘流：

1. **拒绝新流量**：`SetDraining(true)` 将 Prometheus 指标 `im_gateway_draining` 置为 `1`，`/readyz` 返回 HTTP `503`（通知负载均衡摘除该实例），`/ws` 握手直接返回 HTTP `503` 并附带 `Retry-After: 1`。
2. **服务发现反注册**：立即向 etcd 反注册网关实例，使 `api-gateway` 与客户端新登录不再分配该节点。
3. **在途请求缓冲窗口**：等待 `GATEWAY_DRAIN_GRACE`（默认 `500ms`），确保已入队的 `SEND_MSG_REQ` / `MARK_READ_REQ` 完成后端 gRPC 提交并把 `SEND_MSG_ACK` 写入连接发送队列。
4. **分波次温和迁移**：`connmgr.Manager.DrainAll` 按 `GATEWAY_DRAIN_WAVE_SIZE=250`、`GATEWAY_DRAIN_WAVE_INTERVAL=50ms` 触发各连接 `drainCh`；`writeLoop` 先冲刷完发送队列中的剩余帧（包括最后一条 `SEND_MSG_ACK`），再发送标准 RFC 6455 `1001 Going Away` 关闭帧（**绝不发送 `KICK_NOTIFY`**），避免触发客户端踢出态与重连风暴。
5. **等待连接排空与资源释放**：`WaitDrained(GATEWAY_DRAIN_TIMEOUT)` 等待全部连接的 `readLoop`/`writeLoop` 退出并完成 `Presence.UnregisterSession`，再关闭 HTTP/gRPC 服务。

单元测试 [services/gateway/internal/ws/drain_test.go](../../services/gateway/internal/ws/drain_test.go) 已通过 `-race` 验证：排空期间新握手被 `503` 拒绝、已入队帧先送达客户端再收到 `1001 Going Away`（无 `KICK_NOTIFY`）、`WaitDrained` 等待 `Presence.UnregisterSession` 完毕后才返回。

### 1.2 离线运维维护工具（`clients/cli-ops`）

[clients/cli-ops/main.go](../../clients/cli-ops/main.go) 默认全部以 **Dry-Run 只读预览模式**运行，必须显式传入 `--execute` 才执行实际写入/删除：

- `cleanup-outbox`：清理保留期之前的 `SENT`（已完成）Outbox 记录。严格匹配实际库表整型状态码：MongoDB `im_message.outbox` 为 `int16`（`0=PENDING, 1=PROCESSING, 2=SENT, 3=FAILED`），PostgreSQL `outbox_events` 为 `SMALLINT`（`0=PENDING, 1=SENT, 2=FAILED`）。
- `cleanup-orphan-media`：比对 MinIO 桶内对象与 PostgreSQL `im_media.media_assets`，保留期保护全部 `READY` 记录与窗口期内正在上传的 `UPLOADING` 对象；执行模式安全清理真正孤儿对象并将过期卡死的 `UPLOADING` 置为 `EXPIRED`。
- `rebuild-search`：扫描权威消息库 MongoDB `im_message.messages`，按会话重建 OpenSearch 倒排索引；对已撤回消息（`status == 2`）写入 `{recalled: true}` 墓碑覆盖旧索引文档，确保已撤回正文永不回流。

### 1.3 独立授权运维管理端（`services/ops-admin`）

[services/ops-admin](../../services/ops-admin/) 作为完全独立的管理服务运行，内置单页运维控制台与 REST API：

- **强制鉴权与角色分级**：`OPS_ADMIN_TOKEN`（`operator` 角色）与 `OPS_VIEWER_TOKEN`（`viewer` 角色）Bearer 校验；未鉴权一律 `401`，`viewer` 访问 `/api/admin/audit` 返回 `403`。
- **隐私默认安全（Metadata-Only）**：硬编码隐私策略 `message_bodies_exposed: false`，仅采集并展示在线连接拓扑、etcd 服务注册、Prometheus 指标、Outbox 积压与失败任务、Kafka Topic/DLQ 偏移量、PostgreSQL/MongoDB/Redis/MinIO 存储元数据与追踪采样摘要，**绝不查询或展示消息正文**。
- **结构化审计日志**：每一次请求（包括被拒绝的 `401`/`403`）均实时写入 JSONL 审计日志（`actor`、`role`、`method`、`path`、`status`、`latency_ms`、`remote_addr`）。

---

## 2. 八项高可用与运维实测结果

以下数据均由可复现脚本 `./scripts/m8-ha-drills.sh` 及实库 `cli-ops` 执行记录（全部零丢失、零重复）：

| 编号 | 演练场景 | 中断/恢复耗时 | 业务核对结果 | 延迟/数据完整性 |
| --- | --- | --- | --- | --- |
| 1 | 多实例高可用基线（2× message/conv/delivery/gateway） | — | 100/100 投递，0 重复、0 错误 | 跨网关收发稳定 |
| 2 | 滚动下线 `delivery-svc-2`（Kafka 消费者组重平衡） | 重平衡与压测总耗时 `2,445 ms` | 100/100 投递成功，0 丢失 | 投递 P99 `77.16 ms` |
| 3 | `gateway-1` 优雅下线（`SIGTERM`）与滚动重启 | 排空退出 `299 ms`（`all connections drained cleanly`） | 升级期间 `gw-2` 承接 50/50；`gw-1` 回归后 100/100 跨网关恢复 | 升级期 P99 `65.89 ms`；回归后 P99 `80.35 ms` |
| 4 | Redis 故障重启 | 就绪恢复 `307 ms` | 恢复后立即 100/100 跨网关投递 | 投递 P99 `83.87 ms` |
| 5 | Kafka Broker 故障重启 | Broker 恢复 `4,377 ms` | Outbox Relay 与消费组自动续传，100/100 投递 | 恢复首波 P99 `333.24 ms` |
| 6 | MongoDB 副本集（`rs0`）重启 | `PRIMARY` 恢复 `1,290 ms` | 权威消息表重启前 `2,539` == 重启后 `2,539`（零丢失）；后续 100/100 投递 | 恢复后 P99 `99.03 ms` |
| 7 | PostgreSQL `pg_dump` 备份与隔离库恢复演练 | 恢复总耗时 `469 ms` | 隔离恢复库 `im_identity_restore_drill` `users` 行数 `606 == 606`，全表排序 MD5 完全一致 | 校验 `match=true` |
| 8 | `cli-ops` 运维清理 + 搜索重建 + `ops-admin` 鉴权审计 | 毫秒级完成 | 清理 PG `93` 条 + MongoDB `696` 条 `SENT` Outbox；删除 MinIO `4` 个孤儿对象 + 过期 `8` 条卡死 `UPLOADING`（复查 dry-run `0/0`）；扫描 `2,639` 条消息生成 `2,628` 可检索文档 + `7` 条撤回墓碑 | `ops-admin` 未鉴权 `401`、`viewer` 查审计 `403`、`operator` 查 `/overview` 与 `/audit` `200`（11/11 服务健康，审计含拒访记录） |
