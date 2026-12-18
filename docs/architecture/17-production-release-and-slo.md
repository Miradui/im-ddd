# M10 · 生产发布、SLO、协议兼容与安全验收报告

> 发布版本：`v1.0.0`｜验收日期：2026-12-18｜演练脚本：[scripts/m10-release-drill.sh](../../scripts/m10-release-drill.sh)、[scripts/security-check.sh](../../scripts/security-check.sh)

## 1. 生产交付清单

1. **分环境配置与密钥管理**：
   - 新增三套环境配置模板：[deployments/env/dev.env.example](../../deployments/env/dev.env.example)、[staging.env.example](../../deployments/env/staging.env.example)、[prod.env.example](../../deployments/env/prod.env.example)。
   - 新增 [pkg/config/secrets.go](../../pkg/config/secrets.go)（含 `-race` 单测 [secrets_test.go](../../pkg/config/secrets_test.go)）：支持标准容器/Kubernetes Secret 挂载模式（优先读取 `<ENV>_FILE`，回退环境变量，避免生产明文凭证进入配置或日志）。
2. **原生 TLS 1.2/1.3 与 WSS 支持**：
   - `pkg/config.TLSConfig` 统一接入 [api-gateway](../../services/api-gateway/cmd/server/main.go)（HTTPS）、[gateway](../../services/gateway/cmd/server/main.go)（WSS `/ws`，并注册 `GATEWAY_RELEASE_VERSION` 至 etcd 用于灰度版本识别）及 [ops-admin](../../services/ops-admin/cmd/server/main.go)（HTTPS），默认拒绝 TLS 1.0/1.1，生产强制 `TLS_MIN_VERSION=1.3`。
   - Go SDK（[sdk/go/imclient](../../sdk/go/imclient/client.go)）同步支持自定义 `TLSConfig` / CA 证书校验，完成 HTTPS + WSS 真实端到端互通验证。
3. **版本化数据库迁移**：
   - 升级 [scripts/migrate.sh](../../scripts/migrate.sh)：在全部 5 个 PostgreSQL 库建立 `schema_migrations(version, checksum, applied_at)` 表、在 MongoDB `im_message` 建立 `schema_migrations` 集合；每次执行前核对 SHA-256 校验和，已执行版本自动幂等跳过，若历史脚本被篡改立即失败中止；提供 `--status` 状态查询与 `--db-prefix` / `--mongo-db` 隔离演练参数。
4. **Kubernetes / Helm Chart**：
   - 新增完整 Helm v3 Chart：[deployments/helm/im-ddd/](../../deployments/helm/im-ddd/)（`Chart.yaml`、`values.yaml`、`values-staging.yaml`、`values-prod.yaml` 及 8 份模板）。
   - 覆盖全部 13 个服务的 `startupProbe` / `readinessProbe` (`/readyz`) / `livenessProbe` (`/healthz`)、`resources` 上下限、`runAsNonRoot` + `readOnlyRootFilesystem` + `capabilities.drop: [ALL]` 安全上下文、`PodDisruptionBudget`、`HorizontalPodAutoscaler`、`pre-install,pre-upgrade` 迁移 Hook Job、TLS 1.3 + WebSocket Ingress、可选灰度部署 [canary.yaml](../../deployments/helm/im-ddd/templates/canary.yaml) 以及隔离内部管理/指标端口的 [networkpolicy.yaml](../../deployments/helm/im-ddd/templates/networkpolicy.yaml)。

---

## 2. SLO 指标体系与告警基线

基于 M6.4 / M6.5 压测基线与 M8 故障演练数据制定 `v1.0.0` 生产 SLO：

| SLI 指标 | 生产 SLO 目标 | 30 天错误预算 | 告警触发条件（Prometheus） |
| --- | --- | --- | --- |
| 核心收发可用性（`SEND_MSG_REQ` 成功率，排除 4xx） | **≥ 99.95%** | 21.6 分钟 | 5 分钟窗口错误率 > 0.5%（P1）/ > 0.1%（P2） |
| 网关与 API 入口可用性（`/readyz` 健康副本比） | **≥ 99.95%** | 21.6 分钟 | 任一核心服务可用副本 < `PDB.minAvailable` |
| 单条发送 ACK 延迟（P99） | **< 100 ms** | 0.1% 窗口超标 | 持续 5 分钟 P99 > 100 ms |
| 在线单聊 / 小群端到端投递延迟（P50 / P99） | **P50 < 100 ms，P99 < 300 ms** | 0.1% 窗口超标 | 持续 5 分钟 P99 > 300 ms |
| 消息零丢失 / 严格单调递增（`seq` 无空洞无重复） | **100%**（强一致不变量） | 0 | Outbox `FAILED` / Kafka DLQ 新增 > 0 立即 P1 告警 |
| Outbox / Kafka 消费积压恢复 | 稳态 `LAG = 0`，洪峰后 **< 60 s** 清零 | — | 单分区持续 3 分钟 `LAG > 500` 或 Outbox 待投递 > 1,000 |
| 灾难恢复目标（RPO / RTO） | **RPO ≤ 5 分钟，RTO ≤ 15 分钟** | — | 每日自动校验 PostgreSQL + MongoDB 备份任务状态 |

---

## 3. 协议与 SDK 兼容范围

| 协议 / 接口面 | 当前版本 | 兼容范围 | 演进与降级规则 |
| --- | --- | --- | --- |
| Gateway 二进制帧（`im.gateway.v1.Frame`） | `v1` | 服务端与 SDK 接受 `v1..v2`；拒绝 `< v1`；对 `> v2` 前向容忍 | 未知未来 `Command` 号忽略并发出 `protocolNotice`，不断开长连接 |
| 业务扩展负载（`MessagePayload.ext`） | `v1` | 全客户端透明透传 | 新富交互能力（如 `reply_to`、`forward_bundle`）优先使用 `ext`，老端正常渲染正文 |
| 网关优雅下线信号 | RFC 6455 `1001` | 全网关与 TS/Go/Web 客户端 | `1001 Going Away` 触发静默快切节点；严禁与顶号 `KICK_NOTIFY` 混用 |
| HTTP Control Plane（`/api/v1/*`） | `v1` | 向后兼容新增字段 | 仅允许增字段、不删改既有字段类型；破坏性变更升级 `/api/v2/*` |
| 客户端 SDK（`@im-ddd/sdk`、`sdk/go/imclient`） | `v1.0.0` | 兼容 `v0.9.x` ~ `v1.x` 后端 | 支持新旧 `ws_endpoints`（对象/字符串）与 `users/lookup` DTO |

---

## 4. SECURITY.md 生产加固逐项核验

通过自动化脚本 [scripts/security-check.sh](../../scripts/security-check.sh) 与实机 TLS 演练逐条核验：

| `SECURITY.md` 检查项 | 落地配置 / 验证方式 | 结果 |
| --- | --- | --- |
| 轮换默认凭证并通过 Secret 管理器注入 | `staging/prod.env.example` 与 `values-prod.yaml` 零默认弱口令；全面采用 `*_FILE` 挂载 Secret；实机验证 `ops-admin` 从 `OPS_ADMIN_TOKEN_FILE` 读取 Token | **PASS** |
| 全链路 TLS / WSS | `api-gateway`、`gateway`、`ops-admin` 原生支持 TLS 1.3；`values-prod.yaml` 强制 `TLS_MIN_VERSION=1.3`、`wss://`、`POSTGRES_SSLMODE=verify-full`；实机验证 TLS 1.3 HTTPS + WSS 双向聊天 | **PASS** |
| 关闭匿名可观测性访问并隔离内部管理端口 | `GF_AUTH_ANONYMOUS_ENABLED=false`；Helm [networkpolicy.yaml](../../deployments/helm/im-ddd/templates/networkpolicy.yaml) 将 `:1808x` / `:1910x` / `ops-admin` 限制在集群内部与 `monitoring` 命名空间；`ops-admin` 未鉴权返回 `401`、`viewer` 查审计返回 `403` | **PASS** |
| 非混沌环境关闭 Chaos 注入开关 | `GATEWAY_CHAOS_ENABLED=false`；实机验证访问 `https://127.0.0.1:18881/debug/chaos/drop-seq` 返回 `HTTP 404` | **PASS** |
| 存储与检索加固 | `MINIO_API_CORS_ALLOW_ORIGIN` 收窄至受信任域名（非 `*`）；`OPENSEARCH_DISABLE_SECURITY_PLUGIN=false` | **PASS** |
| 容器最小权限运行 | [Dockerfile.service](../../deployments/docker/Dockerfile.service) 使用非 root `USER imuser`（UID `10001`）；Helm 强制 `runAsNonRoot: true`、`readOnlyRootFilesystem: true`、`capabilities.drop: [ALL]` | **PASS** |

---

## 5. 全新部署、灰度回滚与灾难恢复实测记录

以下全部数据由 `./scripts/m10-release-drill.sh` 本机实测采集：

| 演练阶段 | 实测耗时 / 关键数据 | 核验结论 |
| --- | --- | --- |
| **Drill 0 · 安全合规审计** | 19/19 静态与 Helm 加固规则检查通过 | **PASS（0 failures）** |
| **Drill 1 · 全新版本化迁移与幂等复跑** | 5 个全新 PostgreSQL 库 + MongoDB `im_message_m10_fresh` 首次迁移耗时 **`6,235 ms`**；二次复跑 8/8 脚本全部 `[skip]` 并校验 SHA-256 哈希一致 | **PASS（0 重复执行）** |
| **Drill 2 · 全新 TLS 1.3 / WSS 集群部署** | HTTPS `api-gateway` (`ssl_verify=0`, `200`)、chaos 端口 `404`、HTTPS `ops-admin` (`_FILE` 密钥 `401/403/200`)、跨 `gw-tls-1` ↔ `gw-tls-2` 双向加密 WSS 消息与已读回执全部送达 | **PASS** |
| **Drill 3 · 灰度升级与回滚** | 并行拉起 `gw-tls-canary`（`v1.0.1-canary`），etcd 自动发现，混合版本 `v1.0.0 ↔ v1.0.1-canary` WSS 收发零错误；`SIGTERM` 回滚下线 **`27 ms`** 干净排空（`all connections drained cleanly`，零 `KICK_NOTIFY`），稳定版继续无中断服务 | **PASS** |
| **Drill 4 · PostgreSQL + MongoDB 灾备恢复** | PostgreSQL `pg_dump` + 隔离库恢复 RTO **`485 ms`**（`users=620==620`，排序 MD5 `4008384b8cae84bad303e6e1d76047fc` 100% 一致）；MongoDB `mongodump --archive` + `mongorestore` RTO **`487 ms`**（`messages=2659==2659` 100% 一致） | **PASS** |

---

## 6. 已知限制（v1.0.0）

1. **内部服务间 mTLS**：当前已实现外部入口（HTTPS/WSS）与 `ops-admin` 原生 TLS 1.3；内部微服务间 gRPC 建议在 Kubernetes 中配合服务网格（Istio / Linkerd）或后续版本按需开启 gRPC mTLS 证书轮换。
2. **24 小时连续长稳压测**：M6.5 已在开发机完成 3 分钟高强度混跑 + 洪峰压测与 10,000 空闲长连接容量测试；上线大规模生产环境前仍需在独立常驻集群运行完整 24 小时 `soak` 压测以采集长期内存与磁盘增长曲线。
3. **离线推送渠道**：`push-svc` 当前内置统一推送管道与调试落盘适配器；接入真实生产移动端前需按平台配置 APNs / FCM / 厂商通道证书。
4. **跨地域多活**：当前面向单地域多可用区高可用部署，跨地域双活与端到端加密（E2EE）留待后续大版本规划。
