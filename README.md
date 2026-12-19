<div align="center">

# im-ddd

**基于 DDD + Clean Architecture + 六边形架构的工业级分布式即时通讯系统**

[![Release](https://img.shields.io/badge/Release-v1.0.0-10B981)](CHANGELOG.md)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod)
[![React](https://img.shields.io/badge/React-19%20%2B%20TypeScript-61DAFB?logo=react&logoColor=black)](web/package.json)
[![Architecture](https://img.shields.io/badge/Architecture-DDD%20%7C%20Clean%20%7C%20Hexagonal-6366F1)](docs/architecture/README.md)
[![Tracing](https://img.shields.io/badge/Observability-OpenTelemetry%20%7C%20Jaeger%20%7C%20Prometheus%20%7C%20Grafana-F97316)](deployments/compose/docker-compose.infra.yml)
[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-10B981.svg)](LICENSE)

*13 个 Go 微服务（含双有状态 WebSocket 网关与独立授权 `ops-admin`）· React 19 Web 客户端 · 独立 TS / Go SDK · 运维/压测/死信 CLI · Helm Chart & TLS 1.3/WSS*

[快速启动](#快速启动) · [迭代路线](docs/architecture/07-iteration-roadmap.md) · [系统架构](#系统全景架构) · [全链路可观测](#全链路可观测性实机瀑布图) · [演练与基准](#测试故障演练与性能基准) · [架构文档](#架构设计文档) · [变更日志](CHANGELOG.md)

</div>

---

## 核心工程亮点

- **编译器级 DDD 架构守卫**：7 个核心业务微服务严格遵循 **Clean Architecture + 六边形架构（Ports & Adapters）**，并通过基于 `go/packages` 的静态依赖守卫（[`pkg/archtest`](pkg/archtest/)）强制阻止任何基础设施代码逆向渗入 `domain/` 与 `usecase/`。
- **双网关长连接与高可用自愈**：默认运行 `gw-1` / `gw-2` 双 WebSocket 网关（Protobuf 二进制帧），通过 **etcd 10s Lease** 注册保活；实测 `SIGKILL` 强杀 `gateway-1` 后 etcd 自动摘除、客户端无感切至 `gateway-2` 并经 **Two-Phase Sync** 零丢包补齐宕机期消息。
- **消息不丢、不重、严格有序**：
  - **三模式会话级 `Seq` 分配**：支持 **Redis 原子递增 + MongoDB 冷启动安全恢复**、**MongoDB Leaf-Segment 双 Buffer 异步预取号段**（`SEQ_ALLOCATOR_MODE=segment`）与 **纯事务尾序号分配**（`SEQ_ALLOCATOR_MODE=tx`）。[M5/M6 消息事务](docs/architecture/08-message-consistency.md)统一在事务内按已提交尾序号分配连续 `seq`（支持同会话单事务批提交），避免重启或回滚引入空号。
  - **强事务 Outbox**：MongoDB 副本集（`rs0`）多文档 ACID 事务原子写入 `messages + outbox_events`，PG 业务域使用 `FOR UPDATE SKIP LOCKED` Outbox Relay 可靠投递 Kafka；
  - **Push + Pull 空洞自愈 & 三层幂等**：客户端自动检测 `seq > local_seq + 1` 并精准补拉缺失区间；`(sender_id, client_msg_id)` Redis + DB 唯一索引 + 消费端 `consumed_events` 实现全链路幂等。
  - **[Web 消息恢复](docs/architecture/09-web-recovery.md)** 支持丢 ACK 后刷新重试、离线历史逐页保存，以及补齐空洞后更新已读进度。
  - **[Kafka 消费恢复](docs/architecture/10-kafka-recovery.md)** 按分区退避，死信写入确认后才越过失败位点。`cli-dlq` 可按精确坐标预览，仅向会话或搜索投影定向重放。
- **[混合扩散群聊](docs/architecture/03-distributed-system-design.md#扩散模式动态切换与迟滞防抖)**。消息正文只存一份。默认超过 500 人切读扩散，低于 400 人切回写扩散，区间内保持原模式。写扩散按网关合并推送完整消息，读扩散推送 `SyncNotify`，通过共享时间线与个人已读进度计算未读数。
- **全功能 IM 业务闭环**：
  - 多端同时在线自同步、同端互踢（`KickNotify`）、已读回执与多端红点实时清零；
  - [消息撤回一致性](docs/architecture/03-distributed-system-design.md#52-消息撤回recall全链路)覆盖撤回先到、重复投递和刷新恢复。历史查询隐藏正文，会话与搜索服务保存撤回标记；
  - MinIO 预签名直传 + **SHA256 秒传命中复用** + 发送前 `VerifyMediaReady` ACL 校验；
  - CQRS 权限全文检索（支持 OpenSearch 与零依赖内置倒排引擎自动降级，查询前强制校验会话可见性与 `min_visible_seq`，零越权）；
  - 离线推送路由（全端离线且未免打扰触发 `im.push.offline`）与 Gateway 单连接令牌桶限流（429）+ 256 帧有界下行背压保护。
- **全链路 OpenTelemetry 分布式追踪**：W3C `traceparent` 贯穿 **WebSocket → gRPC (`otelgrpc`) → MongoDB/PG Outbox → Kafka Header → 多消费者并发扇出 → 跨网关推送**，在 Jaeger 中一图串联 8+ 服务调用瀑布。
- **M6.4–M6.5 高吞吐与万级长连接容量**：MongoDB Outbox 流水线排水 + 分区批合并投递将突发投递 P99 降至 **64.19 ms（-56.3%）**；网关懒启动分发与 `WriteBufferPool` 将 10,000 空闲长连接降至 **Heap 17.76 KiB/conn、2.00 goroutines/conn**（详见 [M6.5 容量报告](docs/architecture/14-capacity-and-soak-performance.md)）。
- **M7–M10 端到端产品与生产交付**：
  - **Web 日常聊天体验**：虚拟列表、引用定位、单条/合并转发、会话草稿隔离、表情回应、粘贴传图、群公告/置顶/`@我` 聚合、双语主题与移动端适配（6/6 Chrome Playwright E2E 通过）；
  - **高可用与运维体系**：网关五阶段优雅摘流（RFC 6455 `1001 Going Away`，零 `KICK_NOTIFY`）、默认 Dry-Run 的 [`cli-ops`](clients/cli-ops/) 维护工具、带 RBAC 审计且不暴露正文的 [`ops-admin`](services/ops-admin/)；
  - **独立双语言 SDK**：零 React 依赖的 TypeScript SDK（[`@im-ddd/sdk`](sdk/ts/)）与对称 Go SDK（[`sdk/go/imclient`](sdk/go/imclient/)），支持跨版本协议兼容与双网关实机跨语言互通；
  - **生产发布与安全基线**：原生 TLS 1.3 / WSS、全服务 `*_FILE` 密钥挂载、带 SHA-256 校验的版本化数据库迁移（支持本地 Docker 与 K8s `MIGRATE_MODE=direct`）、全 13 服务 [Helm Chart](deployments/helm/im-ddd/) 及 [`SECURITY.md`](SECURITY.md) 自动化门禁。

---

## 系统全景架构

```mermaid
flowchart TB
    subgraph Clients["客户端层"]
        WEB["Web IM Client\n(React 19 + Pure TS SDK + IndexedDB)"]
        CLI["cli-bench\n(压测 / 混沌演练 / 终端聊天)"]
    end

    subgraph Edge["接入与路由运行面"]
        APIGW["api-gateway (:8080)\nREST 控制面 / JWT / CORS"]
        GW1["gateway-1 (WS :8881 / gRPC :9081)\n双网关 · 令牌桶限流 · 背压"]
        GW2["gateway-2 (WS :8882 / gRPC :9082)\netcd 10s Lease 保活"]
        PRES["presence-svc (:9104)\n多端路由 & 同端互踢"]
        DELIV["delivery-svc\n混合扩散路由 & BatchPush"]
    end

    subgraph Domains["DDD 限界上下文 (Clean + Hexagonal + archtest)"]
        ID["identity-svc\nEd25519 JWT"]
        REL["relation-svc\n好友 / 黑名单"]
        GRP["group-svc\n群管理 / 迟滞模式"]
        MSG["message-svc\nMongo RS Outbox / Leaf-Segment"]
        CONV["conversation-svc\n会话同步 / 已读回执"]
        MEDIA["media-svc\nMinIO 预签名 / SHA256 秒传"]
        SEARCH["search-svc\nCQRS 权限全文检索"]
        PUSH["push-svc\n离线推送 / Webhook"]
    end

    subgraph Infra["基础设施 & 可观测栈"]
        PG[("PostgreSQL 16\n5 个隔离业务库")]
        MONGO[("MongoDB 7 RS\nACID Outbox + 号段")]
        REDIS[("Redis 7\n路由 / 幂等 / 缓存")]
        KAFKA{{"Kafka 3.9 KRaft\n按 conv_id 分区有序"}}
        ETCD[("etcd v3\n服务发现 & Lease")]
        MINIO[("MinIO S3\n媒体对象存储")]
        OBS["Jaeger :16686 · Prometheus :9090 · Grafana :3001"]
    end

    WEB & CLI -->|HTTPS REST| APIGW
    WEB & CLI <-->|WSS Protobuf Frame| GW1 & GW2

    APIGW --> ID & REL & GRP & MSG & CONV & MEDIA & SEARCH
    GW1 & GW2 --> PRES & MSG & CONV
    GW1 & GW2 -.->|Lease| ETCD

    MSG -->|ACL| REL & GRP & MEDIA
    MSG --> MONGO
    MSG -.->|Outbox Relay| KAFKA
    ID & REL & GRP & CONV & MEDIA --> PG
    PRES --> REDIS
    MEDIA --> MINIO

    KAFKA --> DELIV & CONV & SEARCH & PUSH
    DELIV --> PRES & GRP & CONV
    DELIV -->|gRPC BatchPush| GW1 & GW2
    DELIV -.->|Watch| ETCD

    Edge & Domains -.->|OTLP /metrics| OBS
```

---

## 仓库结构

```text
im-ddd/
├── docs/architecture/        # 架构设计、压测/高可用/发布报告与 M0–M10 迭代路线
├── api/                      # Buf 管理的 Protobuf 权威契约与 Go 生成代码
├── pkg/                      # 纯技术共享底座（ddd/outbox/idgen/etcd/kafka/pg/mongo/redis/jwt/config/obs/archtest）
├── services/                 # 12 个核心业务微服务 + 独立授权 ops-admin 管理端
├── sdk/
│   ├── ts/                   # 独立零 React TypeScript SDK（@im-ddd/sdk）与 Node 无头示例
│   └── go/                   # 独立 Go SDK（sdk/go/imclient）与命令行聊天示例
├── clients/
│   ├── cli-bench/            # 分布式并发压测（bench）、分级容量（capacity）、混沌演练（chaos）与聊天
│   ├── cli-dlq/              # Kafka 死信队列预览与按精确坐标定向重放
│   └── cli-ops/              # 默认 Dry-Run 运维工具（Outbox 清理 / 孤儿媒体清理 / 搜索重建）
├── web/                      # React 19 + TS + Vite + Tailwind + Zustand + IndexedDB Web IM 客户端
├── deployments/
│   ├── docker/               # Dockerfile.service（统一非 root 服务镜像）+ Dockerfile.migrator（K8s 迁移镜像）
│   ├── env/                  # dev / staging / prod 分环境配置模板
│   ├── helm/im-ddd/          # Kubernetes Helm v3 Chart（探针/资源/PDB/HPA/迁移 Hook/灰度/NetworkPolicy）
│   ├── compose/              # docker-compose.infra.yml（底座+可观测）+ docker-compose.cluster.yml（全容器集群）
│   ├── migrations/           # PostgreSQL 5 库隔离 DDL + MongoDB 集合与索引初始化
│   ├── prometheus/           # 宿主机模式 & 容器集群模式双套抓取配置
│   └── grafana/              # 自动预置 Prometheus Datasource 与 12 面板 IM Overview Dashboard
├── scripts/                  # 版本化迁移、集群启停、安全核验及 M8/M9/M10 实机演练脚本
├── tests/e2e/                # 分布式端到端与真进程级 SIGKILL 故障演练测试套件
└── .github/workflows/        # 常规 CI（含 TS/Go SDK 与 SECURITY.md 门禁）及独立集群可靠性回归
```

---

## 快速启动

### 方式一：本地混合开发模式（推荐日常调试与压测）

基础设施与可观测栈运行在 Docker 中，13 个 Go 微服务在宿主机秒级编译启动：

```bash
# 1. 启动基础设施（PostgreSQL / MongoDB RS / Redis / Kafka KRaft / etcd / MinIO）
make infra-up

# 2. 初始化 5 个 PG 业务库与 MongoDB 索引/集合（幂等可重复执行）
make migrate

# 3. （可选）启动全套可观测栈：Prometheus (:9090) + Grafana (:3001) + Jaeger (:16686)
make obs-up

# 4. 编译并一键拉起全部 13 个 Go 进程（含双网关 gw-1 / gw-2）
make m1-up
# 如需开启全链路 Jaeger 追踪 + MongoDB 号段发号器 + 混沌测试钩子：
# OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
#   SEQ_ALLOCATOR_MODE=segment GATEWAY_CHAOS_ENABLED=true make m1-up

# 5. 启动 Web 前端（访问 http://localhost:5173）
cd web && npm install && npm run dev
```

常用运维命令：`make m1-status`（查看 13 进程状态）、`make m1-down`（优雅停止）、`make verify`（全仓静态检查+单测+构建）。

已有开发集群升级到 M5.6 时，依次执行 `make m1-down`、`make migrate`、`make m1-up`。迁移 002 创建撤回标记，003 增加群扩散模式和成员版本。只执行 `make m1-up` 会跳过仍在运行的旧进程。升级前请查看[旧群校准与事件版本](docs/architecture/03-distributed-system-design.md#扩散模式动态切换与迟滞防抖)及[撤回回放与索引重建](docs/architecture/03-distributed-system-design.md#52-消息撤回recall全链路)。

M5.7 不新增数据库迁移。升级前确认 [Kafka 主题、权限及 Webhook 幂等要求](docs/architecture/10-kafka-recovery.md)，重启会话、搜索、投递和推送消费者。旧进程可能把损坏的事件当作成功，勿与新版混用。

### 方式二：全容器化一键部署（Docker Compose）

使用多阶段静态镜像一键构建并启动基础设施 + 自动迁移 + 13 个 Go 容器 + Nginx Web 前端：

```bash
# 一键拉起全套分布式集群 + Web 前端（默认 http://localhost:5173）
make cluster-up

# 同时拉起 Prometheus + Grafana + Jaeger 并开启全链路 OTLP 追踪：
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 \
docker compose -f deployments/compose/docker-compose.infra.yml \
  -f deployments/compose/docker-compose.cluster.yml \
  --profile obs up -d --build
```

---

## 全链路可观测性（实机瀑布图）

启动 `make obs-up` 后直接访问：
- **Jaeger UI**：`http://localhost:16686`（单条消息跨 8+ 微服务的完整分布式追踪瀑布）
- **Grafana 大盘**：`http://localhost:3001`（免密直进，自动加载 `IM-DDD Distributed Cluster Overview` 12 面板）
- **Prometheus**：`http://localhost:9090/targets`（13/13 业务进程全量 `UP` 抓取）

以下为开启 `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` 后在 Jaeger 实机捕获的**单条跨节点消息全链路 Trace**（TraceID `9da138448cd77bfe09a91f4914841aad`，单次请求 14 个 Span 横跨 8 个独立微服务）：

```text
[gateway-gw-1    ] ws.send_msg (6.29ms)
  └─[gateway-gw-1  ] gRPC im.message.v1.MessageService/SendMessage (6.28ms)
     └─[message-svc] gRPC SendMessage (6.15ms)
        ├─[message-svc -> relation-svc] CheckCanSendSingle (0.42ms)
        └─[message-svc] outbox.publish (0.93ms)     # MongoDB RS Tx -> Outbox -> Kafka traceparent
           ├─[search-svc      ] kafka.consume im.message.accepted (0.01ms)
           ├─[conversation-svc] kafka.consume im.message.accepted (3.47ms)
           └─[delivery-svc    ] kafka.consume im.message.accepted (17.13ms)
              ├─[delivery-svc -> presence-svc    ] BatchQueryOnlineSessions (0.57ms)
              ├─[delivery-svc -> conversation-svc] GetUserMuteStatus (1.52ms)
              └─[push-svc                        ] kafka.consume im.push.offline (0.33ms)
```

---

## 测试、故障演练与性能基准

### 1. 全仓校验与安全门禁（CI 同款）
```bash
make verify          # go vet + go test -race (含 archtest) + sdk/ts + web typecheck/vitest/build
make security-check  # 对照 SECURITY.md 核验 staging/prod 配置、Helm 加固与非 root 镜像
make migrate-status  # 查看全部 5 个 PostgreSQL 库与 MongoDB 的 schema_migrations 版本及校验和
```

### 2. M8–M10 实机演练套件（高可用 / 跨 SDK 互通 / 生产发布）
```bash
make m8-drills       # 8 项高可用演练（优雅摘流 / Redis·Kafka·Mongo 重启自愈 / PG 灾备 / cli-ops / ops-admin）
make m9-interop      # 真实双网关 Node.js @im-ddd/sdk (gw-1) <-> Go SDK (gw-2) 互通与离线补拉
make m10-drill       # 全新版本化迁移 + TLS 1.3/WSS 部署 + 灰度升级与回滚 + PG/Mongo 灾备恢复
```

### 3. Web 浏览器回归

启动本地双网关测试集群后运行。测试会注册账号，自动在 `15173` 端口启动 Vite。场景和预期结果见 [Web 消息重试与离线恢复](docs/architecture/09-web-recovery.md#复验步骤)。

```bash
cd web
npm ci
npx playwright install chromium
npm run test:e2e
```

### 3. M1–M5 分布式端到端与真进程级 `SIGKILL` 故障演练

在可中断的独立测试环境中，从仓库根目录运行。[Reliability 工作流](.github/workflows/reliability.yml) 在推送到 `main` 或手动触发时单独运行这组演练和浏览器回归。
```bash
SEQ_ALLOCATOR_MODE=segment SEQ_SEGMENT_STEP=20 \
GROUP_READ_FANOUT_THRESHOLD=3 GROUP_WRITE_FANOUT_HYSTERESIS=3 \
GATEWAY_CHAOS_ENABLED=true GATEWAY_SEND_BATCH_SIZE=32 DELIVERY_PARTITION_WORKERS=4 ./scripts/dev-m1.sh up

make e2e      # 6 项，含群扩散往返切换、SIGKILL gateway-1、etcd 摘除与 gw-2 补拉
make chaos    # CLI 4 项分布式混沌演练清单（跨网关 / 并发幂等 / 服务端丢包补拉 / 断线切换）
```

### 4. 本地实机压测基准（`cli-bench`，M5 调整前的历史样本）

当前结果见 [M6.3 发送路径精简与同连接有序批提交](docs/architecture/13-send-ack-performance.md) 与 [M6.2 投递分区并发](docs/architecture/12-delivery-performance.md)。网关批合并（`GATEWAY_SEND_BATCH_SIZE`）和投递分区并发（`DELIVERY_PARTITION_WORKERS`）默认均为 1；上面的测试集群显式开启 `32` 与 `4`。压测支持 `--by-pos` 按发送位置拆分延迟，并分别报告 ACK 和接收完成吞吐、重复帧与异常帧。升级消息服务前先停旧版 Relay，避免两版同时处理同一批[批量发布租约](docs/architecture/11-outbox-performance.md)。

```bash
go run ./clients/cli-bench bench --pairs 20 --msgs 25 --output table
```

> 实测环境：Apple Silicon，13 进程完整分布式集群，启用 **MongoDB Leaf-Segment 发号器**（`SEQ_SEGMENT_STEP=20`，20 对会话全部触发 80% 异步号段预取切换）、真实 MongoDB RS ACID 事务 + Outbox + Kafka + ACL 校验，40 个长连接分布于 `gw-1` / `gw-2`，500 条 100% 跨网关消息。

| 指标 | 样本数 | P50 | P95 | P99 | 吞吐 / 完整率 |
| --- | --- | --- | --- | --- | --- |
| **WS Connect + Ed25519 JWT Auth** | 40 | 9.95 ms | 10.81 ms | 11.02 ms | 100% 建连成功 |
| **SendAck RTT（含 Mongo RS 事务）** | 500 | 97.05 ms | 163.51 ms | 166.93 ms | **2,865.17 msg/s** |
| **跨网关端到端投递** | 500 | 1,322.97 ms | 2,278.93 ms | 2,329.28 ms | **100.00% (500/500)，0 丢包 / 0 错误** |

---

## 架构设计文档

1. [01. DDD 战略设计与限界上下文映射](docs/architecture/01-ddd-strategic-design.md)
2. [02. DDD 战术设计（Clean + Hexagonal 分层与聚合根）](docs/architecture/02-ddd-tactical-design.md)
3. [03. 分布式核心架构与消息全链路设计](docs/architecture/03-distributed-system-design.md)
4. [04. 通信协议与多模存储模型（PG / MongoDB / Redis / Kafka）](docs/architecture/04-protocol-and-storage.md)
5. [05. Go Monorepo 工程结构与 M0–M4 实施路线图](docs/architecture/05-repo-and-roadmap.md)
6. [06. Web 前端架构与纯 TS IM SDK 内核设计](docs/architecture/06-frontend-architecture.md)
7. [07. M5–M10 迭代路线图与验收计划](docs/architecture/07-iteration-roadmap.md)
8. [08. 已提交消息的连续序号与幂等回执](docs/architecture/08-message-consistency.md)
9. [09. Web 消息重试与离线恢复](docs/architecture/09-web-recovery.md)
10. [10. Kafka 消费失败、死信与定向重放](docs/architecture/10-kafka-recovery.md)
11. [11. 跨网关性能复测与 Outbox 批量发布](docs/architecture/11-outbox-performance.md)
12. [12. 投递分区并发与 ACK 等待诊断](docs/architecture/12-delivery-performance.md)
13. [13. 发送路径精简与同连接有序批提交](docs/architecture/13-send-ack-performance.md)
14. [14. M6.5 分级容量、万级长连接与持续稳态报告](docs/architecture/14-capacity-and-soak-performance.md)
15. [15. M8 高可用演练、优雅下线与独立运维管理端报告](docs/architecture/15-ha-and-ops-report.md)
16. [16. M9 独立 SDK、跨版本协议兼容与多端互通报告](docs/architecture/16-sdk-and-multiclient.md)
17. [17. M10 生产发布、SLO、协议兼容与安全验收报告](docs/architecture/17-production-release-and-slo.md)

---

## 参与贡献与许可

- 版本变更日志：[CHANGELOG.md](CHANGELOG.md)
- 贡献指南（含 DDD 架构约束与 Conventional Commits 规范）：[CONTRIBUTING.md](CONTRIBUTING.md)
- 安全策略与生产加固建议：[SECURITY.md](SECURITY.md)
- 开源协议：[MIT License](LICENSE)
