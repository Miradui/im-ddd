<div align="center">

# im-ddd

**基于 DDD + Clean Architecture + 六边形架构的分布式即时通讯系统**

[![Release](https://img.shields.io/badge/Release-v1.0.0-10B981)](CHANGELOG.md)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod)
[![React](https://img.shields.io/badge/React-19%20%2B%20TypeScript-61DAFB?logo=react&logoColor=black)](web/package.json)
[![CI](https://github.com/Miradui/im-ddd/actions/workflows/ci.yml/badge.svg)](https://github.com/Miradui/im-ddd/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-10B981.svg)](LICENSE)

*13 个 Go 微服务（12 个核心 IM 服务 + 独立授权 `ops-admin`）· React 19 Web 客户端 · 独立 TS / Go SDK · 压测/运维/死信 CLI · Docker Compose & Helm Chart*

[核心亮点](#核心亮点) · [系统架构](#系统架构) · [快速启动](#快速启动) · [仓库结构](#仓库结构) · [性能与可靠性实测](#性能与可靠性实测) · [文档索引](#文档索引)

</div>

---

## 核心亮点

- **编译器级 DDD 架构守卫**：7 个核心领域微服务严格遵循 Clean + Hexagonal 分层，通过 [`pkg/archtest`](pkg/archtest/) 基于 `go/packages` 的静态测试阻止基础设施代码渗入 `domain/` 与 `usecase/`；每个限界上下文独占数据库，服务间仅通过 gRPC 与 Kafka 领域事件通信。
- **消息不丢、不重、严格有序**：支持纯事务尾序号（`tx`）、MongoDB Leaf-Segment 双 Buffer 号段（`segment`）与 Redis 原子递增三模式会话级 `Seq` 分配；MongoDB 副本集 ACID 事务 Outbox 与 PostgreSQL `SKIP LOCKED` Outbox 可靠投递 Kafka；端到端结合 Push + Pull 空洞自愈、三层幂等，以及 Kafka 分区退避与 [`cli-dlq`](clients/cli-dlq/) 精确坐标定向重放。
- **高可用双网关与混合扩散群聊**：双 WebSocket 二进制 Protobuf 网关（`gw-1` / `gw-2`）通过 etcd Lease 注册保活，支持五阶段优雅摘流（RFC 6455 `1001 Going Away`，零误踢）与 `SIGKILL` 无感切换；群聊正文仅存一份，默认超过 500 人切读扩散、低于 400 人切回写扩散，区间内迟滞防抖。
- **完整 IM 业务与多端 SDK**：覆盖多端自同步、同端互踢、已读回执、撤回终态一致、MinIO 预签名直传与 SHA-256 秒传、权限隔离 CQRS 全文检索；提供 React 19 日常聊天 Web 端（[`web/`](web/)）与零框架依赖的双语言 SDK（[`@im-ddd/sdk`](sdk/ts/)、[`sdk/go/imclient`](sdk/go/imclient/)）。
- **全链路可观测与生产交付**：W3C `traceparent` 贯穿 WS → gRPC → Outbox → Kafka → 跨网关推送（Jaeger + Prometheus + Grafana 12 面板）；支持原生 TLS 1.3/WSS、`*_FILE` 密钥挂载、带 SHA-256 校验的版本化迁移、元数据隐私隔离的 [`ops-admin`](services/ops-admin/)、默认 Dry-Run 的 [`cli-ops`](clients/cli-ops/) 与全 13 服务 [Helm Chart](deployments/helm/im-ddd/)。

---

## 系统架构

```mermaid
flowchart TB
    subgraph Clients["客户端与 SDK"]
        WEB["Web IM Client\n(React 19 + IndexedDB)"]
        SDK["独立 SDK\n(@im-ddd/sdk · Go imclient)"]
        CLI["运维与压测 CLI\n(cli-bench · cli-dlq · cli-ops)"]
    end

    subgraph Edge["接入、路由与运维面"]
        APIGW["api-gateway (:8080)\nHTTPS REST / Ed25519 JWT"]
        GW["gateway-1 / gateway-2\n(WSS :8881/:8882 · gRPC :9081/:9082)\n限流 · 背压 · 优雅摘流"]
        PRES["presence-svc\n多端在线路由 & 同端互踢"]
        DELIV["delivery-svc\n混合扩散路由 & BatchPush"]
        OPS["ops-admin\nRBAC 审计 · Metadata-Only"]
    end

    subgraph Domains["DDD 限界上下文微服务 (Clean + Hexagonal + archtest)"]
        ID["identity-svc\n认证 / Ed25519 JWT"]
        REL["relation-svc\n好友 / 黑名单"]
        GRP["group-svc\n群管理 / 迟滞模式"]
        MSG["message-svc\nMongo RS Outbox / Seq"]
        CONV["conversation-svc\n会话同步 / 已读回执"]
        MEDIA["media-svc\nMinIO 预签名 / 秒传"]
        SEARCH["search-svc\nCQRS 权限全文检索"]
        PUSH["push-svc\n离线推送路由"]
    end

    subgraph Infra["基础设施与可观测栈"]
        PG[("PostgreSQL 16\n5 个隔离业务库")]
        MONGO[("MongoDB 7 RS\n消息库 + Outbox")]
        REDIS[("Redis 7\n路由 / 幂等 / 缓存")]
        KAFKA{{"Kafka 3.9 KRaft\n按 conv_id 分区有序"}}
        ETCD[("etcd v3\n服务发现 & Lease")]
        MINIO[("MinIO S3\n媒体对象存储")]
        OBS["Jaeger :16686 · Prometheus :9090 · Grafana :3001"]
    end

    WEB & SDK & CLI -->|HTTPS REST| APIGW
    WEB & SDK & CLI <-->|WSS Protobuf Frame| GW

    APIGW --> ID & REL & GRP & MSG & CONV & MEDIA & SEARCH
    GW --> PRES & MSG & CONV
    GW -.->|Lease| ETCD

    MSG -->|ACL| REL & GRP & MEDIA
    MSG --> MONGO
    MSG -.->|Outbox Relay| KAFKA
    ID & REL & GRP & CONV & MEDIA --> PG
    PRES --> REDIS
    MEDIA --> MINIO

    KAFKA --> DELIV & CONV & SEARCH & PUSH
    DELIV --> PRES & GRP & CONV
    DELIV -->|gRPC BatchPush| GW
    DELIV -.->|Watch| ETCD

    OPS -.->|只读元数据与指标| Infra
    Edge & Domains -.->|OTLP /metrics| OBS
```

---

## 快速启动

### 环境要求

- Go `1.26+`、Node.js `22+`、Docker & Docker Compose v2

### 方式一：本地混合开发（推荐日常调试与压测）

基础设施运行在 Docker 中，13 个核心 Go 进程（含 `gw-1` / `gw-2` 双网关）在宿主机编译直跑：

```bash
git clone https://github.com/Miradui/im-ddd.git
cd im-ddd

# 1. 启动基础设施（PostgreSQL / MongoDB RS / Redis / Kafka KRaft / etcd / MinIO）
make infra-up

# 2. 执行版本化数据库迁移（幂等并校验 SHA-256）
make migrate

# 3. （可选）启动可观测栈：Prometheus (:9090) + Grafana (:3001) + Jaeger (:16686)
make obs-up

# 4. 启动全部 13 个核心 Go 进程（如需 OTLP 追踪可附加 OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318）
make m1-up

# 5. 启动 Web 客户端（访问 http://localhost:5173）
cd web && npm install && npm run dev
```

常用控制命令：`make m1-status`（进程状态）、`make m1-down`（停止本地服务）、`make migrate-status`（迁移版本校验）、`make infra-down`（停止基础设施）。

### 方式二：全容器一键启动（Docker Compose）

```bash
# 构建并拉起基础设施 + 自动迁移 + 13 个核心服务容器 + Nginx Web（http://localhost:5173）
make cluster-up

# 如需同时启用 Prometheus + Grafana + Jaeger 与 OTLP 全链路追踪：
OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 \
docker compose -f deployments/compose/docker-compose.infra.yml \
  -f deployments/compose/docker-compose.cluster.yml \
  --profile obs up -d --build
```

### 方式三：Kubernetes / 独立 SDK

- **生产部署与安全基线**：Helm v3 Chart 位于 [`deployments/helm/im-ddd/`](deployments/helm/im-ddd/)（覆盖全部 13 个服务、探针、PDB/HPA、迁移 Hook、TLS 1.3/WSS Ingress、灰度发布与 NetworkPolicy），环境模板位于 [`deployments/env/`](deployments/env/)；上线前运行 `make security-check` 核验 [`SECURITY.md`](SECURITY.md) 加固项。
- **独立双语言 SDK**：零 React 依赖的 TypeScript SDK（[`sdk/ts/`](sdk/ts/)，`@im-ddd/sdk`）与 Go SDK（[`sdk/go/imclient/`](sdk/go/imclient/)），详见 [M9 独立 SDK 与互通报告](docs/architecture/16-sdk-and-multiclient.md)。

---

## 仓库结构

```text
im-ddd/
├── api/                    # Buf 管理的 Protobuf 协议契约与 Go 生成代码
├── pkg/                    # 纯技术共享底座（ddd/outbox/idgen/auth/discovery/mq/storage/config/obs/archtest）
├── services/               # 12 个核心业务微服务 + 独立授权 ops-admin 管理端
├── sdk/
│   ├── ts/                 # 零 React TypeScript SDK（@im-ddd/sdk）与 Node 无头示例
│   └── go/                 # Go SDK（sdk/go/imclient）与命令行聊天示例
├── clients/                # cli-bench（压测/容量/混沌）、cli-dlq（死信重放）、cli-ops（Dry-Run 运维）
├── web/                    # React 19 + TS + Vite + Tailwind + Zustand + IndexedDB Web 客户端
├── deployments/            # Dockerfile、Docker Compose、分环境模板、Helm Chart、迁移脚本与监控配置
├── scripts/                # 版本化迁移、本地集群启停、安全审计及 M8/M9/M10 实机演练脚本
├── tests/e2e/              # 分布式端到端与 SIGKILL 故障转移测试套件
├── docs/architecture/      # 架构设计、迭代路线与性能/高可用/发布验收报告
└── .github/workflows/      # CI（测试/架构守卫/SDK/安全审计/镜像烟测）与 Reliability 集群回归
```

---

## 性能与可靠性实测

以下为本机 13 进程双网关集群（Apple Silicon，真实 MongoDB RS 事务 + Outbox + Kafka + ACL，详见 [M6.5 容量报告](docs/architecture/14-capacity-and-soak-performance.md)、[M8 高可用报告](docs/architecture/15-ha-and-ops-report.md) 与 [M10 发布报告](docs/architecture/17-production-release-and-slo.md)）的实测摘要：

| 维度 | 测试场景 | 核心实测结果 |
| --- | --- | --- |
| **长连接容量** | 10,000 空闲 WS 长连接（双网关） | 100% 建连，单连接 Heap **`17.76 KiB`**、RSS `37.27 KiB`、**`2.00` goroutines/conn** |
| **跨网关突发** | 20 对 × 25 条单聊（500 条突发，3 轮中位） | SendAck P99 **`34.77 ms`**，投递 P99 **`52.91 ms`**，吞吐 **`7,776–9,801 msg/s`**（100% 送达） |
| **混合群聊扩散** | 100 人写扩散 / 1,000 人读扩散 | 写扩散 4,950/4,950 投递 P99 **`117.63 ms`**；读扩散 14,985/14,985 通知 P99 **`145.51 ms`** |
| **持续稳态 Soak** | 3 分钟 100 msg/s 稳态 + 洪峰 + 百人群混跑 | **`20,480 / 20,480`**（100%，0 重复/0 错误），投递 P50 **`16.91 ms`** / P99 **`92.95 ms`**，结束后 `LAG = 0` |
| **高可用与灾备** | 网关摘流 / 灰度回滚 / PG & MongoDB 灾备 | 优雅排空 **`27–299 ms`**（零 `KICK_NOTIFY`）；PG/MongoDB 隔离恢复 RTO **`< 500 ms`**（校验 100% 一致） |

### 常用校验与实机演练命令

```bash
make verify          # 全仓校验：go vet + go test -race (含 archtest) + TS SDK + Web typecheck/vitest/build
make security-check  # 对照 SECURITY.md 核验 staging/prod 配置、Helm 安全上下文与非 root 镜像
make e2e             # M1–M5 分布式 E2E（含群扩散往返切换、SIGKILL gateway-1 与 gw-2 自动补拉）
make chaos           # 4 项分布式混沌演练（跨网关 / 并发幂等 / 服务端丢包补拉 / 断线切换）
make m8-drills       # 8 项高可用演练（优雅摘流 / Redis·Kafka·Mongo 重启 / PG 灾备 / cli-ops / ops-admin）
make m9-interop      # 真实双网关 Node.js @im-ddd/sdk <-> Go SDK 跨语言双向互通与离线补拉
make m10-drill       # 版本化迁移 + TLS 1.3/WSS 部署 + 灰度升级与回滚 + PG/Mongo 灾备恢复
```

> 浏览器 E2E 回归（Playwright Chromium）：在双网关集群运行状态下执行 `cd web && npm ci && npx playwright install chromium && npm run test:e2e`。

---

## 文档索引

完整文档目录见 [`docs/architecture/README.md`](docs/architecture/README.md)：

| 主题 | 文档 |
| --- | --- |
| **DDD 与系统架构** | [01. 战略设计与限界上下文](docs/architecture/01-ddd-strategic-design.md) · [02. 战术设计与六边形分层](docs/architecture/02-ddd-tactical-design.md) · [03. 分布式核心与消息全链路](docs/architecture/03-distributed-system-design.md) · [04. 协议与多模存储模型](docs/architecture/04-protocol-and-storage.md) |
| **工程与前端规划** | [05. Monorepo 结构与 M0–M4 路线](docs/architecture/05-repo-and-roadmap.md) · [06. Web 前端与 SDK 内核设计](docs/architecture/06-frontend-architecture.md) · [07. M5–M10 迭代路线图](docs/architecture/07-iteration-roadmap.md) |
| **一致性与容错恢复** | [08. 事务尾序号与幂等回执](docs/architecture/08-message-consistency.md) · [09. Web 重试与离线恢复](docs/architecture/09-web-recovery.md) · [10. Kafka 消费失败与死信重放](docs/architecture/10-kafka-recovery.md) |
| **性能与容量压测** | [11. Outbox 批量发布](docs/architecture/11-outbox-performance.md) · [12. 投递分区并发](docs/architecture/12-delivery-performance.md) · [13. 发送路径精简与批提交](docs/architecture/13-send-ack-performance.md) · [14. M6.5 分级容量与万级长连接](docs/architecture/14-capacity-and-soak-performance.md) |
| **高可用、SDK 与发布** | [15. M8 高可用演练与运维体系](docs/architecture/15-ha-and-ops-report.md) · [16. M9 独立 SDK 与多端互通](docs/architecture/16-sdk-and-multiclient.md) · [17. M10 生产发布、SLO 与安全验收](docs/architecture/17-production-release-and-slo.md) |

---

## 参与贡献与许可

- [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) · [MIT License](LICENSE)
