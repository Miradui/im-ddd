<div align="center">

# im-ddd (GoIM)

**基于 Go 的分布式即时通讯系统（从单机 GoIM 原型演进重构）**

[![Release](https://img.shields.io/badge/Release-v1.0.0-10B981)](CHANGELOG.md)
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod)
[![React](https://img.shields.io/badge/React-19%20%2B%20TypeScript-61DAFB?logo=react&logoColor=black)](web/package.json)
[![CI](https://github.com/Miradui/im-ddd/actions/workflows/ci.yml/badge.svg)](https://github.com/Miradui/im-ddd/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-10B981.svg)](LICENSE)

[项目简介](#项目简介) · [系统架构](#系统架构) · [快速启动](#快速启动) · [仓库结构](#仓库结构)

</div>

---

## 项目简介

一个基于 Go 的分布式即时通讯项目，参考 DDD 分层思路拆分为网关、消息、会话、群组、投递等微服务，支持单聊/群聊、多端同步、已读回执、消息撤回、文件上传与全文检索，配套 React 19 Web 客户端、TS/Go SDK、本地压测与可观测工具。

---

## 系统架构

```mermaid
flowchart TB
    subgraph Clients["客户端与工具"]
        WEB["Web 客户端\n(React 19 + IndexedDB)"]
        SDK["TS / Go SDK\n(@im-ddd/sdk · imclient)"]
        CLI["压测与运维 CLI\n(cli-bench · cli-dlq · cli-ops)"]
    end

    subgraph Edge["接入与路由层"]
        APIGW["api-gateway (:8080)\nREST / JWT 鉴权"]
        GW["gateway-1 / gateway-2\n(WS :8881/:8882 · gRPC :9081/:9082)\n限流 · 背压 · 优雅下线"]
        PRES["presence-svc\n多端在线路由"]
        DELIV["delivery-svc\n混合扩散 & BatchPush"]
    end

    subgraph Domains["核心业务微服务"]
        ID["identity-svc\n账号 / 认证"]
        REL["relation-svc\n好友 / 黑名单"]
        GRP["group-svc\n群管理 / 扩散模式"]
        MSG["message-svc\n连续 Seq / Outbox"]
        CONV["conversation-svc\n会话视图 / 已读"]
        MEDIA["media-svc\nMinIO 预签名"]
        SEARCH["search-svc\n权限全文检索"]
        PUSH["push-svc\n离线推送路由"]
    end

    subgraph Infra["存储、消息与可观测基础设施"]
        PG[("PostgreSQL 16\n分库隔离")]
        MONGO[("MongoDB 7 RS\n消息表 + Outbox")]
        REDIS[("Redis 7\n路由 / 幂等 / 缓存")]
        KAFKA{{"Kafka 3.9 KRaft\n按 conv_id 分区"}}
        ETCD[("etcd v3\n服务发现 & Lease")]
        MINIO[("MinIO S3\n对象存储")]
        OBS["Jaeger :16686 · Prometheus :9090 · Grafana :3001"]
    end

    WEB & SDK & CLI -->|HTTP REST| APIGW
    WEB & SDK & CLI <-->|WS Protobuf Frame| GW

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

    Edge & Domains -.->|OTLP /metrics| OBS
```

---

## 快速启动

### 环境要求

- Go `1.26+`、Node.js `22+`、Docker & Docker Compose v2

### 方式一：本地混合启动（推荐日常调试与压测）

基础设施运行在 Docker 中，核心 Go 服务在宿主机直接编译运行：

```bash
git clone https://github.com/Miradui/im-ddd.git
cd im-ddd

# 1. 启动基础设施（PostgreSQL / MongoDB RS / Redis / Kafka / etcd / MinIO）
make infra-up

# 2. 执行版本化数据库迁移
make migrate

# 3. （可选）启动可观测栈：Prometheus (:9090) + Grafana (:3001) + Jaeger (:16686)
make obs-up

# 4. 启动本地多服务双网关集群（如需 OTLP 追踪可附加 OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318）
make m1-up

# 5. 启动 Web 客户端（访问 http://localhost:5173）
cd web && npm install && npm run dev
```

常用控制命令：`make m1-status`（查看状态）、`make m1-down`（停止本地服务）、`make migrate-status`（检查迁移版本）、`make infra-down`（停止基础设施）。

### 方式二：Docker Compose 全容器一键启动

```bash
# 拉起基础设施 + 自动迁移 + 全部核心服务容器 + Web 端（http://localhost:5173）
make cluster-up
```

### 常用校验与演练命令

```bash
make verify      # 全仓校验：go vet + go test -race（含 archtest）+ SDK 与 Web 构建单测
make e2e         # 分布式端到端测试（含群扩散切换、SIGKILL 网关故障转移与补拉）
make chaos       # 4 项混沌演练（跨网关 / 并发幂等 / 服务端丢包补拉 / 断线切换）
make m8-drills   # 高可用重启演练（优雅下线 / Redis·Kafka·Mongo 重启 / PG 备份恢复）
```

> 更多演练与部署命令（如 `make m9-interop`、`make m10-drill`、`make security-check`）见 `Makefile`。

---

## 仓库结构

```text
im-ddd/
├── api/                    # Buf 管理的 Protobuf 协议定义与生成代码
├── pkg/                    # 共享技术底座（ddd / outbox / idgen / auth / discovery / mq / obs / archtest）
├── services/               # 核心业务与网关微服务（含独立运维后台 ops-admin）
├── sdk/                    # 独立 TypeScript SDK (@im-ddd/sdk) 与 Go SDK (sdk/go/imclient)
├── clients/                # cli-bench（压测/容量/混沌）、cli-dlq（死信重放）、cli-ops（运维清理）
├── web/                    # React 19 + TypeScript + IndexedDB Web 客户端
├── deployments/            # Dockerfile、Docker Compose、环境模板、Helm Chart、迁移与监控配置
├── scripts/                # 数据库迁移、本地集群启停及高可用/发布演练脚本
├── tests/e2e/              # 分布式端到端与故障转移测试
├── docs/architecture/      # 架构设计、迭代记录与性能/高可用验收报告
└── .github/workflows/      # GitHub Actions CI 与集群可靠性回归
```

---

## 说明与许可

- [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) · [MIT License](LICENSE)
