# 05. Go Monorepo 工程结构、本地分布式拓扑与实施路线图

本篇定义仓库的物理目录规范、本地 Docker Compose 多节点分布式运行环境、质量保障与压测体系，以及按垂直切片逐步交付的 M0–M4 迭代路线图。

---

## 1. Go Monorepo 目录规划

采用**单仓多服务（Monorepo）+ 单 `go.mod`（或 Go Workspace）**布局：既保证跨服务的 Protobuf 生成代码与基础库零版本漂移，又通过 Go `internal/` 编译器级访问控制强制隔离各限界上下文边界。

```text
im-ddd/
├── docs/
│   └── architecture/              # 奠基架构文档（本文档体系）
├── api/
│   ├── proto/                     # Protobuf 权威契约源（buf.yaml / buf.gen.yaml 管理）
│   │   ├── common/v1/             # MessagePayload, ErrorCode, Pagination
│   │   ├── events/v1/             # 跨上下文领域事件信封与载荷 (Published Language)
│   │   ├── gateway/v1/            # 客户端 WS Frame 协议 + GatewayInternalService
│   │   ├── identity/v1/
│   │   ├── relation/v1/
│   │   ├── group/v1/
│   │   ├── message/v1/
│   │   ├── conversation/v1/
│   │   ├── presence/v1/
│   │   ├── media/v1/
│   │   └── search/v1/
│   └── gen/go/                    # buf generate 生成的 Go gRPC & Protobuf 代码
├── pkg/                           # 【无业务语义的纯技术共享底座】
│   ├── ddd/                       # AggregateRoot 基类、DomainEvent 接口、Clock 抽象
│   ├── outbox/                    # Transactional Outbox 通用写入器 + Relay Worker
│   ├── idgen/                     # Snowflake ID 生成器（支持 worker_id 分配）
│   ├── discovery/etcd/            # etcd 服务注册发现 + gRPC Resolver + Gateway Lease
│   ├── mq/kafka/                  # franz-go Kafka Producer/Consumer 封装 + DLQ + OTel
│   ├── storage/postgres/          # PostgreSQL (pgxpool) 连接池、事务 Context 传递
│   ├── storage/mongo/             # MongoDB 客户端、副本集 Session 事务封装与索引初始化
│   ├── storage/redis/             # Redis 客户端与通用 Lua 脚本加载器
│   ├── auth/jwt/                  # RS256/EdDSA 签发与离线公钥验签
│   ├── obs/                       # slog 结构化日志、OpenTelemetry Trace、Prometheus 指标
│   └── config/                    # 分环境配置加载（YAML + Env Override）
├── services/                      # 【每个限界上下文/运行面独立微服务】
│   ├── api-gateway/               # HTTP REST -> gRPC 统一入口（鉴权、CORS、限流）
│   ├── gateway/                   # 有状态 WebSocket 长连接网关（可启动 N 节点）
│   ├── presence/                  # 多端在线路由表 & 互踢协调
│   ├── delivery/                  # Kafka 事件消费 + 混合扩散路由 + BatchPush
│   ├── identity/                  # Identity & Access 上下文 (DDD 四层)
│   ├── relation/                  # Relationship 上下文 (DDD 四层)
│   ├── group/                     # Group 上下文 (DDD 四层)
│   ├── message/                   # Messaging 核心上下文 (DDD 四层)
│   ├── conversation/              # Conversation & Sync 核心上下文 (DDD 四层)
│   ├── media/                     # Media 资产与预签名服务
│   ├── search/                    # Search CQRS 读模型服务
│   └── push/                      # 离线推送适配服务 (APNs/FCM/Mock)
├── clients/
│   └── cli-bench/                 # Go 交互式测试客户端 & 分布式压测/故障演练工具
├── web/                           # Web IM 客户端 (React 19 + TS + Vite + Tailwind + Zustand + IndexedDB)
│   └── src/
│       ├── gen/proto/             # buf generate 自动生成的 TS Protobuf (共享 api/proto)
│       ├── core/                  # 纯 TS IM SDK 内核 (WS Transport / Seq SyncEngine / IndexedDB)
│       ├── stores/                # Zustand 状态切片
│       └── features/              # 认证/聊天/联系人/群组/搜索/DevTools 调试面板
├── deployments/
│   ├── docker/                    # 统一多阶段 Dockerfile（按 SERVICE 参数构建）
│   ├── compose/
│   │   ├── docker-compose.infra.yml    # PostgreSQL / MongoDB(RS) / Redis / Kafka(KRaft) / etcd / MinIO / OpenSearch / Prometheus
│   │   └── docker-compose.cluster.yml  # 双 gateway (gw-1, gw-2) + 全量微服务集群
│   └── migrations/                # 按库隔离的 PG SQL Migration + Mongo 索引初始化脚本
├── tests/
│   └── e2e/                       # 端到端分布式集成与故障演练测试套件
├── Makefile                       # proto / migrate / infra-up / cluster-up / test / e2e
├── buf.yaml
├── buf.gen.yaml
└── go.mod
```

> **边界守卫规则**：
> - `pkg/` 中严禁出现任何业务概念（例如不能在 `pkg/` 中出现 `Friendship`、`GroupRole` 或 `MessageStatus`）。
> - `services/A/internal/...` 绝不能被 `services/B` 引用（Go 编译器天然强制保障），服务间唯一共享的是 `api/gen/go/` 契约。

---

## 2. 本地分布式集群拓扑（Docker Compose）

为了在本地开发机上真实验证分布式能力，基础设施与应用分离编排（日常开发可只起 `infra` 并在宿主机调试单个 Go 服务，集成验收时一键拉起全集群）：

| 组件 | 实例与端口规划 | 分布式验证目的 |
| --- | --- | --- |
| `postgres` | `5432`（初始化 5 个独立业务库） | 强制 Database-per-Service 隔离、关系域强事务与 Outbox |
| `mongodb` | `27017`（单节点副本集 `rs0`） | 海量多态消息文档存储、副本集多文档 ACID 事务 Outbox 与 Change Streams 支持 |
| `redis` | `6379` | Presence 路由、Seq 发号、幂等缓存、群成员缓存 |
| `kafka`（KRaft） | `9092`（内网） / `19092`（宿主机） | 无 ZooKeeper 轻量部署，支撑多分区事件总线与多消费组 |
| `etcd` | `2379` | 服务注册发现与 Gateway Lease 宕机摘除演练 |
| `minio` | `9000`（S3 API） / `9001`（Console） | 图片/文件预签名直传验证（M3 启用） |
| `opensearch` | `9200` | 消息全文搜索 CQRS 读模型（M3 启用，Compose Profile 可选启动省内存） |
| `gateway-1` & `gateway-2` | WS `8081` / `8082`，内部 gRPC `9081` / `9082` | **默认启动双网关节点**，真实跑通跨节点路由、多端同步与单节点宕机重连自愈 |
| `api-gateway` | HTTP `8080` | 统一控制面入口（并暴露 `/ws-endpoints` 负载均衡分配 `gw-1`/`gw-2`） |

---

## 3. 测试、可观测性与质量保障策略

1. **三层测试金字塔**：
   - **纯领域单元测试（Domain Unit Tests）**：覆盖所有聚合根与领域服务（撤回时间窗、群权限矩阵、单调 `read_seq`、迟滞扩散模式切换等），0 外部依赖，每次改动秒级执行。
   - **仓储与 Outbox 集成测试**：基于真实 PostgreSQL / MongoDB(RS) / Redis 容器测试唯一索引幂等、PG Outbox `FOR UPDATE SKIP LOCKED` 与 Mongo 副本集事务 Outbox、`Seq` 冷启动 DB 恢复。
   - **分布式 E2E 与故障注入测试（`tests/e2e/`）**：启动真实双 Gateway + 微服务栈，跑通单聊跨节点、多端同步、空洞补拉、强杀 `gateway-1` 自愈、大群读扩散切换、撤回与搜索联动。
2. **全链路追踪与核心 SLI 指标**：
   - 客户端帧 `request_id` 映射为 OpenTelemetry `trace_id`，穿透 `Gateway -> message-svc -> Outbox -> Kafka Header -> delivery-svc -> Gateway-2`，一次消息全链路耗时在 Jaeger/Tempo 中一图看清。
   - Prometheus 关键指标：`im_gateway_active_connections`、`im_msg_send_latency_ms`、`im_delivery_e2e_latency_ms`、`im_outbox_pending_lag`、`im_kafka_consumer_lag`。

---

## 4. 分阶段实施路线图（垂直切片交付）

尽管架构设计覆盖全功能全景，工程实现坚持**先跑通最小分布式闭环、再逐层叠加能力**，每个里程碑都有清晰的端到端可验证交付物：

```mermaid
flowchart LR
    M0["M0: 骨架与底座\n仓库/Proto/底座/Compose"]
    M1["M1: 分布式单聊闭环\n双GW+Identity+Msg+Conv+Presence+Delivery"]
    M2["M2: 社交关系与群聊\n好友/黑名单+普通群写扩散+大群读扩散"]
    M3["M3: 多端与扩展能力\n撤回/已读回执/多端互踢/MinIO媒体/ES搜索/离线推送"]
    M4["M4: 压测与高可用加固\n号段发号器/故障演练/可观测仪表盘/性能基准"]

    M0 --> M1 --> M2 --> M3 --> M4
```

| 阶段 | 核心交付内容 | 验收标准（DoD） |
| --- | --- | --- |
| **M0：工程底座与契约** | 初始化 Go Monorepo + `web/` 前端骨架、`buf` 双端（Go + TS）Protobuf 契约、Docker Compose 基础设施（PostgreSQL 5 库迁移 + MongoDB 单节点副本集 `rs0` + Redis + Kafka + etcd）、`pkg/` 共享底座（`ddd`, `outbox`, `idgen`, `discovery`, `mq`, `storage/postgres`, `storage/mongo`, `auth`, `obs`, `archtest`） | `make infra-up && make proto && make migrate` 全部绿灯；Go `pkg/` 与 `web/` 构建及单测通过 |
| **M1：最小分布式单聊闭环** | 后端：`identity-svc`、`gateway-svc`（双节点 `gw-1`/`gw-2`）、`presence-svc`、`message-svc`、`conversation-svc`、`delivery-svc`、`api-gateway`、`cli-bench`；前端：登录/注册、三栏单聊界面、IndexedDB 离线存储、IM DevTools 面板 | 浏览器多开标签页分别连 `gw-1` 与 `gw-2` 实时单聊互通；杀掉 `gw-1` 重连 `gw-2` 后自动补拉离线与空洞消息；重复发包幂等去重通过 |
| **M2：关系链与混合扩散群聊** | 后端：`relation-svc`、`group-svc`、群聊写扩散与大群读扩散；前端：好友审批/黑名单、建群与群管理抽屉、群聊 @提及与大群读扩散同步 | 拉黑即刻拦截单聊；普通群消息实时广播；动态调低测试阈值（如 5 人）验证自动切换读扩散且未读数精准计算 |
| **M3：多端进阶与全扩展闭环** | 后端：已读回执 & 多端清红点、同端互踢、消息撤回三端联动、`media-svc`（MinIO 预签名）、`search-svc`（OpenSearch）、`push-svc`（Mock 离线推送）；前端：已读勾、右键撤回、图片/文件上传预览、全局搜索弹窗 | 多端同时在线收发同步；撤回后气泡/会话摘要/搜索结果同步更新；图片上传与搜索 E2E 测试全部通过 |
| **M4：高可用加固与性能压测** | DB 号段发号器演进、Gateway 背压与限流压测、`cli-bench` 并发连接与吞吐基准报告、完整 4 项分布式故障演练自动化脚本、Prometheus/Grafana 监控大盘 | 自动化故障演练套件 100% 通过；输出本地基准吞吐与 P99 延迟报告 |

后续阶段见 [07. M5–M10 迭代路线图与验收计划](07-iteration-roadmap.md)。
