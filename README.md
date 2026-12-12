# im-ddd — 分布式即时通讯系统（DDD + Clean Architecture + Hexagonal）

基于 **Go Monorepo + React 19 TypeScript** 从零构建的工业级分布式即时通讯系统。项目严格采用 **领域驱动设计（DDD）** 划分限界上下文，业务微服务内部落地 **Clean Architecture + 六边形架构（Ports & Adapters）**，并通过 `go/packages` 静态依赖守卫（[`pkg/archtest`](pkg/archtest/)）强制阻止基础设施泄漏进领域层。

---

## 核心特性

- **双网关水平扩展与在线路由**：默认运行双有状态 WebSocket 网关（`gw-1` / `gw-2`），基于 **etcd Lease** 实现服务注册与 10s 宕机自动摘除；`presence-svc` 维护多端设备路由并支持同端互踢（`KickNotify`）。
- **消息不丢、不重、严格有序**：
  - **保序**：单会话单调递增 `seq`，支持两种可切换发号模式——**Redis 原子递增 + MongoDB 冷启动安全恢复**（默认）与 **MongoDB Leaf-Segment 双 Buffer 异步预取号段发号器**（`SEQ_ALLOCATOR_MODE=segment`，80% 阈值后台预取，摆脱 Redis 持久化依赖）。
  - **幂等**：`(sender_id, client_msg_id)` Redis 缓存 + MongoDB 唯一索引兜底 + 消费端 `consumed_events` 去重。
  - **可靠性**：MongoDB 副本集（`rs0`）多文档 ACID 事务（`messages` + `outbox_events`）+ Transactional Outbox Relay 投递 Kafka + 客户端 Push+Pull 空洞检测与 Two-Phase Sync 断线补拉。
- **单聊 / 小群 / 大群混合扩散（Hybrid Fanout）**：
  - 统一单份消息持久化（绝不复制 N 份消息正文）；
  - 普通群（成员 ≤ 500）采用写扩散（`WriteFanout`）批量推送；
  - 超大群（成员 > 500，带 400 迟滞回切阈值）自动切换读扩散（`ReadFanout`），仅更新单行 `group_timeline_meta` 并推送轻量 `SyncNotify`，未读数读时动态计算。
- **全功能扩展闭环**：
  - **消息撤回三端联动**：2 分钟时间窗 / 群主管理员越权校验 → 实时 `RecallNotify` 替换气泡 + 会话摘要刷新 + 搜索索引即时删除；
  - **富媒体存储（MinIO）**：预签名 PUT/GET 直传 + **SHA256 秒传命中复用** + 发送前 `VerifyMediaReady` ACL 校验；
  - **CQRS 全文检索**：消费 Kafka 实时维护倒排索引（支持 OpenSearch 与零依赖内存引擎自动切换），查询前经 `conversation-svc` 严格校验可见会话与 `min_visible_seq`（零越权）；
  - **离线推送与免打扰**：全端离线且未免打扰时路由至 `im.push.offline`，由 `push-svc` 分发至 Webhook/调试缓冲。
- **高可用防护与可观测性**：Gateway 单连接令牌桶限流（429）、256 帧有界下行写缓冲背压指标、全链路结构化日志、Prometheus 指标抓取与预置 Grafana 大盘。

---

## 仓库结构

```text
im-ddd/
├── docs/architecture/        # 6 篇完整奠基架构文档（战略/战术/分布式/协议/路线图/前端）
├── api/
│   ├── proto/                # Protobuf 权威契约（Buf 管理，统一生成 Go + TypeScript）
│   └── gen/go/               # Go gRPC & Protobuf 生成代码
├── pkg/                      # 无业务语义的共享技术底座（ddd/outbox/idgen/etcd/kafka/pg/mongo/redis/jwt/obs/archtest）
├── services/                 # 12 个独立微服务（运行时 13 进程，含双 gateway）
│   ├── api-gateway/          # HTTP REST 控制面入口（JWT 鉴权、CORS、gRPC 聚合）
│   ├── gateway/              # 有状态 WebSocket 长连接网关（gw-1 / gw-2，Protobuf 二进制帧）
│   ├── presence/             # 多端在线路由表 & 同端互踢协调
│   ├── delivery/             # Kafka 消费 + 混合扩散路由 + BatchPush 合并 + 离线推送路由
│   ├── identity/             # 用户身份与 Ed25519 JWT 签发（PG im_identity）
│   ├── relation/             # 好友审批与黑名单（PG im_relation）
│   ├── group/                # 群组管理与混合扩散迟滞状态机（PG im_group）
│   ├── message/              # 消息核心域与发号器（MongoDB RS im_message）
│   ├── conversation/         # 会话列表、未读红点与已读回执（PG im_conversation）
│   ├── media/                # 预签名直传与 SHA256 秒传（PG im_media + MinIO）
│   ├── search/               # CQRS 全文检索读模型（OpenSearch / 内置倒排引擎）
│   └── push/                 # 离线推送适配（Mock RingBuffer + 可选 Webhook）
├── clients/cli-bench/        # Go 分布式压测（bench）、4 项混沌故障演练（chaos）与交互式客户端（chat）
├── web/                      # React 19 + TS + Vite + Tailwind + Zustand + IndexedDB Web IM 客户端
├── deployments/
│   ├── docker/               # 统一多阶段 Go Dockerfile（单文件构建全部 12 微服务）
│   ├── compose/              # docker-compose.infra.yml（底座）+ docker-compose.cluster.yml（全容器集群）
│   ├── migrations/           # PostgreSQL 5 库隔离 DDL + MongoDB 索引与集合初始化
│   ├── prometheus/           # 宿主机模式 & 容器集群模式双套抓取配置
│   └── grafana/              # 预置 Datasource 与 12 面板 IM Overview Dashboard
├── scripts/                  # 数据库迁移与 13 进程本地一键启停脚本
└── tests/e2e/                # M1–M4 分布式端到端与真进程级 SIGKILL 故障演练测试套件
```

---

## 快速启动

### 方式一：本地混合开发模式（推荐日常开发与调试）

基础设施运行在 Docker 中，13 个 Go 微服务进程在宿主机秒级编译运行：

```bash
# 1. 启动基础设施（PostgreSQL / MongoDB RS / Redis / Kafka KRaft / etcd / MinIO）
make infra-up

# 2. 初始化 5 个 PG 业务库与 MongoDB 索引/集合（幂等可重复执行）
make migrate

# 3. 编译并一键启动全部 13 个 Go 进程（含双网关 gw-1 / gw-2）
make m1-up
# 可选：启用 MongoDB Leaf-Segment 号段发号器与混沌测试钩子
# SEQ_ALLOCATOR_MODE=segment GATEWAY_CHAOS_ENABLED=true make m1-up

# 4. 启动 Web 前端（访问 http://localhost:5173）
cd web && npm install && npm run dev
```

常用运维命令：
```bash
make m1-status      # 查看 13 进程运行状态
make m1-down        # 优雅停止 13 进程
make obs-up         # 启动 Prometheus (:9090) + Grafana (:3000，免密自动加载 IM 大盘)
```

### 方式二：全容器化一键部署（Docker Compose）

使用多阶段静态镜像一键构建并启动基础设施 + 自动迁移 + 13 个 Go 容器 + Nginx Web 前端：

```bash
# 一键拉起全套分布式集群 + Web 前端（默认 http://localhost:5173）
make cluster-up

# 如需同时启动 Prometheus & Grafana 监控栈：
docker compose -f deployments/compose/docker-compose.infra.yml \
  -f deployments/compose/docker-compose.cluster.yml \
  --profile obs up -d --build

# 查看状态 / 停止集群
make cluster-ps
make cluster-down
```

---

## 测试、故障演练与性能基准

### 1. 单元测试、竞态检测与架构守卫

```bash
# 全仓 Go 竞态检测单测（含全部 7 个业务域 Clean+Hexagonal 依赖守卫）
make test

# 前端类型检查、Vitest 单元/集成测试与生产构建
cd web && npm run typecheck && npm run test && npm run build
```

### 2. 端到端分布式验收与真进程级故障演练（M1–M4）

```bash
# 启动测试参数集群（小阈值演示大群 ReadFanout + Segment 发号器 + 混沌丢包开关）
SEQ_ALLOCATOR_MODE=segment SEQ_SEGMENT_STEP=20 \
GROUP_READ_FANOUT_THRESHOLD=3 GATEWAY_CHAOS_ENABLED=true \
./scripts/dev-m1.sh up

# 运行全套 M1 + M2 + M3 + M4 E2E 测试（含 SIGKILL 强杀 gateway-1 自愈与自动拉起恢复）
make e2e
```

### 3. CLI 压测与 4 项混沌演练工具（`clients/cli-bench`）

```bash
# 一键运行 4 项分布式故障演练（跨网关通信、并发重复包幂等、服务端混沌丢包补拉、断线切换重连同步）
make chaos

# 运行多网关跨节点并发压测（支持 table / markdown / json 输出）
go run ./clients/cli-bench bench --pairs 20 --msgs 25 --output table

# 启动交互式终端聊天客户端
go run ./clients/cli-bench chat --username alice --password 'StrongPass!2026' --register
```

#### 本地实机压测基准参考（Apple Silicon，13 进程集群，MongoDB Leaf-Segment 发号器）

> 测试条件：`cli-bench bench --pairs 20 --msgs 25`（40 个活跃 WebSocket 长连接分布于 `gw-1` / `gw-2`，500 条 100% 跨网关单聊消息，开启真实 MongoDB RS ACID 事务 + Outbox + Kafka + ACL 校验，`SEQ_SEGMENT_STEP=20` 触发 20 次异步号段预取切换）。

| 指标 | 样本数 | P50 | P95 | P99 | 吞吐 / 完整率 |
| --- | --- | --- | --- | --- | --- |
| **WS Connect + JWT Auth** | 40 | 9.95 ms | 10.81 ms | 11.02 ms | 100% 建连成功 |
| **SendAck RTT（含 DB 事务）** | 500 | 97.05 ms | 163.51 ms | 166.93 ms | **2,865.17 msg/s** |
| **跨网关端到端投递** | 500 | 1,322.97 ms | 2,278.93 ms | 2,329.28 ms | **100.00% (500/500)，0 丢包 / 0 错误** |

---

## 架构设计文档

完整的架构决策、战术模型、协议规范与演进路线详见 [`docs/architecture/`](docs/architecture/README.md)：

1. [01. DDD 战略设计与限界上下文映射](docs/architecture/01-ddd-strategic-design.md)
2. [02. DDD 战术设计（Clean + Hexagonal 分层与聚合根）](docs/architecture/02-ddd-tactical-design.md)
3. [03. 分布式核心架构与消息全链路设计](docs/architecture/03-distributed-system-design.md)
4. [04. 通信协议与多模存储模型（PG / MongoDB / Redis / Kafka）](docs/architecture/04-protocol-and-storage.md)
5. [05. Go Monorepo 工程结构与 M0–M4 实施路线图](docs/architecture/05-repo-and-roadmap.md)
6. [06. Web 前端架构与纯 TS IM SDK 内核设计](docs/architecture/06-frontend-architecture.md)
