# 分布式 IM 系统架构设计总览（Go + DDD）

> 本文档体系是 `im-ddd` 项目的**奠基架构设计文档**，作为后续微服务骨架搭建、接口契约定义、存储建模与分阶段实现的权威蓝图。

---

## 1. 项目定位与架构目标

- **主力语言**：Go 1.23+（Monorepo 单仓多服务，共享基础组件与 Protobuf 契约，各限界上下文服务独立构建与部署）
- **部署形态**：完整微服务分布式架构（独立可水平扩展的长连接网关 `Gateway` + 业务限界上下文微服务 + Kafka 事件总线 + PostgreSQL / MongoDB / Redis / MinIO / OpenSearch），支持通过 **Docker Compose 在本地一键启动多节点分布式集群**（如双 Gateway + 多业务服务）进行端到端联调与故障演练。
- **核心设计原则**：
  1. **严格 DDD 分层与边界隔离**：以业务不变量和通用语言划分限界上下文，杜绝跨服务直连数据库；服务间同步依赖经由防腐层（ACL）隔离，异步协作经由领域事件（Transactional Outbox + Kafka）驱动。
  2. **推拉结合的可靠消息引擎**：Push 负责低延迟实时触达，基于会话级单调递增 `Seq` 的 Pull（空洞补拉 + 增量同步）保障消息 **不丢、不重、有序、多端一致**。
  3. **写扩散与读扩散混合模型**：单聊与普通群（≤ 500 人）采用“单份消息存储 + 轻量会话索引写扩散”，大群（> 500 人）自动切换“读扩散”，兼顾低延迟与抗写放大风暴。
  4. **面向演进的分阶段落地**：架构设计覆盖全功能闭环，工程实现按 M0–M4 建立基础，再按 M5–M10 深化可靠性与产品体验，每阶段均可独立运行与验收。

---

## 2. 技术栈总览

| 层次 | 选型 | 用途与选型理由 |
| --- | --- | --- |
| 开发语言 | Go 1.23+ | 高并发 Goroutine 模型、低内存开销，天然契合长连接网关与微服务 |
| 客户端长连接 | WebSocket + Binary Protobuf Frame | 跨 Web/移动端/CLI 调试友好，二进制载荷紧凑；接入层抽象 `Transport` 预留 Raw TCP/QUIC 扩展 |
| 控制面 API | HTTP/REST（经由 API Gateway / BFF 转发至内部 gRPC） | 登录、联系人、建群、离线拉取、媒体预签名、搜索等请求-响应操作 |
| 服务间通信 | gRPC + Protobuf | 强类型契约、高性能、原生支持流式与 Metadata 链路透传 |
| 服务注册发现 | etcd v3 | 微服务注册发现、Gateway 节点活跃 Lease 租约管理与宕机摘除 |
| 消息队列 | Apache Kafka（KRaft 模式，无 ZooKeeper） | 领域事件总线、消息异步投递、大群扇出削峰、搜索索引与离线推送解耦 |
| 关系型数据库 | PostgreSQL 16 | 账号、关系链、群组、会话状态、媒体元数据等强事务关系域存储与 Transactional Outbox（支持 `SKIP LOCKED` / `ON CONFLICT` / `JSONB`） |
| 文档数据库 | MongoDB 7（副本集模式） | 海量多态消息时间线（`im_message`）权威存储；原生适配多类型消息文档、水平分片与副本集多文档事务 Outbox（可演进 Change Streams） |
| 缓存与状态存储 | Redis 7 | 在线路由表（Presence）、会话 `Seq` 发号、短期幂等去重、小群成员缓存、未读与摘要加速 |
| 对象存储 | MinIO（S3 兼容） | 图片/语音/文件客户端预签名直传，与核心消息链路完全解耦 |
| 全文搜索 | OpenSearch / Meilisearch（CQRS 读模型） | 异步消费消息事件构建倒排索引，支持按会话与权限检索历史消息 |
| 前端 Web 客户端 | React 19 + TypeScript + Vite + Tailwind + Zustand + IndexedDB | 独立 TS IM SDK 内核与 UI 分离；通过 Protobuf-ES 共享二进制帧契约；内置分布式调试面板 |
| 可观测性 | OpenTelemetry + Prometheus + `slog` | 全链路 `trace_id` 透传、连接数/推送延迟/消费积压指标、结构化日志 |

---

## 3. 系统全景架构图

```mermaid
flowchart TB
    subgraph Clients["客户端（Web / iOS / Android / CLI压测端）"]
        C1["Client A (Device 1)"]
        C2["Client A (Device 2)"]
        C3["Client B"]
    end

    subgraph Edge["接入边缘层（无状态/有状态水平扩展）"]
        APIGW["API Gateway (HTTP/REST -> gRPC)\n鉴权 / 限流 / 路由"]
        GW1["IM Gateway Node 1\n(WebSocket 长连接 / 心跳 / 编解码)"]
        GW2["IM Gateway Node 2\n(WebSocket 长连接 / 心跳 / 编解码)"]
    end

    subgraph CoreServices["DDD 限界上下文微服务群 (gRPC)"]
        ID["identity-svc\n身份与设备认证"]
        REL["relation-svc\n好友与黑名单"]
        GRP["group-svc\n群组与成员权限"]
        MSG["message-svc\n消息权威存储 / Seq / 撤回"]
        CONV["conversation-svc\n会话列表 / 未读 / 多端同步"]
        MEDIA["media-svc\n媒体资产 / 预签名"]
        SEARCH["search-svc\n消息全文检索 (CQRS)"]
    end

    subgraph DeliveryFabric["在线路由与投递引擎"]
        PRES["presence-svc\n多端在线路由 / 状态"]
        DELIV["delivery-svc\n事件路由 / 读写扩散推送"]
        PUSH["push-svc\n离线推送适配器 (APNs/FCM/Mock)"]
    end

    subgraph Infra["分布式基础设施"]
        ETCD["etcd\n服务发现 & Gateway Lease"]
        KAFKA["Kafka (KRaft)\n领域事件与投递总线"]
        PG["PostgreSQL 16\n关系/状态分域库 + Outbox"]
        MONGO["MongoDB 7 (RS)\n海量多态消息库 + Outbox"]
        REDIS["Redis 7\n路由表 / Seq / 缓存 / 去重"]
        MINIO["MinIO\n媒体对象存储"]
        OS["OpenSearch\n搜索读模型"]
    end

    C1 & C2 & C3 -- "HTTPS 控制面" --> APIGW
    C1 & C2 -- "WSS 长连接" --> GW1
    C3 -- "WSS 长连接" --> GW2

    APIGW --> ID & REL & GRP & MSG & CONV & MEDIA & SEARCH
    GW1 & GW2 -- "注册连接/心跳" --> PRES
    GW1 & GW2 -- "上行消息/ACK" --> MSG & CONV
    DELIV -- "按 gateway_id 定向 gRPC BatchPush" --> GW1 & GW2

    MSG & CONV & GRP & REL & ID -- "Outbox -> Event" --> KAFKA
    KAFKA --> DELIV & CONV & SEARCH & PUSH

    GW1 & GW2 & CoreServices & DeliveryFabric -.-> ETCD
    ID & REL & GRP & CONV & MEDIA --> PG & REDIS
    MSG --> MONGO & REDIS
    PRES --> REDIS
    MEDIA --> MINIO
    SEARCH --> OS
```

---

## 4. 架构文档索引

| 文档 | 核心内容 |
| --- | --- |
| [01-ddd-strategic-design.md](01-ddd-strategic-design.md) | 通用语言（Ubiquitous Language）、子域分类（核心/支撑/通用域）、6 大限界上下文 + 投递接入面边界、上下文映射图与防腐层设计 |
| [02-ddd-tactical-design.md](02-ddd-tactical-design.md) | 各上下文聚合根、实体、值对象、领域服务、领域事件、不变量、CQRS 读写分离、Transactional Outbox 与 Go 六边形代码规范 |
| [03-distributed-system-design.md](03-distributed-system-design.md) | 多节点 Gateway 路由与 Presence 租约、单聊/小群/大群读写扩散混合模型、消息全链路（保序 Seq/幂等/ACK/空洞补拉）、多端同步、已读回执与故障容错 |
| [04-protocol-and-storage.md](04-protocol-and-storage.md) | WebSocket 二进制帧与 Protobuf 协议契约、内部 gRPC 服务定义、PostgreSQL 分域表与 MongoDB 消息集合模型、Redis Key 规范、Kafka Topic 与分区键规范 |
| [05-repo-and-roadmap.md](05-repo-and-roadmap.md) | Go Monorepo 工程目录结构、Docker Compose 多节点本地分布式集群拓扑、测试与压测体系、M0–M4 分阶段迭代路线图 |
| [06-frontend-architecture.md](06-frontend-architecture.md) | Web IM 前端架构（React/TS/Zustand/IndexedDB）、独立 TS IM SDK（WS/Seq/补拉/多端隔离）与内置分布式 DevTools 面板 |
| [07-iteration-roadmap.md](07-iteration-roadmap.md) | M5–M10 路线、近期四轮计划、可靠性验收矩阵、性能基准与目标 |
| [08-message-consistency.md](08-message-consistency.md) | 候选号、事务提交顺序、幂等回执、失败恢复、实测结果与历史数据边界 |
| [09-web-recovery.md](09-web-recovery.md) | Web 待发队列、分页恢复、清空与已读进度、浏览器和独立集群回归 |
| [10-kafka-recovery.md](10-kafka-recovery.md) | Kafka 分区退避、重启与再均衡、死信坐标、人工重放和幂等验收 |
| [11-outbox-performance.md](11-outbox-performance.md) | M6.1 压测口径、分段追踪、批量发布、租约恢复与 ACK 回退 |
| [12-delivery-performance.md](12-delivery-performance.md) | M6.2 同连接 ACK 等待、投递分区并发对照、资源开销与回退 |
| [13-send-ack-performance.md](13-send-ack-performance.md) | M6.3 发送路径精简、纯事务序号模式与同连接有序批提交对照 |
