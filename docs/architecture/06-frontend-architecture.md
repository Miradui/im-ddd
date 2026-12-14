# 06. 前端架构设计（Web IM 客户端 + 独立 TS IM SDK）

本篇定义位于 Monorepo `web/` 目录下的完整 Web IM 客户端架构。前端与后端共享 `api/proto/` 契约（自动生成 TypeScript Protobuf 代码），同样践行**内核与 UI 解耦**的整洁分层思想，使 IM 实时通信协议、保序与离线同步引擎完全独立于 React 渲染层。

---

## 1. 技术栈与核心能力

| 层次 | 选型 | 理由与定位 |
| --- | --- | --- |
| 框架与构建 | React 19 + TypeScript 5 + Vite | 极速热更新、强类型契约、组件生态成熟 |
| 样式与交互 | Tailwind CSS v4 + Lucide Icons | 现代简洁聊天界面、暗/亮色主题、高定制效率 |
| 状态管理 | Zustand | 细粒度订阅，高频消息到达时避免全树重渲染 |
| 虚拟列表 | `@tanstack/react-virtual` | 支撑单会话数万条历史消息流畅滚动不卡顿 |
| 本地持久化 | IndexedDB（Dexie.js） | 按 `(user_id, device_id)` 隔离本地消息、待发请求和会话 `local_seq`，支持[刷新重试与断点续传](09-web-recovery.md) |
| 协议编解码 | `@bufbuild/protobuf`（Protobuf-ES v2） | 与 Go 后端共享同一份 `api/proto/`，二进制 WebSocket 帧 100% 强类型对齐 |
| 调试可观测 | 内置 **IM DevTools 调试抽屉** | 实时展示当前连接 `gateway_id`、`conn_id`、心跳 RTT、会话 `local_seq / server_max_seq / read_seq`、空洞补拉日志、模拟弱网/手动断连切换节点 |

---

## 2. Clean 分层目录结构（SDK 内核与 React UI 彻底分离）

```text
web/
├── package.json
├── vite.config.ts                 # 本地代理 /api -> api-gateway，/ws -> gateway-1 / gateway-2
└── src/
    ├── gen/proto/                 # `buf generate` 自动生成的 TS Protobuf 契约（禁止手改）
    ├── core/                      # 【纯 TypeScript IM SDK 内核：零 React 依赖】
    │   ├── transport/             # WebSocket 引擎：Binary Frame 编解码、心跳 Ping/Pong、指数退避重连、Gateway 节点切换
    │   ├── sync/                  # 同步与可靠投递引擎：
    │   │                          #   - Outbox 重试队列 (client_msg_id 幂等 + 等待 ServerAck)
    │   │                          #   - Seq 空洞检测 (seq > local_seq + 1 自动触发 SyncRange 补拉)
    │   │                          #   - 大群 SyncNotify 合并节流拉取 (250ms debounce)
    │   │                          #   - 断线重连 Two-Phase Sync (先拉会话列表 -> 按需补拉消息)
    │   ├── storage/               # 按用户和设备分库，包含 messages、conversations、pendingOutbox
    │   ├── api/                   # 控制面 HTTP REST Client（自动附带 JWT、401 RefreshToken 无感续签）
    │   └── im-client.ts           # 统一门面 IMClient（向外发射强类型事件供 Zustand 订阅）
    ├── stores/                    # 【应用状态层：Zustand 切片，消费 IMClient 事件】
    │   ├── authStore.ts           # 当前登录态、device_id（Tab 级隔离支持同浏览器多开模拟多设备）
    │   ├── connectionStore.ts     # 连接状态、gateway_id、RTT、调试事件流（供 DevTools 展示）
    │   ├── conversationStore.ts   # 会话列表、置顶/免打扰、总未读数、选中会话
    │   ├── messageStore.ts        # 当前会话消息流、发送中/失败重发状态、已读回执水位线
    │   └── socialStore.ts         # 好友列表、好友申请、黑名单、群组与成员列表
    ├── features/                  # 【UI 业务特性模块】
    │   ├── auth/                  # 登录 / 注册页（支持一键选择连接 gw-1 或 gw-2 方便联调）
    │   ├── chat/                  # 会话侧栏、虚拟消息列表、输入框（@提及、图片/文件上传、撤回气泡、已读勾）
    │   ├── contacts/              # 好友管理、新朋友审批、黑名单
    │   ├── groups/                # 建群弹窗、群资料抽屉、成员/禁言/权限管理、大群读扩散标识
    │   ├── search/                # 全局与会话内历史消息搜索弹窗（关键词高亮 + 跳转定位）
    │   └── devtools/              # 可折叠分布式调试面板（Gateway 节点、Seq 水位线、一键断网/空洞模拟）
    └── app/                       # 根布局、路由与主题配置
```

---

## 3. 多用户 / 多设备本地联调设计

为方便在一台电脑上直接验证分布式多节点与多端同步：
1. **Tab 级会话隔离**：默认使用 `sessionStorage` 存储 `access_token`、`user_id` 和自动生成的 `device_id`（而非共享的 `localStorage`），打开 3 个浏览器标签页即可同时登录：
   - Tab 1：用户 A（Web Device 1，连 `gateway-1`）
   - Tab 2：用户 A（Web Device 2，连 `gateway-2`）→ 验证多端实时同步发消息 & 清红点
   - Tab 3：用户 B（Web Device 1，连 `gateway-2`）→ 验证跨节点单聊、已读回执、撤回
2. **IndexedDB 按 `(user_id, device_id)` 分库**：多标签页互不污染本地 `local_seq` 与消息缓存，真实模拟独立物理终端。

---

## 4. 前后端同步垂直交付节奏（对应 M0–M3）

| 里程碑 | 前端交付物 | 端到端联调场景 |
| --- | --- | --- |
| **M0** | `web/` Vite + React + Tailwind + Zustand 骨架、`buf.gen.yaml` 同时生成 Go & TS Protobuf、`core/transport` 帧编解码与 `IMClient` 基础接口 | `buf generate` 同时生成双端代码；`npm run build` & `vitest` 编解码测试通过 |
| **M1** | 登录/注册页、三栏式单聊界面（会话列表、消息气泡、发送中/ACK/失败重发、未读红点）、IndexedDB 离线持久化、**IM DevTools 调试抽屉** | 多开标签页分别连 `gw-1`/`gw-2` 实时单聊、停掉 `gw-1` 观察自动重连 `gw-2` 并通过 `Seq` 补齐离线消息 |
| **M2** | 好友申请/联系人/黑名单管理页、建群与群成员/禁言管理抽屉、群聊界面（@提及、大群读扩散模式提示与节流拉取） | 拉黑实时拦截提示、普通群实时广播、大群自动切读扩散同步 |
| **M3** | 单聊已读回执勾选状态、多端红点实时清零、同端互踢弹窗提示、消息右键撤回、图片/文件拖拽上传与预览（MinIO 预签名直传）、全局历史消息搜索弹窗 | 完整微信/飞书级核心 IM 交互闭环 |
