# M9 · 独立 SDK、跨版本协议兼容与多端互通报告

> 交付日期：2026-12-18｜互操作脚本：[scripts/m9-sdk-interop.sh](../../scripts/m9-sdk-interop.sh)｜验证命令：`make sdk-test`、`make m9-interop`、`make verify`

## 1. 独立 SDK 架构与核心契约

为避免客户端核心协议状态机被 React / Zustand / Vite 等 Web 视图层绑死，M9 交付两套完全独立、可嵌入任意运行时的 SDK：

### 1.1 TypeScript SDK（`@im-ddd/sdk`，`sdk/ts/`）

- **零框架依赖**：`dependencies` 仅保留 `@bufbuild/protobuf`，无 React、无 Zustand、无 DOM/Vite 耦合，可直接运行于浏览器、Node.js（Native `WebSocket` + `fetch`）、Electron 主进程/渲染进程及 React Native。
- **模块化边界**：
  - [interfaces.ts](../../sdk/ts/src/interfaces.ts)：定义连接状态机（`ConnectionState`）、事件总线（`IMEventMap`）、消息与会话模型、媒体上传与可插拔存储接口 `IMStorageAdapter`、兼容多运行时的 `WSLike`。
  - [storage.ts](../../sdk/ts/src/storage.ts)：开箱即用的 `MemoryStorageAdapter`（支持撤回终态保护与发件箱持久队列），业务侧可替换为浏览器 IndexedDB 或桌面/移动端 SQLite。
  - [gap-tracker.ts](../../sdk/ts/src/gap-tracker.ts)：按会话严格单调递增序号追踪器，支持乱序缓冲、重复丢弃与精准缺口区间（`missingRanges`）计算。
  - [protocol.ts](../../sdk/ts/src/protocol.ts)：基于 Protobuf ES（`buf.gen.yaml` 独立目标 `sdk/ts/src/proto`，带 `import_extension=js` 原生 ESM 兼容）的二进制帧编解码器。
  - [http-client.ts](../../sdk/ts/src/http-client.ts)：登录/注册、网关发现（兼容 `{id, url}` 对象与纯字符串列表）、用户查询、会话/消息增量同步、已读上报与 SHA-256 秒传/直传上传。
  - [im-sdk.ts](../../sdk/ts/src/im-sdk.ts)：完整连接生命周期、`1001 Going Away` 网关优雅摘流快速切换下一节点（100ms 切走而非触发被踢弹窗）、同 `clientMsgId` 幂等超时重传、收到 `PUSH_MSG` / `SEND_MSG_ACK` / `SYNC_NOTIFY` 时自动缺口补拉。
- **无 React 示例**：[headless-demo.ts](../../sdk/ts/examples/headless-demo.ts) 与 [interop-peer.mjs](../../sdk/ts/examples/interop-peer.mjs)。

### 1.2 Go SDK（`sdk/go/imclient`）与 CLI 聊天端

- **公开 Go 包**：[types.go](../../sdk/go/imclient/types.go)、[http.go](../../sdk/go/imclient/http.go)、[client.go](../../sdk/go/imclient/client.go)，面向后端机器人、自动化压测、桌面后端核心（如 Wails）与命令行客户端。
- **对称能力**：自动网关发现、WebSocket 鉴权与心跳、`1001 Going Away` 快速节点轮转重连、同 `clientMsgId` 幂等重试、基于 `GapTracker` 的乱序缓冲与 `PUSH_MSG` / `SEND_MSG_ACK` / `SYNC_NOTIFY` 自动 HTTP 缺口补拉。
- **独立命令行聊天端**：[sdk/go/examples/chat/main.go](../../sdk/go/examples/chat/main.go) 支持交互聊天与脚本化单发/等待模式。

---

## 2. 跨版本协议兼容规则

双方 SDK 与网关严格遵守以下向后/向前兼容契约（并在 TS Vitest 与 Go `-race` 单测中均已验证）：

1. **帧版本策略（`Frame.version`）**：当前发送 `v1`；拒绝 `version < 1` 的非法旧帧；收到高于本地已知版本（如未来 `v3`）的帧时，不中断连接，继续按 Protobuf 未知字段容忍规则解包并触发 `protocolNotice` 回调。
2. **未知命令容忍（`Frame.command`）**：遇到尚未实现的未来命令号（例如测试中的 `command=999`）时安全忽略并上报 `protocolNotice`，绝不崩溃或断开长连接。
3. **可扩展负载（`MessagePayload.ext`）**：未知扩展键（如 `m9_future_flag: "v2"`、`reply_to`、`forward_bundle`）跨语言透明透传保留，老版本客户端可正常显示正文且不报错。
4. **优雅摘流语义隔离**：网关缩容/滚动升级仅发 RFC 6455 `1001 Going Away`，与异地登录顶号 `COMMAND_KICK_NOTIFY` 严格分离；双 SDK 收到 `1001` 均在 ~80–100ms 内切换至下一健康网关无缝续连。

---

## 3. 桌面端与移动端方案评估

| 端侧形态 | 推荐方案 | SDK 复用方式 | 评估结论 |
| --- | --- | --- | --- |
| 桌面端（macOS / Windows / Linux） | **Tauri / Electron**（优先 Tauri 降低常驻内存） | 复用 Web 界面 + `@im-ddd/sdk`；本地存储将 `IMStorageAdapter` 替换为 SQLite（`tauri-plugin-sql` / `better-sqlite3`），系统通知改接原生 OS Notification | 复用度 >90%，研发与维护成本最低 |
| 移动端（iOS / Android） | **Flutter** 或 **React Native**（偏重性能与统一渲染选 Flutter，偏重与 Web 团队复用选 React Native） | React Native 可直接复用 `@im-ddd/sdk` + 原生 SQLite 适配；Flutter 可通过 `gomobile` / FFI 封装 `sdk/go/imclient` 为共享核心库（长连接、GapTracker、幂等重传统一收口） | 核心协议与弱网状态机无需双端重复实现，仅原生层处理 APNs/FCM 离线推送与后台保活 |

---

## 4. 验证记录与真实跨 SDK 互通证据

1. **TypeScript SDK 单测与编译**（`cd sdk/ts && npm run typecheck && npm test && npm run build`）：
   - `4/4` Vitest 通过：覆盖 `SeqGapTracker` 乱序/去重/连续推进、协议 `v3` 前向兼容与 `v0` 拒绝、未知命令 `999` 容忍、同 `clientMsgId` 丢包重试、缺口自动 HTTP 补拉、撤回与已读事件、媒体秒传、以及 `1001 Going Away` 切至 `gw-2`。
2. **Go SDK 并发安全测试**（`go test -v -race ./sdk/go/...`）：
   - `TestClientRetryGapRepairFailoverAndCompat` 通过 `-race`：覆盖丢 ACK 重试校验同 `clientMsgId`、未知命令 `999` + `v3` 兼容、`seq=3` 触发自动补拉 `seq=2`、`1001 Going Away` 切至 `gw-2`。
3. **真实 13 进程双网关跨 SDK 互通**（`./scripts/m9-sdk-interop.sh`）：
   - **Phase 1（双向实时收发 + 扩展透传 + 已读回执）**：Node.js 无 React `@im-ddd/sdk` 连 `gateway-1`（`:8881`），Go SDK CLI 连 `gateway-2`（`:8882`）；Go 发 `seq=1`（`ext={"client":"cli","sdk":"go"}`），TS 发 `seq=2`（`ext={"sdk":"ts","runtime":"node-headless","m9_future_flag":"v2"}`）。实测暴露并顺手修复了双 SDK 在 `SEND_MSG_ACK` 发现前置缺口时未触发补拉的真实缺陷——修复后 TS 收到 `SEND_MSG_ACK(seq=2)` 自动补拉回 `seq=1`，Go 实时收到 `seq=2` 完整 `ext` 并上报已读，TS 实时收到 `readReceipt seq=2`。
   - **Phase 2（断线离线消息补拉）**：TS SDK 主动断开后，Go SDK 连续发送 `seq=3`（`offline-from-go-1`）与 `seq=4`（`offline-from-go-2`）；TS 重新执行 `syncAll()` 完整拉回 `4/4` 条消息，序号严格单调递增、零丢失零重复。
4. **全仓回归**：`make verify` 全绿（`go vet ./...`、全仓 `go test -race ./...`、`sdk/ts` typecheck/test/build、`web` 128 项 Vitest 与 Vite 生产构建）。
