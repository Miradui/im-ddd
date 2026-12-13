/**
 * 纯 TypeScript WebSocket 二进制传输引擎（零 React 依赖）
 *
 * 能力：
 * - Binary ArrayBuffer 帧收发
 * - 显式连接状态机（idle -> connecting -> authenticating -> connected / reconnecting / disconnected / kicked）
 * - 指数退避 + 抖动自动重连（支持多 Gateway 节点自动故障转移）
 * - Gateway 节点切换与事件发射（供上层 IMClient 与 DevTools 观测）
 * - 心跳定时器调度接口（由上层注入 Protobuf CMD_PING 帧发送逻辑）
 */

export type ConnectionStatus =
  | 'idle'
  | 'connecting'
  | 'authenticating'
  | 'connected'
  | 'reconnecting'
  | 'disconnected'
  | 'kicked';

export interface GatewayEndpoint {
  readonly id: string;
  readonly url: string;
  readonly label?: string;
}

export interface ReconnectPolicy {
  /** 首次重连基础退避时间（毫秒），默认 500ms */
  readonly initialDelayMs: number;
  /** 最大退避上限（毫秒），默认 15000ms */
  readonly maxDelayMs: number;
  /** 指数乘数，默认 2 */
  readonly multiplier: number;
  /** 抖动比例 [0, 1]，默认 0.2（±20%） */
  readonly jitterRatio: number;
  /** 最大重连次数，0 表示无限重连 */
  readonly maxAttempts: number;
}

export const DEFAULT_RECONNECT_POLICY: ReconnectPolicy = {
  initialDelayMs: 500,
  maxDelayMs: 15_000,
  multiplier: 2,
  jitterRatio: 0.2,
  maxAttempts: 0,
};

export interface StatusChangeEvent {
  readonly prevStatus: ConnectionStatus;
  readonly status: ConnectionStatus;
  readonly gatewayId: string;
  readonly attempt: number;
}

export interface GatewaySwitchedEvent {
  readonly fromGatewayId: string;
  readonly toGatewayId: string;
  readonly url: string;
  readonly reason: 'manual' | 'failover';
}

export interface BinaryMessageEvent {
  readonly data: ArrayBuffer;
  readonly receivedAtMs: number;
}

export interface ReconnectScheduledEvent {
  readonly attempt: number;
  readonly delayMs: number;
  readonly gatewayId: string;
}

export interface CloseEventInfo {
  readonly code: number;
  readonly reason: string;
  readonly wasClean: boolean;
  readonly gatewayId: string;
}

export interface WsTransportEventMap {
  statusChange: StatusChangeEvent;
  gatewaySwitched: GatewaySwitchedEvent;
  open: { readonly gatewayId: string; readonly url: string };
  binaryMessage: BinaryMessageEvent;
  close: CloseEventInfo;
  error: { readonly error: Error; readonly gatewayId: string };
  reconnectScheduled: ReconnectScheduledEvent;
  heartbeatTick: { readonly timestampMs: number; readonly gatewayId: string };
}

export type WsTransportEventName = keyof WsTransportEventMap;
type EventHandler<T> = (payload: T) => void;

export interface WsTransportOptions {
  readonly endpoints: readonly GatewayEndpoint[];
  readonly initialGatewayId?: string;
  readonly reconnectPolicy?: Partial<ReconnectPolicy>;
  /** 心跳间隔（毫秒），0 表示关闭心跳定时器，默认 25000ms */
  readonly heartbeatIntervalMs?: number;
  /** 可选自定义 WebSocket 工厂，方便单测注入 MockSocket */
  readonly webSocketFactory?: (url: string) => WebSocket;
}

/**
 * 纯函数：计算第 attempt 次（从 1 开始）重连的指数退避延迟（含随机抖动）。
 */
export function computeBackoffDelay(
  attempt: number,
  policy: ReconnectPolicy = DEFAULT_RECONNECT_POLICY,
  randomFn: () => number = Math.random,
): number {
  const safeAttempt = Math.max(1, Math.floor(attempt));
  const exponential = policy.initialDelayMs * Math.pow(policy.multiplier, safeAttempt - 1);
  const capped = Math.min(policy.maxDelayMs, exponential);

  if (policy.jitterRatio <= 0) {
    return Math.round(capped);
  }
  const clampedJitter = Math.min(1, policy.jitterRatio);
  const spread = capped * clampedJitter;
  const offset = (randomFn() * 2 - 1) * spread;
  return Math.max(0, Math.round(capped + offset));
}

function resolveWebSocketUrl(rawUrl: string): string {
  if (/^wss?:\/\//i.test(rawUrl)) {
    return rawUrl;
  }
  if (typeof globalThis.location !== 'undefined' && globalThis.location.host) {
    const protocol = globalThis.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const normalizedPath = rawUrl.startsWith('/') ? rawUrl : `/${rawUrl}`;
    return `${protocol}//${globalThis.location.host}${normalizedPath}`;
  }
  return rawUrl;
}

export class WsTransportClient {
  private endpoints: GatewayEndpoint[];
  private readonly policy: ReconnectPolicy;
  private readonly heartbeatIntervalMs: number;
  private readonly webSocketFactory: (url: string) => WebSocket;
  private readonly listeners = new Map<WsTransportEventName, Set<EventHandler<unknown>>>();

  private currentEndpointIndex: number;
  private status: ConnectionStatus = 'idle';
  private socket: WebSocket | null = null;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private manualDisconnect = false;

  constructor(options: WsTransportOptions) {
    if (options.endpoints.length === 0) {
      throw new Error('WsTransportClient requires at least one GatewayEndpoint');
    }
    this.endpoints = [...options.endpoints];
    this.policy = {
      ...DEFAULT_RECONNECT_POLICY,
      ...options.reconnectPolicy,
    };
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 25_000;
    this.webSocketFactory = options.webSocketFactory ?? ((url) => new WebSocket(url));

    const initialIdx = options.initialGatewayId
      ? this.endpoints.findIndex((ep) => ep.id === options.initialGatewayId)
      : 0;
    this.currentEndpointIndex = initialIdx >= 0 ? initialIdx : 0;
  }

  on<K extends WsTransportEventName>(
    event: K,
    handler: EventHandler<WsTransportEventMap[K]>,
  ): () => void {
    let bucket = this.listeners.get(event);
    if (!bucket) {
      bucket = new Set();
      this.listeners.set(event, bucket);
    }
    bucket.add(handler as EventHandler<unknown>);
    return () => {
      bucket?.delete(handler as EventHandler<unknown>);
    };
  }

  getStatus(): ConnectionStatus {
    return this.status;
  }

  getCurrentGateway(): GatewayEndpoint {
    return this.endpoints[this.currentEndpointIndex];
  }

  getAvailableGateways(): readonly GatewayEndpoint[] {
    return this.endpoints;
  }

  /**
   * 运行时更新可用 Gateway 节点列表（例如从 api-gateway 动态发现），并定位首选节点。
   */
  setEndpoints(
    endpoints: readonly GatewayEndpoint[],
    preferredGatewayId?: string | null,
  ): GatewayEndpoint {
    if (endpoints.length === 0) {
      throw new Error('WsTransportClient requires at least one GatewayEndpoint');
    }
    const prevCurrentId = this.getCurrentGateway()?.id;
    const isActiveConnection =
      this.status === 'connecting' ||
      this.status === 'authenticating' ||
      this.status === 'connected';

    this.endpoints = [...endpoints];

    let nextIdx = 0;
    if (preferredGatewayId) {
      const preferredIdx = this.endpoints.findIndex((ep) => ep.id === preferredGatewayId);
      if (preferredIdx >= 0) {
        nextIdx = preferredIdx;
      }
    } else if (isActiveConnection && prevCurrentId) {
      const existingIdx = this.endpoints.findIndex((ep) => ep.id === prevCurrentId);
      if (existingIdx >= 0) {
        nextIdx = existingIdx;
      }
    }

    this.currentEndpointIndex = nextIdx;
    return this.endpoints[this.currentEndpointIndex];
  }

  getReconnectAttempt(): number {
    return this.reconnectAttempt;
  }

  connect(gatewayId?: string): void {
    if (gatewayId) {
      const targetIdx = this.endpoints.findIndex((ep) => ep.id === gatewayId);
      if (targetIdx === -1) {
        throw new Error(`Unknown gateway endpoint id: ${gatewayId}`);
      }
      if (targetIdx !== this.currentEndpointIndex) {
        const fromId = this.getCurrentGateway().id;
        this.currentEndpointIndex = targetIdx;
        const nextEp = this.getCurrentGateway();
        this.emit('gatewaySwitched', {
          fromGatewayId: fromId,
          toGatewayId: nextEp.id,
          url: nextEp.url,
          reason: 'manual',
        });
      }
    }

    this.manualDisconnect = false;
    this.clearReconnectTimer();
    this.openSocket(this.reconnectAttempt > 0 ? 'reconnecting' : 'connecting');
  }

  /**
   * 主动切换到目标 Gateway 节点；若当前已连接或正在重连，则立即重建长连接。
   */
  switchGateway(gatewayId: string): void {
    const targetIdx = this.endpoints.findIndex((ep) => ep.id === gatewayId);
    if (targetIdx === -1) {
      throw new Error(`Unknown gateway endpoint id: ${gatewayId}`);
    }

    const fromEp = this.getCurrentGateway();
    const targetEp = this.endpoints[targetIdx];
    const shouldReconnect =
      this.status === 'connecting' ||
      this.status === 'authenticating' ||
      this.status === 'connected' ||
      this.status === 'reconnecting';

    this.currentEndpointIndex = targetIdx;
    if (fromEp.id !== targetEp.id) {
      this.emit('gatewaySwitched', {
        fromGatewayId: fromEp.id,
        toGatewayId: targetEp.id,
        url: targetEp.url,
        reason: 'manual',
      });
    }

    if (shouldReconnect) {
      this.clearReconnectTimer();
      this.teardownSocket(1000, 'switch-gateway');
      this.reconnectAttempt = 0;
      this.manualDisconnect = false;
      this.openSocket('connecting');
    }
  }

  /**
   * 标记上层已完成 AuthResp 握手，正式进入 connected 状态并开启心跳调度。
   */
  markAuthenticated(): void {
    if (this.status === 'authenticating' || this.status === 'connecting') {
      this.reconnectAttempt = 0;
      this.transitionStatus('connected');
      this.startHeartbeat();
    }
  }

  /**
   * 收到同端互踢（CMD_KICK_NOTIFY）后调用，停止重连并进入 kicked 终态。
   */
  markKicked(reason = 'kicked'): void {
    this.manualDisconnect = true;
    this.clearReconnectTimer();
    this.stopHeartbeat();
    this.teardownSocket(4001, reason);
    this.transitionStatus('kicked');
  }

  disconnect(reason = 'manual-disconnect'): void {
    this.manualDisconnect = true;
    this.clearReconnectTimer();
    this.stopHeartbeat();
    this.reconnectAttempt = 0;
    this.teardownSocket(1000, reason);
    this.transitionStatus('disconnected');
  }

  /**
   * 模拟网络抖动/节点宕机：强制关闭当前 socket 并触发故障转移重连流程（供 DevTools 使用）。
   */
  simulateDropAndReconnect(): void {
    this.manualDisconnect = false;
    this.stopHeartbeat();
    this.teardownSocket(4000, 'simulated-network-drop');
    this.scheduleReconnect();
  }

  /**
   * 发送二进制 Protobuf 帧（ArrayBuffer / Uint8Array）。
   */
  sendBinary(payload: ArrayBuffer | Uint8Array): boolean {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
      return false;
    }
    if (payload instanceof Uint8Array) {
      const copy = new Uint8Array(payload.byteLength);
      copy.set(payload);
      this.socket.send(copy.buffer);
    } else {
      this.socket.send(payload);
    }
    return true;
  }

  destroy(): void {
    this.disconnect('client-destroyed');
    this.listeners.clear();
  }

  private openSocket(nextStatus: 'connecting' | 'reconnecting'): void {
    this.stopHeartbeat();
    this.teardownSocket(1000, 'reopen');

    const endpoint = this.getCurrentGateway();
    const resolvedUrl = resolveWebSocketUrl(endpoint.url);
    this.transitionStatus(nextStatus);

    let ws: WebSocket;
    try {
      ws = this.webSocketFactory(resolvedUrl);
      ws.binaryType = 'arraybuffer';
    } catch (err) {
      this.emit('error', {
        error: err instanceof Error ? err : new Error(String(err)),
        gatewayId: endpoint.id,
      });
      this.scheduleReconnect();
      return;
    }

    this.socket = ws;

    ws.onopen = () => {
      if (this.socket !== ws) {
        return;
      }
      this.transitionStatus('authenticating');
      this.emit('open', { gatewayId: endpoint.id, url: resolvedUrl });
    };

    ws.onmessage = (event: MessageEvent) => {
      if (this.socket !== ws) {
        return;
      }
      const receivedAtMs = Date.now();
      if (event.data instanceof ArrayBuffer) {
        this.emit('binaryMessage', { data: event.data, receivedAtMs });
      } else if (typeof Blob !== 'undefined' && event.data instanceof Blob) {
        void event.data.arrayBuffer().then((buffer) => {
          if (this.socket === ws) {
            this.emit('binaryMessage', { data: buffer, receivedAtMs });
          }
        });
      }
    };

    ws.onerror = () => {
      if (this.socket !== ws) {
        return;
      }
      this.emit('error', {
        error: new Error(`WebSocket transport error on ${endpoint.id} (${resolvedUrl})`),
        gatewayId: endpoint.id,
      });
    };

    ws.onclose = (event: CloseEvent) => {
      if (this.socket !== ws) {
        return;
      }
      this.socket = null;
      this.stopHeartbeat();
      this.emit('close', {
        code: event.code,
        reason: event.reason,
        wasClean: event.wasClean,
        gatewayId: endpoint.id,
      });

      if (this.manualDisconnect || this.status === 'kicked') {
        return;
      }
      this.scheduleReconnect();
    };
  }

  private scheduleReconnect(): void {
    this.clearReconnectTimer();

    const nextAttempt = this.reconnectAttempt + 1;
    if (this.policy.maxAttempts > 0 && nextAttempt > this.policy.maxAttempts) {
      this.transitionStatus('disconnected');
      return;
    }

    this.reconnectAttempt = nextAttempt;

    // 多节点场景下，连续重连时轮换 Gateway 节点实现客户端故障转移
    if (this.endpoints.length > 1) {
      const fromEp = this.getCurrentGateway();
      this.currentEndpointIndex = (this.currentEndpointIndex + 1) % this.endpoints.length;
      const nextEp = this.getCurrentGateway();
      this.emit('gatewaySwitched', {
        fromGatewayId: fromEp.id,
        toGatewayId: nextEp.id,
        url: nextEp.url,
        reason: 'failover',
      });
    }

    const delayMs = computeBackoffDelay(this.reconnectAttempt, this.policy);
    const targetEp = this.getCurrentGateway();
    this.transitionStatus('reconnecting');
    this.emit('reconnectScheduled', {
      attempt: this.reconnectAttempt,
      delayMs,
      gatewayId: targetEp.id,
    });

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.manualDisconnect || this.status === 'kicked') {
        return;
      }
      this.openSocket('reconnecting');
    }, delayMs);
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    if (this.heartbeatIntervalMs <= 0) {
      return;
    }
    this.heartbeatTimer = setInterval(() => {
      if (this.status !== 'connected') {
        return;
      }
      this.emit('heartbeatTick', {
        timestampMs: Date.now(),
        gatewayId: this.getCurrentGateway().id,
      });
    }, this.heartbeatIntervalMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer !== null) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private teardownSocket(code: number, reason: string): void {
    if (!this.socket) {
      return;
    }
    const old = this.socket;
    this.socket = null;
    old.onopen = null;
    old.onmessage = null;
    old.onerror = null;
    old.onclose = null;
    try {
      if (old.readyState === WebSocket.CONNECTING || old.readyState === WebSocket.OPEN) {
        old.close(code, reason);
      }
    } catch {
      // 忽略关闭瞬间的浏览器异常
    }
  }

  private transitionStatus(next: ConnectionStatus): void {
    const prev = this.status;
    if (prev === next && next !== 'reconnecting') {
      return;
    }
    this.status = next;
    this.emit('statusChange', {
      prevStatus: prev,
      status: next,
      gatewayId: this.getCurrentGateway().id,
      attempt: this.reconnectAttempt,
    });
  }

  private emit<K extends WsTransportEventName>(event: K, payload: WsTransportEventMap[K]): void {
    const bucket = this.listeners.get(event);
    if (!bucket || bucket.size === 0) {
      return;
    }
    for (const handler of bucket) {
      handler(payload);
    }
  }
}
