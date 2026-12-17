import { SeqGapTracker } from './gap-tracker.js';
import { IMHttpClient } from './http-client.js';
import type {
  AuthSession,
  ConnectionState,
  ConvType,
  IMEventMap,
  IMMessage,
  IMSDKConfig,
  IMStorageAdapter,
  MediaUploadInput,
  MediaUploadResult,
  SendTextOptions,
  WSLike,
} from './interfaces.js';
import {
  buildFrame,
  decodeFrame,
  decodePayload,
  makeTextPayload,
  protoConvType,
  protoItemToIMMessage,
} from './protocol.js';
import { Platform } from './proto/common/v1/types_pb.js';
import {
  AuthReqSchema,
  AuthRespSchema,
  ClientAckSchema,
  Command,
  ErrorPayloadSchema,
  KickNotifySchema,
  MarkReadReqSchema,
  PushMsgSchema,
  ReadReceiptNotifySchema,
  RecallNotifySchema,
  SendMsgAckSchema,
  SendMsgReqSchema,
  SyncNotifySchema,
  type Frame,
} from './proto/gateway/v1/frame_pb.js';
import { MemoryStorageAdapter } from './storage.js';

type Listener<T> = (payload: T) => void;

interface PendingAck {
  clientMsgId: string;
  conversationId: string;
  convType: ConvType;
  targetId: string;
  text: string;
  ext?: Record<string, string>;
  mentionedUserIds?: string[];
  mentionAll?: boolean;
  attempts: number;
  resolve: (msg: IMMessage) => void;
  reject: (err: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
}

/**
 * Standalone, zero-React TypeScript IM SDK client.
 * Manages login/auth, WebSocket connection + failover reconnect (1001 Going Away),
 * idempotent send retry, gap detection + HTTP catch-up, read receipts, recalls, and uploads.
 */
export class IMSDK {
  readonly http: IMHttpClient;
  readonly storage: IMStorageAdapter;
  readonly gapTracker = new SeqGapTracker();

  private readonly cfg: Required<
    Pick<
      IMSDKConfig,
      'heartbeatIntervalMs' | 'ackTimeoutMs' | 'maxSendRetries' | 'autoReconnect' | 'reconnectBaseDelayMs'
    >
  > &
    IMSDKConfig;

  private readonly listeners = new Map<keyof IMEventMap, Set<Listener<any>>>();
  private readonly pendingByRequestId = new Map<string, PendingAck>();
  private readonly pendingByClientMsgId = new Map<string, PendingAck>();

  private state: ConnectionState = 'disconnected';
  private session: AuthSession | null = null;
  private wsUrls: string[] = [];
  private wsUrlIndex = 0;
  private ws: WSLike | null = null;
  private manualDisconnect = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private authResolvers: Array<{ resolve: () => void; reject: (err: Error) => void }> = [];

  constructor(config: IMSDKConfig) {
    this.cfg = {
      heartbeatIntervalMs: 25_000,
      ackTimeoutMs: 5_000,
      maxSendRetries: 3,
      autoReconnect: true,
      reconnectBaseDelayMs: 300,
      ...config,
    };
    this.http = new IMHttpClient(config.apiBaseUrl, config.fetchImpl);
    this.storage = config.storage ?? new MemoryStorageAdapter();
    this.wsUrls = [...(config.wsUrls ?? [])];
  }

  getState(): ConnectionState {
    return this.state;
  }

  getSession(): AuthSession | null {
    return this.session;
  }

  on<K extends keyof IMEventMap>(event: K, listener: Listener<IMEventMap[K]>): () => void {
    let set = this.listeners.get(event);
    if (!set) {
      set = new Set();
      this.listeners.set(event, set);
    }
    set.add(listener);
    return () => set?.delete(listener);
  }

  private emit<K extends keyof IMEventMap>(event: K, payload: IMEventMap[K]): void {
    const set = this.listeners.get(event);
    if (!set) return;
    for (const fn of set) {
      fn(payload);
    }
  }

  private setState(next: ConnectionState, gatewayUrl?: string): void {
    const prev = this.state;
    if (prev === next) return;
    this.state = next;
    this.emit('stateChange', { prev, next, gatewayUrl });
  }

  async login(username: string, password: string): Promise<AuthSession> {
    const deviceId = this.cfg.deviceId || `ts-sdk-${crypto.randomUUID().slice(0, 8)}`;
    const session = await this.http.login(username, password, deviceId, this.cfg.platform ?? 'web');
    this.session = session;
    if (this.wsUrls.length === 0) {
      if (session.wsEndpoints.length > 0) {
        this.wsUrls = [...session.wsEndpoints];
      } else {
        const gws = await this.http.listGateways();
        this.wsUrls = gws.map((g) => g.ws_addr).filter(Boolean);
      }
    }
    return session;
  }

  setSession(session: AuthSession, wsUrls?: string[]): void {
    this.session = session;
    this.http.setAccessToken(session.accessToken);
    if (wsUrls && wsUrls.length > 0) {
      this.wsUrls = [...wsUrls];
    } else if (session.wsEndpoints.length > 0 && this.wsUrls.length === 0) {
      this.wsUrls = [...session.wsEndpoints];
    }
  }

  async connect(): Promise<void> {
    if (!this.session) {
      throw new Error('IMSDK: call login() or setSession() before connect()');
    }
    if (this.wsUrls.length === 0) {
      throw new Error('IMSDK: no WebSocket gateway URLs available');
    }
    this.manualDisconnect = false;
    return this.openSocket();
  }

  disconnect(): void {
    this.manualDisconnect = true;
    this.clearTimers();
    if (this.ws) {
      try {
        this.ws.close(1000, 'client disconnect');
      } catch {
        // ignore
      }
      this.ws = null;
    }
    for (const p of this.pendingByClientMsgId.values()) {
      if (p.timer) clearTimeout(p.timer);
      p.reject(new Error('disconnected'));
    }
    this.pendingByClientMsgId.clear();
    this.pendingByRequestId.clear();
    this.setState('disconnected');
  }

  async sendText(
    conversationId: string,
    convType: ConvType,
    targetId: string,
    text: string,
    options?: SendTextOptions,
  ): Promise<IMMessage> {
    if (!this.session) {
      throw new Error('IMSDK: not authenticated');
    }
    const clientMsgId = options?.clientMsgId || crypto.randomUUID();
    const createdAtMs = Date.now();
    await this.storage.saveOutbox({
      clientMsgId,
      conversationId,
      convType,
      targetId,
      text,
      ext: options?.ext,
      attempts: 0,
      createdAtMs,
    });

    return new Promise<IMMessage>((resolve, reject) => {
      const pending: PendingAck = {
        clientMsgId,
        conversationId,
        convType,
        targetId,
        text,
        ext: options?.ext,
        mentionedUserIds: options?.mentionedUserIds,
        mentionAll: options?.mentionAll,
        attempts: 0,
        resolve,
        reject,
      };
      this.pendingByClientMsgId.set(clientMsgId, pending);
      this.dispatchPending(pending);
    });
  }

  async markRead(conversationId: string, readSeq: number): Promise<void> {
    if (this.state === 'connected' && this.ws) {
      const raw = buildFrame(Command.MARK_READ_REQ, crypto.randomUUID(), MarkReadReqSchema, {
        conversationId,
        readSeq: BigInt(readSeq),
      });
      this.ws.send(raw);
    } else {
      await this.http.markRead(conversationId, readSeq);
    }
  }

  async uploadMedia(input: MediaUploadInput): Promise<MediaUploadResult> {
    return this.http.uploadMedia(input);
  }

  /**
   * Synchronizes all conversations from the server and catches up any missing message ranges.
   */
  async syncAll(): Promise<IMMessage[]> {
    const { conversations } = await this.http.syncConversations(0, 100);
    const pulledAll: IMMessage[] = [];
    for (const conv of conversations) {
      const prev = await this.storage.getConversation(conv.conversationId);
      const knownSeq = Math.max(
        prev?.localSeq ?? 0,
        this.gapTracker.getLocalSeq(conv.conversationId),
        conv.minVisibleSeq,
      );
      if (conv.serverMaxSeq > knownSeq) {
        const fetched = await this.pullRange(conv.conversationId, knownSeq + 1, conv.serverMaxSeq);
        pulledAll.push(...fetched);
      }
      await this.storage.saveConversation({
        ...conv,
        localSeq: this.gapTracker.getLocalSeq(conv.conversationId),
      });
    }
    return pulledAll;
  }

  async pullRange(conversationId: string, startSeq: number, endSeq: number): Promise<IMMessage[]> {
    const collected: IMMessage[] = [];
    let cursor = startSeq;
    while (cursor <= endSeq) {
      const { messages, hasMore } = await this.http.syncMessages(conversationId, cursor, endSeq, 100);
      if (messages.length === 0) break;
      await this.storage.saveMessages(messages);
      this.gapTracker.applySynced(
        conversationId,
        messages.map((m) => m.seq),
      );
      for (const m of messages) {
        collected.push(m);
        this.emit('message', m);
      }
      const lastSeq = messages[messages.length - 1].seq;
      if (!hasMore || lastSeq < cursor) break;
      cursor = lastSeq + 1;
    }
    return collected;
  }

  private openSocket(): Promise<void> {
    const url = this.wsUrls[this.wsUrlIndex % this.wsUrls.length];
    this.setState(this.reconnectAttempt > 0 ? 'reconnecting' : 'connecting', url);

    const factory =
      this.cfg.webSocketFactory ??
      ((u: string) => new (globalThis.WebSocket as unknown as new (u: string) => WSLike)(u));
    const socket = factory(url);
    socket.binaryType = 'arraybuffer';
    this.ws = socket;

    return new Promise<void>((resolve, reject) => {
      this.authResolvers.push({ resolve, reject });

      socket.onopen = () => {
        if (this.ws !== socket || !this.session) return;
        this.setState('authenticating', url);
        const authFrame = buildFrame(Command.AUTH_REQ, crypto.randomUUID(), AuthReqSchema, {
          accessToken: this.session.accessToken,
          deviceId: this.session.deviceId,
          platform: this.mapPlatform(),
        });
        socket.send(authFrame);
      };

      socket.onmessage = (ev) => {
        if (this.ws !== socket) return;
        void this.handleRawMessage(ev.data);
      };

      socket.onerror = () => {
        // onclose handles reconnect
      };

      socket.onclose = (ev) => {
        if (this.ws !== socket) return;
        this.ws = null;
        this.clearHeartbeat();

        if (this.state === 'kicked' || this.manualDisconnect) {
          this.flushAuthResolvers(new Error('connection closed'));
          return;
        }

        // Rotate gateway on 1001 Going Away (graceful drain) or disconnect
        if (this.wsUrls.length > 1) {
          this.wsUrlIndex = (this.wsUrlIndex + 1) % this.wsUrls.length;
        }

        if (this.cfg.autoReconnect) {
          this.setState('reconnecting', this.wsUrls[this.wsUrlIndex % this.wsUrls.length]);
          const delay =
            ev?.code === 1001
              ? 100
              : Math.min(10_000, this.cfg.reconnectBaseDelayMs * Math.pow(2, Math.min(this.reconnectAttempt, 5)));
          this.reconnectAttempt += 1;
          this.reconnectTimer = setTimeout(() => {
            void this.openSocket().catch(() => {});
          }, delay);
        } else {
          this.setState('disconnected');
          this.flushAuthResolvers(new Error(`closed code=${ev?.code ?? 0}`));
        }
      };
    });
  }

  private async handleRawMessage(data: unknown): Promise<void> {
    let bytes: Uint8Array;
    if (data instanceof Uint8Array) {
      bytes = data;
    } else if (data instanceof ArrayBuffer) {
      bytes = new Uint8Array(data);
    } else if (typeof Blob !== 'undefined' && data instanceof Blob) {
      bytes = new Uint8Array(await data.arrayBuffer());
    } else {
      return;
    }

    const decoded = decodeFrame(bytes);
    if (decoded.forwardCompatNotice) {
      this.emit('protocolNotice', {
        version: decoded.frame.version,
        command: decoded.frame.command,
        note: decoded.forwardCompatNotice,
      });
    }
    if (!decoded.compatible) return;

    const frame = decoded.frame;
    switch (frame.command) {
      case Command.AUTH_RESP:
        this.handleAuthResp(frame);
        break;
      case Command.PONG:
        break;
      case Command.SEND_MSG_ACK:
        await this.handleSendAck(frame);
        break;
      case Command.PUSH_MSG:
        await this.handlePushMsg(frame);
        break;
      case Command.SYNC_NOTIFY:
        await this.handleSyncNotify(frame);
        break;
      case Command.READ_RECEIPT_NOTIFY:
        this.handleReadReceipt(frame);
        break;
      case Command.RECALL_NOTIFY:
        await this.handleRecall(frame);
        break;
      case Command.KICK_NOTIFY:
        this.handleKick(frame);
        break;
      case Command.ERROR:
        this.handleError(frame);
        break;
      default:
        // Forward compatibility: unknown future command codes are ignored without tearing down the socket.
        this.emit('protocolNotice', {
          version: frame.version,
          command: frame.command,
          note: `Ignored unknown command ${frame.command}`,
        });
    }
  }

  private handleAuthResp(frame: Frame): void {
    const resp = decodePayload(frame, AuthRespSchema);
    if (!resp.success) {
      const err = new Error(resp.errorMsg || 'authentication failed');
      this.flushAuthResolvers(err);
      this.disconnect();
      return;
    }
    this.reconnectAttempt = 0;
    this.setState('connected');
    this.startHeartbeat();
    this.emit('authenticated', {
      userId: resp.userId.toString(),
      gatewayId: resp.gatewayId,
      connId: resp.connId,
    });
    this.flushAuthResolvers(null);

    // Replay any in-flight unacknowledged sends using the exact same clientMsgId (M5.3 idempotency).
    for (const pending of this.pendingByClientMsgId.values()) {
      this.dispatchPending(pending);
    }
  }

  private async handleSendAck(frame: Frame): Promise<void> {
    const ack = decodePayload(frame, SendMsgAckSchema);
    const pending =
      this.pendingByRequestId.get(frame.requestId) ??
      this.pendingByClientMsgId.get(ack.clientMsgId);
    const seq = Number(ack.seq);
    const msgId = ack.msgId.toString();
    const serverTsMs = Number(ack.serverTsMs) || Date.now();

    if (pending) {
      if (pending.timer) clearTimeout(pending.timer);
      this.pendingByRequestId.delete(frame.requestId);
      this.pendingByClientMsgId.delete(pending.clientMsgId);
      await this.storage.removeOutbox(pending.clientMsgId);

      const committed: IMMessage = {
        clientMsgId: pending.clientMsgId,
        msgId,
        conversationId: ack.conversationId || pending.conversationId,
        convType: pending.convType,
        seq,
        senderId: this.session?.userId ?? '',
        msgType: 'text',
        text: pending.text,
        ext: pending.ext,
        mentionedUserIds: pending.mentionedUserIds,
        mentionAll: pending.mentionAll,
        status: 'sent',
        createdAtMs: serverTsMs,
      };
      await this.storage.saveMessages([committed]);
      const decision = this.gapTracker.observe(committed.conversationId, seq);
      this.emit('messageAck', {
        clientMsgId: committed.clientMsgId,
        msgId,
        conversationId: committed.conversationId,
        seq,
        serverTsMs,
      });
      pending.resolve(committed);
      if (decision.kind === 'gap' && decision.missingRanges.length > 0) {
        for (const r of decision.missingRanges) {
          void this.pullRange(committed.conversationId, r.startSeq, r.endSeq).catch(() => {});
        }
      }
    }
  }

  private async handlePushMsg(frame: Frame): Promise<void> {
    const push = decodePayload(frame, PushMsgSchema);
    if (!push.message) return;
    const msg = protoItemToIMMessage(push.message);
    await this.storage.saveMessages([msg]);

    // Send CLIENT_ACK back to gateway
    if (this.ws && this.state === 'connected') {
      const ackBytes = buildFrame(Command.CLIENT_ACK, crypto.randomUUID(), ClientAckSchema, {
        conversationId: msg.conversationId,
        seq: BigInt(msg.seq),
      });
      this.ws.send(ackBytes);
    }

    const decision = this.gapTracker.observe(msg.conversationId, msg.seq);
    if (decision.kind === 'duplicate') return;

    this.emit('message', msg);
    if (decision.kind === 'gap' && decision.missingRanges.length > 0) {
      for (const r of decision.missingRanges) {
        await this.pullRange(msg.conversationId, r.startSeq, r.endSeq);
      }
    }
  }

  private async handleSyncNotify(frame: Frame): Promise<void> {
    const notify = decodePayload(frame, SyncNotifySchema);
    const maxSeq = Number(notify.maxSeq);
    const cur = this.gapTracker.getLocalSeq(notify.conversationId);
    if (maxSeq > cur) {
      await this.pullRange(notify.conversationId, cur + 1, maxSeq);
    }
  }

  private handleReadReceipt(frame: Frame): void {
    const rr = decodePayload(frame, ReadReceiptNotifySchema);
    this.emit('readReceipt', {
      conversationId: rr.conversationId,
      readerUserId: rr.readerUserId.toString(),
      readSeq: Number(rr.readSeq),
      isSelfSync: rr.isSelfSync,
      readAtMs: Number(rr.readAtMs) || Date.now(),
    });
  }

  private async handleRecall(frame: Frame): Promise<void> {
    const rec = decodePayload(frame, RecallNotifySchema);
    const ev = {
      conversationId: rec.conversationId,
      msgId: rec.msgId.toString(),
      seq: Number(rec.seq),
      operatorId: rec.operatorId.toString(),
      recalledAtMs: Number(rec.recalledAtMs) || Date.now(),
    };
    await this.storage.markRecalled(ev);
    this.emit('recall', ev);
  }

  private handleKick(frame: Frame): void {
    const k = decodePayload(frame, KickNotifySchema);
    this.setState('kicked');
    this.emit('kicked', { reason: k.reason, byDevice: k.byDevice });
    this.disconnect();
  }

  private handleError(frame: Frame): void {
    const err = decodePayload(frame, ErrorPayloadSchema);
    this.emit('error', { code: err.code, message: err.message, requestId: frame.requestId });
    const pending = this.pendingByRequestId.get(frame.requestId);
    if (pending && err.code >= 400 && err.code < 500 && err.code !== 429) {
      if (pending.timer) clearTimeout(pending.timer);
      this.pendingByRequestId.delete(frame.requestId);
      this.pendingByClientMsgId.delete(pending.clientMsgId);
      void this.storage.removeOutbox(pending.clientMsgId);
      pending.reject(new Error(`send rejected (${err.code}): ${err.message}`));
    }
  }

  private dispatchPending(pending: PendingAck): void {
    if (!this.ws || this.state !== 'connected') {
      return; // Will replay automatically once authenticated
    }
    if (pending.timer) clearTimeout(pending.timer);
    pending.attempts += 1;
    const reqId = crypto.randomUUID();
    this.pendingByRequestId.set(reqId, pending);

    const frameBytes = buildFrame(Command.SEND_MSG_REQ, reqId, SendMsgReqSchema, {
      clientMsgId: pending.clientMsgId,
      conversationId: pending.conversationId,
      convType: protoConvType(pending.convType),
      targetId: BigInt(pending.targetId),
      msgType: 1,
      payload: makeTextPayload(pending.text, {
        ext: pending.ext,
        mentionedUserIds: pending.mentionedUserIds,
        mentionAll: pending.mentionAll,
      }),
    });
    this.ws.send(frameBytes);

    pending.timer = setTimeout(() => {
      this.pendingByRequestId.delete(reqId);
      if (pending.attempts >= this.cfg.maxSendRetries) {
        this.pendingByClientMsgId.delete(pending.clientMsgId);
        pending.reject(new Error(`ACK timeout after ${pending.attempts} attempts`));
        return;
      }
      this.dispatchPending(pending);
    }, this.cfg.ackTimeoutMs);
  }

  private startHeartbeat(): void {
    this.clearHeartbeat();
    if (this.cfg.heartbeatIntervalMs <= 0) return;
    this.heartbeatTimer = setInterval(() => {
      if (this.ws && this.state === 'connected') {
        this.ws.send(buildFrame(Command.PING, crypto.randomUUID()));
      }
    }, this.cfg.heartbeatIntervalMs);
  }

  private clearHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearHeartbeat();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private flushAuthResolvers(err: Error | null): void {
    const copy = this.authResolvers.splice(0);
    for (const r of copy) {
      if (err) r.reject(err);
      else r.resolve();
    }
  }

  private mapPlatform(): Platform {
    switch (this.cfg.platform) {
      case 'ios':
        return Platform.IOS;
      case 'android':
        return Platform.ANDROID;
      case 'desktop':
        return Platform.DESKTOP;
      default:
        return Platform.WEB;
    }
  }
}
