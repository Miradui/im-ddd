import { create } from '@bufbuild/protobuf';
import {
  IMHttpClient,
  makeGroupConversationId,
  makeSingleConversationId,
  parseGroupConversationId,
  parseSingleConversationPeerId,
  type ConversationDTO,
  type GatewayEndpointDTO,
  type MessageDTO,
  type UpdateConversationSettingsRequest,
  type UserProfileDTO,
} from '@/core/api/http-client';
import {
  createIMDatabase,
  type ConversationTypeValue,
  type IMDatabase,
  type MessageTypeValue,
  type StoredConversation,
  type StoredMessage,
  type StoredMessageStatus,
} from '@/core/storage/db';
import { SeqGapTracker, type SeqRange, type TrackerApplyResult } from '@/core/sync/gap-detector';
import {
  buildFrame,
  decodeFramePayload,
  ProtobufFrameCodec,
} from '@/core/transport/frame-codec';
import {
  WsTransportClient,
  type ConnectionStatus,
  type GatewayEndpoint,
  type GatewaySwitchedEvent,
  type ReconnectPolicy,
  type StatusChangeEvent,
} from '@/core/transport/ws-client';
import {
  ConversationType,
  FileBodySchema,
  ImageBodySchema,
  MessagePayloadSchema,
  MessageStatus,
  MessageType,
  Platform,
  TextBodySchema,
  type MessageItem,
  type MessagePayload,
} from '@/gen/proto/common/v1/types_pb';
import {
  AuthReqSchema,
  AuthRespSchema,
  ClientAckSchema,
  Command,
  ErrorPayloadSchema,
  KickNotifySchema,
  PingPayloadSchema,
  PongPayloadSchema,
  PushMsgSchema,
  ReadReceiptNotifySchema,
  RecallNotifySchema,
  SendMsgAckSchema,
  SendMsgReqSchema,
  SyncNotifySchema,
  SystemNotifySchema,
  type Frame,
} from '@/gen/proto/gateway/v1/frame_pb';

/**
 * 协议帧编解码适配器插槽：默认使用基于 @bufbuild/protobuf 的 ProtobufFrameCodec。
 */
export interface FrameCodec<TFrame = Frame> {
  encode(frame: TFrame): Uint8Array;
  decode(buffer: ArrayBuffer): TFrame;
}

export type ClientLogLevel = 'debug' | 'info' | 'warn' | 'error';

export type ClientLogCategory = 'transport' | 'sync' | 'storage' | 'client' | 'protocol' | 'chaos';

export interface ClientLogEvent {
  readonly id: string;
  readonly timestampMs: number;
  readonly level: ClientLogLevel;
  readonly category: ClientLogCategory;
  readonly message: string;
  readonly meta?: Record<string, unknown>;
}

export interface GapDetectedEvent {
  readonly conversationId: string;
  readonly from: number;
  readonly to: number;
  readonly incomingSeq: number;
  readonly missingRanges: readonly SeqRange[];
}

export interface RttUpdateEvent {
  readonly rttMs: number;
  readonly measuredAtMs: number;
  readonly gatewayId: string;
}

export interface AuthenticatedEvent {
  readonly userId: string;
  readonly gatewayId: string;
  readonly connId: string;
  readonly serverTsMs: number;
}

export interface AuthFailedEvent {
  readonly errorMsg: string;
  readonly gatewayId: string;
}

export interface ImageMediaPayload {
  readonly mediaId: string;
  readonly width: number;
  readonly height: number;
  readonly mimeType: string;
  readonly sizeBytes: number;
}

export interface FileMediaPayload {
  readonly mediaId: string;
  readonly fileName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
}

export interface VoiceMediaPayload {
  readonly mediaId: string;
  readonly durationSec: number;
  readonly sizeBytes: number;
}

export interface ChatMessage {
  readonly localKey: string;
  readonly msgId: string;
  readonly conversationId: string;
  readonly convType: ConversationTypeValue;
  readonly seq: number;
  readonly senderId: string;
  readonly clientMsgId: string;
  readonly msgType: MessageTypeValue;
  readonly text: string;
  readonly image?: ImageMediaPayload;
  readonly file?: FileMediaPayload;
  readonly voice?: VoiceMediaPayload;
  readonly status: StoredMessageStatus;
  readonly recalledBy?: string;
  readonly recalledAtMs?: number;
  readonly createdAtMs: number;
  readonly mentionedUserIds?: readonly string[];
  readonly errorReason?: string;
  readonly errorMessage?: string;
}

export interface MessageRecalledEvent {
  readonly conversationId: string;
  readonly msgId: string;
  readonly seq: number;
  readonly operatorId: string;
  readonly recalledAtMs: number;
}

export interface MessageAckEvent {
  readonly clientMsgId: string;
  readonly conversationId: string;
  readonly msgId: string;
  readonly seq: number;
  readonly serverTsMs: number;
}

export interface MessageFailedEvent {
  readonly clientMsgId: string;
  readonly conversationId: string;
  readonly reason: string;
  readonly code?: number;
}

export interface MessagesSyncedEvent {
  readonly conversationId: string;
  readonly messages: readonly ChatMessage[];
  readonly localSeq: number;
  readonly reason: 'gap' | 'reconnect' | 'manual' | 'open' | 'sync_notify';
}

export interface SyncNotifyEvent {
  readonly conversationId: string;
  readonly maxSeq: number;
  readonly updatedAtMs: number;
}

export interface SystemNotifyEvent {
  readonly eventType: string;
  readonly params: Record<string, unknown>;
  readonly rawParamsJson: string;
  readonly occurredAtMs: number;
}

export interface ConversationsSyncedEvent {
  readonly conversations: readonly ConversationDTO[];
  readonly latestVersion: number;
  readonly profiles: readonly UserProfileDTO[];
}

export interface ReadReceiptEvent {
  readonly conversationId: string;
  readonly readerUserId: string;
  readonly readSeq: number;
  readonly isSelfSync: boolean;
  readonly readAtMs: number;
}

export interface KickedEvent {
  readonly reason: string;
  readonly byDevice: string;
  readonly kickedAtMs: number;
}

export interface IMClientEventMap {
  statusChange: StatusChangeEvent;
  gatewaySwitched: GatewaySwitchedEvent;
  gatewaysUpdated: {
    readonly gateways: readonly GatewayEndpoint[];
    readonly currentGatewayId: string;
  };
  rttUpdate: RttUpdateEvent;
  binaryFrame: { readonly data: ArrayBuffer; readonly receivedAtMs: number };
  gapDetected: GapDetectedEvent;
  authenticated: AuthenticatedEvent;
  authFailed: AuthFailedEvent;
  messageUpserted: { readonly message: ChatMessage; readonly isSelfSync?: boolean };
  messageAck: MessageAckEvent;
  messageFailed: MessageFailedEvent;
  messageRecalled: MessageRecalledEvent;
  messagesSynced: MessagesSyncedEvent;
  conversationsSynced: ConversationsSyncedEvent;
  readReceipt: ReadReceiptEvent;
  syncNotify: SyncNotifyEvent;
  systemNotify: SystemNotifyEvent;
  kicked: KickedEvent;
  dropNextPushChanged: { readonly enabled: boolean };
  log: ClientLogEvent;
}

export type IMClientEventName = keyof IMClientEventMap;
type EventHandler<T> = (payload: T) => void;

export interface SendTextMessageOptions {
  retryClientMsgId?: string;
  conversationId?: string;
  convType?: ConversationTypeValue;
  mentionedUserIds?: readonly string[];
  mentionAll?: boolean;
}

export interface SendMediaMessageOptions {
  retryClientMsgId?: string;
  conversationId?: string;
  convType?: ConversationTypeValue;
}

export interface IMClientConfig {
  readonly endpoints?: readonly GatewayEndpoint[];
  readonly initialGatewayId?: string;
  readonly reconnectPolicy?: Partial<ReconnectPolicy>;
  readonly heartbeatIntervalMs?: number;
  readonly ackTimeoutMs?: number;
  readonly syncNotifyDebounceMs?: number;
  readonly codec?: FrameCodec<Frame>;
  readonly httpClient?: IMHttpClient;
  readonly webSocketFactory?: (url: string) => WebSocket;
}

export interface SessionIdentity {
  readonly userId: string;
  readonly deviceId: string;
  readonly accessToken?: string;
}

export const DEFAULT_GATEWAY_ENDPOINTS: readonly GatewayEndpoint[] = [
  { id: 'gw-1', url: '/ws-gw1', label: 'Gateway 1 (:8881)' },
  { id: 'gw-2', url: '/ws-gw2', label: 'Gateway 2 (:8882)' },
];

const LOCAL_PROXY_WS_MAP: Record<string, string> = {
  'gw-1': '/ws-gw1',
  'gw-2': '/ws-gw2',
};

function isLoopbackWsUrl(rawUrl: string): boolean {
  return /^wss?:\/\/(127\.0\.0\.1|localhost|\[::1\])(?::\d+)?(\/|$)/i.test(rawUrl.trim());
}

/**
 * 将服务端返回的 ws_endpoints 规范化为前端可用端点，保留服务端负载均衡顺序。
 * 对 gw-1 / gw-2 的本地回环地址自动映射到同源代理路径（/ws-gw1、/ws-gw2），兼容 Vite 与 Nginx 反向代理。
 */
export function normalizeGatewayEndpoints(
  dtos?: readonly GatewayEndpointDTO[] | null,
): GatewayEndpoint[] {
  if (!dtos || dtos.length === 0) {
    return [...DEFAULT_GATEWAY_ENDPOINTS];
  }

  const seen = new Set<string>();
  const normalized: GatewayEndpoint[] = [];
  for (const dto of dtos) {
    const id = dto.id?.trim();
    const rawUrl = dto.url?.trim();
    if (!id || !rawUrl || seen.has(id)) {
      continue;
    }
    seen.add(id);

    const proxyPath = LOCAL_PROXY_WS_MAP[id];
    const resolvedUrl =
      proxyPath && (rawUrl === proxyPath || isLoopbackWsUrl(rawUrl)) ? proxyPath : rawUrl;
    const defaultMeta = DEFAULT_GATEWAY_ENDPOINTS.find((ep) => ep.id === id);

    normalized.push({
      id,
      url: resolvedUrl,
      label: defaultMeta?.label ?? `${id} (${resolvedUrl})`,
    });
  }

  return normalized.length > 0 ? normalized : [...DEFAULT_GATEWAY_ENDPOINTS];
}

/**
 * 当仅获取到稳定排序的在线节点列表（如刷新页面恢复会话或兜底默认列表）时，
 * 基于 seed（例如 deviceId）进行确定性散列旋转，让多标签页/多客户端均匀分散接入不同节点。
 */
export function rotateGatewayEndpointsBySeed(
  endpoints: readonly GatewayEndpoint[],
  seed: string,
): GatewayEndpoint[] {
  if (endpoints.length <= 1) {
    return [...endpoints];
  }
  let hash = 2166136261;
  for (let i = 0; i < seed.length; i += 1) {
    hash ^= seed.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  // Murmur3 fmix32 finalizer，保证低位在 2 节点等小模数下分布均匀
  hash ^= hash >>> 16;
  hash = Math.imul(hash, 0x85ebca6b);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0xc2b2ae35);
  hash ^= hash >>> 16;
  const offset = (hash >>> 0) % endpoints.length;
  if (offset === 0) {
    return [...endpoints];
  }
  return [...endpoints.slice(offset), ...endpoints.slice(0, offset)];
}

const DEFAULT_ACK_TIMEOUT_MS = 5_000;
const DEFAULT_SYNC_NOTIFY_DEBOUNCE_MS = 250;

interface PendingSendEntry {
  readonly clientMsgId: string;
  readonly requestId: string;
  readonly conversationId: string;
  readonly targetId: string;
  readonly convType: ConversationTypeValue;
  readonly text: string;
  readonly createdAtMs: number;
  readonly timer: ReturnType<typeof setTimeout>;
}

interface PendingSyncNotifyEntry {
  maxSeq: number;
  updatedAtMs: number;
  signalCount: number;
  timer: ReturnType<typeof setTimeout>;
}

function generateId(prefix: string): string {
  if (typeof globalThis.crypto !== 'undefined' && typeof globalThis.crypto.randomUUID === 'function') {
    return `${prefix}-${globalThis.crypto.randomUUID()}`;
  }
  const rand = Math.random().toString(36).slice(2, 10);
  return `${prefix}-${Date.now().toString(36)}-${rand}`;
}

function mapProtoConvType(convType: ConversationType | number): ConversationTypeValue {
  return convType === ConversationType.GROUP ? 'group' : 'single';
}

function mapProtoMsgType(msgType: MessageType | number): MessageTypeValue {
  switch (msgType) {
    case MessageType.IMAGE:
      return 'image';
    case MessageType.VOICE:
      return 'voice';
    case MessageType.FILE:
      return 'file';
    case MessageType.SYSTEM:
      return 'system';
    default:
      return 'text';
  }
}

function mapProtoStatus(status: MessageStatus | number): StoredMessageStatus {
  return status === MessageStatus.RECALLED ? 'recalled' : 'sent';
}

function extractTextFromProtoMessage(item: MessageItem): string {
  if (item.payload?.body.case === 'text') {
    return item.payload.body.value.content;
  }
  if (item.payload?.body.case === 'image') {
    return '[图片]';
  }
  if (item.payload?.body.case === 'voice') {
    return '[语音]';
  }
  if (item.payload?.body.case === 'file') {
    return `[文件] ${item.payload.body.value.fileName}`;
  }
  if (item.payload?.body.case === 'system') {
    return `[系统通知] ${item.payload.body.value.eventCode}`;
  }
  return '';
}

export function protoMessageToChatMessage(item: MessageItem): ChatMessage {
  const conversationId = item.conversationId;
  const seq = Number(item.seq);
  const clientMsgId = item.clientMsgId?.trim() || `srv:${conversationId}:${seq}`;
  const mentionedUserIds =
    item.payload?.body.case === 'text' && item.payload.body.value.mentionedUserIds.length > 0
      ? item.payload.body.value.mentionedUserIds.map((id) => id.toString())
      : undefined;

  let image: ImageMediaPayload | undefined;
  let file: FileMediaPayload | undefined;
  let voice: VoiceMediaPayload | undefined;

  if (item.payload?.body.case === 'image') {
    const v = item.payload.body.value;
    image = {
      mediaId: v.mediaId,
      width: Number(v.width) || 0,
      height: Number(v.height) || 0,
      mimeType: v.mimeType || 'image/jpeg',
      sizeBytes: Number(v.sizeBytes) || 0,
    };
  } else if (item.payload?.body.case === 'file') {
    const v = item.payload.body.value;
    file = {
      mediaId: v.mediaId,
      fileName: v.fileName || '未命名文件',
      mimeType: v.mimeType || 'application/octet-stream',
      sizeBytes: Number(v.sizeBytes) || 0,
    };
  } else if (item.payload?.body.case === 'voice') {
    const v = item.payload.body.value;
    voice = {
      mediaId: v.mediaId,
      durationSec: Number(v.durationSec) || 0,
      sizeBytes: Number(v.sizeBytes) || 0,
    };
  }

  const recalledBy = item.recalledBy > 0n ? item.recalledBy.toString() : undefined;
  const recalledAtMs = Number(item.recalledAtMs) > 0 ? Number(item.recalledAtMs) : undefined;

  return {
    localKey: clientMsgId,
    msgId: item.msgId.toString(),
    conversationId,
    convType: mapProtoConvType(item.convType),
    seq,
    senderId: item.senderId.toString(),
    clientMsgId,
    msgType: mapProtoMsgType(item.msgType),
    text: extractTextFromProtoMessage(item),
    ...(image ? { image } : {}),
    ...(file ? { file } : {}),
    ...(voice ? { voice } : {}),
    status: mapProtoStatus(item.status),
    ...(recalledBy ? { recalledBy } : {}),
    ...(recalledAtMs ? { recalledAtMs } : {}),
    createdAtMs: Number(item.createdAtMs) || Date.now(),
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
  };
}

export function dtoToChatMessage(dto: MessageDTO): ChatMessage {
  const clientMsgId = dto.client_msg_id?.trim() || `srv:${dto.conversation_id}:${dto.seq}`;
  const msgType = mapProtoMsgType(dto.msg_type);

  const image: ImageMediaPayload | undefined = dto.payload?.image
    ? {
        mediaId: dto.payload.image.media_id,
        width: Number(dto.payload.image.width) || 0,
        height: Number(dto.payload.image.height) || 0,
        mimeType: dto.payload.image.mime_type || 'image/jpeg',
        sizeBytes: Number(dto.payload.image.size_bytes) || 0,
      }
    : undefined;

  const file: FileMediaPayload | undefined = dto.payload?.file
    ? {
        mediaId: dto.payload.file.media_id,
        fileName: dto.payload.file.file_name || '未命名文件',
        mimeType: dto.payload.file.mime_type || 'application/octet-stream',
        sizeBytes: Number(dto.payload.file.size_bytes) || 0,
      }
    : undefined;

  const voice: VoiceMediaPayload | undefined = dto.payload?.voice
    ? {
        mediaId: dto.payload.voice.media_id,
        durationSec: Number(dto.payload.voice.duration_sec) || 0,
        sizeBytes: Number(dto.payload.voice.size_bytes) || 0,
      }
    : undefined;

  const mentionedUserIds =
    dto.payload?.text?.mentioned_user_ids && dto.payload.text.mentioned_user_ids.length > 0
      ? dto.payload.text.mentioned_user_ids.map(String)
      : undefined;

  const text =
    dto.text ||
    dto.payload?.text?.content ||
    (image ? '[图片]' : file ? `[文件] ${file.fileName}` : voice ? '[语音]' : '');

  const recalledBy =
    dto.recalled_by && dto.recalled_by !== '0' ? String(dto.recalled_by) : undefined;
  const recalledAtMs =
    dto.recalled_at_ms && Number(dto.recalled_at_ms) > 0 ? Number(dto.recalled_at_ms) : undefined;

  return {
    localKey: clientMsgId,
    msgId: String(dto.msg_id ?? ''),
    conversationId: dto.conversation_id,
    convType: mapProtoConvType(dto.conv_type),
    seq: Number(dto.seq),
    senderId: String(dto.sender_id ?? ''),
    clientMsgId,
    msgType,
    text,
    ...(image ? { image } : {}),
    ...(file ? { file } : {}),
    ...(voice ? { voice } : {}),
    status: mapProtoStatus(dto.status),
    ...(recalledBy ? { recalledBy } : {}),
    ...(recalledAtMs ? { recalledAtMs } : {}),
    createdAtMs: Number(dto.created_at_ms) || Date.now(),
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
  };
}

export function storedMessageToChatMessage(stored: StoredMessage): ChatMessage {
  let text = '';
  let image: ImageMediaPayload | undefined;
  let file: FileMediaPayload | undefined;
  let voice: VoiceMediaPayload | undefined;
  let mentionedUserIds: string[] | undefined;
  let errorReason: string | undefined;
  try {
    const parsed = JSON.parse(stored.payloadJson) as {
      text?: string;
      content?: string;
      image?: ImageMediaPayload;
      file?: FileMediaPayload;
      voice?: VoiceMediaPayload;
      mentionedUserIds?: string[];
      errorReason?: string;
    };
    text = parsed.text ?? parsed.content ?? '';
    if (parsed.image && typeof parsed.image.mediaId === 'string') {
      image = {
        mediaId: parsed.image.mediaId,
        width: Number(parsed.image.width) || 0,
        height: Number(parsed.image.height) || 0,
        mimeType: parsed.image.mimeType || 'image/jpeg',
        sizeBytes: Number(parsed.image.sizeBytes) || 0,
      };
    }
    if (parsed.file && typeof parsed.file.mediaId === 'string') {
      file = {
        mediaId: parsed.file.mediaId,
        fileName: parsed.file.fileName || '未命名文件',
        mimeType: parsed.file.mimeType || 'application/octet-stream',
        sizeBytes: Number(parsed.file.sizeBytes) || 0,
      };
    }
    if (parsed.voice && typeof parsed.voice.mediaId === 'string') {
      voice = {
        mediaId: parsed.voice.mediaId,
        durationSec: Number(parsed.voice.durationSec) || 0,
        sizeBytes: Number(parsed.voice.sizeBytes) || 0,
      };
    }
    if (Array.isArray(parsed.mentionedUserIds) && parsed.mentionedUserIds.length > 0) {
      mentionedUserIds = parsed.mentionedUserIds.map(String);
    }
    if (typeof parsed.errorReason === 'string' && parsed.errorReason) {
      errorReason = parsed.errorReason;
    }
  } catch {
    text = stored.payloadJson;
  }
  return {
    localKey: stored.localKey,
    msgId: stored.msgId,
    conversationId: stored.conversationId,
    convType: stored.convType,
    seq: stored.seq,
    senderId: stored.senderId,
    clientMsgId: stored.clientMsgId,
    msgType: stored.msgType,
    text,
    ...(image ? { image } : {}),
    ...(file ? { file } : {}),
    ...(voice ? { voice } : {}),
    status: stored.status,
    ...(stored.recalledBy ? { recalledBy: stored.recalledBy } : {}),
    ...(stored.recalledAtMs ? { recalledAtMs: stored.recalledAtMs } : {}),
    createdAtMs: stored.createdAtMs,
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
    ...(errorReason ? { errorReason, errorMessage: errorReason } : {}),
  };
}

export function chatMessageToStoredMessage(msg: ChatMessage): StoredMessage {
  const payloadObj: Record<string, unknown> = { text: msg.text };
  if (msg.image) {
    payloadObj.image = msg.image;
  }
  if (msg.file) {
    payloadObj.file = msg.file;
  }
  if (msg.voice) {
    payloadObj.voice = msg.voice;
  }
  if (msg.mentionedUserIds && msg.mentionedUserIds.length > 0) {
    payloadObj.mentionedUserIds = msg.mentionedUserIds;
  }
  const err = msg.errorReason ?? msg.errorMessage;
  if (err && msg.status === 'failed') {
    payloadObj.errorReason = err;
  }
  return {
    localKey: msg.localKey,
    msgId: msg.msgId,
    conversationId: msg.conversationId,
    convType: msg.convType,
    seq: msg.seq,
    senderId: msg.senderId,
    clientMsgId: msg.clientMsgId,
    msgType: msg.msgType,
    payloadJson: JSON.stringify(payloadObj),
    status: msg.status,
    ...(msg.recalledBy ? { recalledBy: msg.recalledBy } : {}),
    ...(msg.recalledAtMs ? { recalledAtMs: msg.recalledAtMs } : {}),
    createdAtMs: msg.createdAtMs,
  };
}

export class IMClient {
  private readonly transport: WsTransportClient;
  private readonly httpClient: IMHttpClient;
  private readonly gapTracker = new SeqGapTracker();
  private readonly listeners = new Map<IMClientEventName, Set<EventHandler<unknown>>>();
  private readonly unsubscribers: Array<() => void> = [];
  private readonly pendingSends = new Map<string, PendingSendEntry>();
  private readonly pendingByRequestId = new Map<string, string>();
  private readonly pendingSyncNotifies = new Map<string, PendingSyncNotifyEntry>();
  private readonly inflightGapPulls = new Set<string>();
  private readonly knownProfiles = new Map<string, UserProfileDTO>();
  private readonly ackTimeoutMs: number;
  private readonly syncNotifyDebounceMs: number;

  private codec: FrameCodec<Frame>;
  private db: IMDatabase | null = null;
  private session: SessionIdentity | null = null;
  private accessToken: string | null = null;
  private connId: string | null = null;
  private serverGatewayId: string | null = null;
  private rttMs: number | null = null;
  private lastSyncVersion = 0;
  private dropNextPush = false;
  private authRefreshAttempted = false;
  private syncInFlight: Promise<void> | null = null;
  private logSeq = 0;
  private reqSeq = 0;

  constructor(config: IMClientConfig = {}) {
    this.codec = config.codec ?? new ProtobufFrameCodec();
    this.httpClient = config.httpClient ?? new IMHttpClient();
    this.ackTimeoutMs = config.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS;
    this.syncNotifyDebounceMs = config.syncNotifyDebounceMs ?? DEFAULT_SYNC_NOTIFY_DEBOUNCE_MS;
    this.transport = new WsTransportClient({
      endpoints: config.endpoints ?? DEFAULT_GATEWAY_ENDPOINTS,
      initialGatewayId: config.initialGatewayId,
      reconnectPolicy: config.reconnectPolicy,
      heartbeatIntervalMs: config.heartbeatIntervalMs ?? 25_000,
      webSocketFactory: config.webSocketFactory,
    });

    this.bindTransportEvents();
  }

  on<K extends IMClientEventName>(
    event: K,
    handler: EventHandler<IMClientEventMap[K]>,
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

  setFrameCodec(codec: FrameCodec<Frame>): void {
    this.codec = codec;
    this.log('info', 'client', '已挂载 Protobuf 二进制帧编解码器');
  }

  getFrameCodec(): FrameCodec<Frame> {
    return this.codec;
  }

  getHttpClient(): IMHttpClient {
    return this.httpClient;
  }

  setAccessToken(token: string | null): void {
    this.accessToken = token;
  }

  setSessionIdentity(identity: SessionIdentity): void {
    this.session = identity;
    if (identity.accessToken !== undefined) {
      this.accessToken = identity.accessToken;
    }
  }

  /**
   * 初始化按 (userId, deviceId) 隔离的本地 IndexedDB 并水合会话 Seq 水位线。
   */
  async initSession(identity: SessionIdentity, signal?: AbortSignal): Promise<StoredConversation[]> {
    if (signal?.aborted) return [];
    // Keep an in-progress database private until the session is still current after both awaits.
    const db = createIMDatabase(identity.userId, identity.deviceId);
    let conversations: StoredConversation[];
    try {
      await db.open();
      conversations = signal?.aborted ? [] : await db.getAllConversations();
    } catch (error) {
      db.close();
      if (signal?.aborted) return [];
      throw error;
    }
    if (signal?.aborted) {
      db.close();
      return [];
    }

    this.db?.close();
    this.db = db;
    this.setSessionIdentity(identity);
    this.gapTracker.clear();
    this.lastSyncVersion = 0;
    this.clearPendingSends('会话已重置');
    this.clearPendingSyncNotifies();
    for (const conv of conversations) {
      this.gapTracker.hydrateLocalSeq(conv.conversationId, conv.localSeq);
    }

    this.log('info', 'storage', `已初始化隔离本地库 ${db.name}`, {
      userId: identity.userId,
      deviceId: identity.deviceId,
      hydratedConversations: conversations.length,
    });

    return conversations;
  }

  getDatabase(): IMDatabase | null {
    return this.db;
  }

  getSession(): SessionIdentity | null {
    return this.session;
  }

  getGapTracker(): SeqGapTracker {
    return this.gapTracker;
  }

  getStatus(): ConnectionStatus {
    return this.transport.getStatus();
  }

  getCurrentGateway(): GatewayEndpoint {
    return this.transport.getCurrentGateway();
  }

  getServerGatewayId(): string | null {
    return this.serverGatewayId;
  }

  getConnId(): string | null {
    return this.connId;
  }

  getAvailableGateways(): readonly GatewayEndpoint[] {
    return this.transport.getAvailableGateways();
  }

  getRttMs(): number | null {
    return this.rttMs;
  }

  /**
   * DevTools 混沌测试开关：启用后将丢弃下一条下行 PUSH_MSG 帧，用于验证空洞检测与 HTTP 自动补拉。
   */
  setDropNextPush(enabled: boolean): void {
    this.dropNextPush = enabled;
    this.emit('dropNextPushChanged', { enabled });
    this.log(
      enabled ? 'warn' : 'info',
      'chaos',
      enabled
        ? '已开启「丢弃下一条 Push」测试开关：下一条下行 PUSH_MSG 将被丢弃以制造 Seq 空洞'
        : '已关闭「丢弃下一条 Push」测试开关',
    );
  }

  isDropNextPushEnabled(): boolean {
    return this.dropNextPush;
  }

  setGatewayEndpoints(
    endpoints: readonly GatewayEndpoint[],
    preferredGatewayId?: string | null,
  ): GatewayEndpoint {
    const selected = this.transport.setEndpoints(endpoints, preferredGatewayId);
    const available = this.transport.getAvailableGateways();
    this.emit('gatewaysUpdated', {
      gateways: available,
      currentGatewayId: selected.id,
    });
    this.log(
      'info',
      'transport',
      `已更新可用 Gateway 列表 [${available.map((g) => g.id).join(', ')}]，首选节点: ${selected.id}`,
    );
    return selected;
  }

  connect(gatewayId?: string): void {
    this.authRefreshAttempted = false;
    const targetId = gatewayId ?? this.transport.getCurrentGateway().id;
    this.log('info', 'transport', `正在发起 WebSocket 连接 -> ${targetId}`);
    this.transport.connect(gatewayId);
  }

  disconnect(): void {
    this.log('info', 'transport', '主动断开 WebSocket 长连接');
    this.connId = null;
    this.serverGatewayId = null;
    this.clearPendingSends('连接已断开');
    this.clearPendingSyncNotifies();
    this.transport.disconnect();
  }

  switchGateway(gatewayId: string): void {
    this.connId = null;
    this.serverGatewayId = null;
    this.transport.switchGateway(gatewayId);
  }

  switchToOtherGateway(): string {
    const gateways = this.transport.getAvailableGateways();
    const current = this.transport.getCurrentGateway();
    const other = gateways.find((g) => g.id !== current.id) ?? current;
    this.switchGateway(other.id);
    return other.id;
  }

  simulateDropAndReconnect(): void {
    this.log('warn', 'chaos', '触发模拟断连与多节点故障转移重连');
    this.connId = null;
    this.serverGatewayId = null;
    this.transport.simulateDropAndReconnect();
  }

  sendRawFrame(payload: Uint8Array | ArrayBuffer): boolean {
    const ok = this.transport.sendBinary(payload);
    if (!ok) {
      this.log('warn', 'transport', '发送二进制帧失败：当前连接尚未处于 OPEN 状态');
    }
    return ok;
  }

  recordHeartbeatRtt(rttMs: number): void {
    this.rttMs = rttMs;
    this.emit('rttUpdate', {
      rttMs,
      measuredAtMs: Date.now(),
      gatewayId: this.serverGatewayId ?? this.transport.getCurrentGateway().id,
    });
  }

  /**
   * 发送单聊或群聊文本消息：
   * - 单聊：`convType='single'`，`c2c:<min>_<max>`，`targetId=BigInt(peerUserId)`
   * - 群聊：`convType='group'`，`grp:<group_id>`，`targetId=BigInt(groupId)`，支持可选 `mentionedUserIds`
   * - 支持传入 `retryClientMsgId` 复用相同 `client_msg_id` 进行幂等重发。
   */
  async sendTextMessage(
    targetId: string,
    content: string,
    options?: SendTextMessageOptions,
  ): Promise<ChatMessage> {
    const trimmed = content.trim();
    if (!trimmed) {
      throw new Error('Message content cannot be empty');
    }

    const validMentionedIds = Array.from(
      new Set((options?.mentionedUserIds ?? []).filter((id) => /^\d+$/.test(id.trim()))),
    );

    const payload = create(MessagePayloadSchema, {
      body: {
        case: 'text',
        value: create(TextBodySchema, {
          content: trimmed,
          mentionedUserIds: validMentionedIds.map((id) => BigInt(id)),
          mentionAll: Boolean(options?.mentionAll),
        }),
      },
      ext: {},
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'text',
      protoMsgType: MessageType.TEXT,
      text: trimmed,
      payload,
      mentionedUserIds: validMentionedIds.length > 0 ? validMentionedIds : undefined,
      logDetail: validMentionedIds.length > 0 ? ` mentions=${validMentionedIds.join(',')}` : '',
    });
  }

  /**
   * 发送图片消息（MessageType.IMAGE + ImageBodySchema）。
   */
  async sendImageMessage(
    targetId: string,
    image: ImageMediaPayload,
    options?: SendMediaMessageOptions,
  ): Promise<ChatMessage> {
    if (!image.mediaId?.trim()) {
      throw new Error('Image mediaId cannot be empty');
    }

    const normalizedImage: ImageMediaPayload = {
      mediaId: image.mediaId.trim(),
      width: Math.max(0, Math.round(image.width || 0)),
      height: Math.max(0, Math.round(image.height || 0)),
      mimeType: image.mimeType || 'image/jpeg',
      sizeBytes: Math.max(0, Math.round(image.sizeBytes || 0)),
    };

    const payload = create(MessagePayloadSchema, {
      body: {
        case: 'image',
        value: create(ImageBodySchema, {
          mediaId: normalizedImage.mediaId,
          width: normalizedImage.width,
          height: normalizedImage.height,
          mimeType: normalizedImage.mimeType,
          sizeBytes: BigInt(normalizedImage.sizeBytes),
        }),
      },
      ext: {},
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'image',
      protoMsgType: MessageType.IMAGE,
      text: '[图片]',
      payload,
      image: normalizedImage,
      logDetail: ` mediaId=${normalizedImage.mediaId} (${normalizedImage.width}x${normalizedImage.height})`,
    });
  }

  /**
   * 发送文件消息（MessageType.FILE + FileBodySchema）。
   */
  async sendFileMessage(
    targetId: string,
    file: FileMediaPayload,
    options?: SendMediaMessageOptions,
  ): Promise<ChatMessage> {
    if (!file.mediaId?.trim()) {
      throw new Error('File mediaId cannot be empty');
    }

    const normalizedFile: FileMediaPayload = {
      mediaId: file.mediaId.trim(),
      fileName: file.fileName?.trim() || '未命名文件',
      mimeType: file.mimeType || 'application/octet-stream',
      sizeBytes: Math.max(0, Math.round(file.sizeBytes || 0)),
    };

    const payload = create(MessagePayloadSchema, {
      body: {
        case: 'file',
        value: create(FileBodySchema, {
          mediaId: normalizedFile.mediaId,
          fileName: normalizedFile.fileName,
          mimeType: normalizedFile.mimeType,
          sizeBytes: BigInt(normalizedFile.sizeBytes),
        }),
      },
      ext: {},
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'file',
      protoMsgType: MessageType.FILE,
      text: `[文件] ${normalizedFile.fileName}`,
      payload,
      file: normalizedFile,
      logDetail: ` mediaId=${normalizedFile.mediaId} file=${normalizedFile.fileName}`,
    });
  }

  /**
   * 撤回消息（调用 POST /api/v1/messages/{msg_id}/recall，并立即同步更新本地 IndexedDB 与发出 messageRecalled 事件）。
   */
  async recallMessage(
    conversationId: string,
    msgId: string,
    seq: number,
  ): Promise<{ ok: boolean; recalledAtMs: number }> {
    if (!this.session) {
      throw new Error('IMClient session is not initialized');
    }
    const resp = await this.httpClient.recallMessage(msgId);
    const recalledAtMs = Number(resp.recalled_at_ms) || Date.now();
    if (resp.ok) {
      if (this.db) {
        await this.db.markMessageRecalled(
          conversationId,
          msgId,
          seq,
          this.session.userId,
          recalledAtMs,
        );
      }
      this.log(
        'info',
        'client',
        `消息撤回成功 conv=${conversationId} msgId=${msgId} seq=${seq}`,
      );
      this.emit('messageRecalled', {
        conversationId,
        msgId,
        seq,
        operatorId: this.session.userId,
        recalledAtMs,
      });
    }
    return {
      ok: Boolean(resp.ok),
      recalledAtMs,
    };
  }

  /**
   * 更新会话设置（置顶 / 免打扰 / 草稿），并落盘本地 IndexedDB。
   */
  async updateConversationSettings(
    conversationId: string,
    settings: UpdateConversationSettingsRequest,
  ): Promise<ConversationDTO> {
    const resp = await this.httpClient.updateConversationSettings(conversationId, settings);
    const conv = resp.conversation;
    if (this.db) {
      await this.db.updateConversationSettings(conversationId, {
        isPinned: conv?.is_pinned ?? settings.is_pinned,
        isMuted: conv?.is_muted ?? settings.is_muted,
        draft: conv?.draft ?? settings.draft,
      });
    }
    this.log(
      'info',
      'client',
      `会话设置已更新 conv=${conversationId} pinned=${String(conv?.is_pinned ?? settings.is_pinned)} muted=${String(conv?.is_muted ?? settings.is_muted)}`,
    );
    return conv;
  }

  /**
   * 清空会话远端/本地可见历史记录（POST /api/v1/conversations/{conv_id}/clear）。
   */
  async clearConversationHistory(conversationId: string): Promise<number> {
    const resp = await this.httpClient.clearConversationHistory(conversationId);
    const minVisibleSeq = Number(resp.min_visible_seq ?? 0);
    if (this.db) {
      await this.db.clearConversationMessages(conversationId, minVisibleSeq);
    }
    const currentLocalSeq = this.gapTracker.getLocalSeq(conversationId);
    if (minVisibleSeq > currentLocalSeq) {
      this.gapTracker.hydrateLocalSeq(conversationId, minVisibleSeq);
    }
    this.log(
      'info',
      'client',
      `已清空会话历史记录 conv=${conversationId} minVisibleSeq=${minVisibleSeq}`,
    );
    return minVisibleSeq;
  }

  private async dispatchOutgoingMessage(params: {
    targetId: string;
    options?: SendMediaMessageOptions;
    msgType: MessageTypeValue;
    protoMsgType: MessageType;
    text: string;
    payload: MessagePayload;
    image?: ImageMediaPayload;
    file?: FileMediaPayload;
    mentionedUserIds?: readonly string[];
    logDetail?: string;
  }): Promise<ChatMessage> {
    if (!this.session) {
      throw new Error('IMClient session is not initialized');
    }

    const { targetId, options, msgType, protoMsgType, text, payload, image, file, mentionedUserIds } =
      params;

    const convType: ConversationTypeValue =
      options?.convType ??
      (options?.conversationId?.startsWith('grp:') ? 'group' : 'single');

    const normalizedTargetId =
      targetId.trim() ||
      (convType === 'group' && options?.conversationId
        ? (parseGroupConversationId(options.conversationId) ?? '')
        : '');
    if (!/^\d+$/.test(normalizedTargetId)) {
      throw new Error(`Invalid numeric targetId for sendMessage: "${targetId}"`);
    }

    const conversationId =
      options?.conversationId ??
      (convType === 'group'
        ? makeGroupConversationId(normalizedTargetId)
        : makeSingleConversationId(this.session.userId, normalizedTargetId));
    const clientMsgId = options?.retryClientMsgId?.trim() || generateId('cli');
    const createdAtMs = Date.now();

    const optimistic: ChatMessage = {
      localKey: clientMsgId,
      msgId: '',
      conversationId,
      convType,
      seq: 0,
      senderId: this.session.userId,
      clientMsgId,
      msgType,
      text,
      ...(image ? { image } : {}),
      ...(file ? { file } : {}),
      status: 'sending',
      createdAtMs,
      ...(mentionedUserIds && mentionedUserIds.length > 0 ? { mentionedUserIds } : {}),
    };

    if (this.db) {
      const stored = chatMessageToStoredMessage(optimistic);
      await this.db.upsertMessage(stored);
      await this.db.enqueueOutbox({
        clientMsgId,
        conversationId,
        convType,
        targetId: normalizedTargetId,
        msgType,
        payloadJson: stored.payloadJson,
        retryCount: options?.retryClientMsgId ? 1 : 0,
        maxRetries: 3,
        nextRetryAtMs: createdAtMs + this.ackTimeoutMs,
        createdAtMs,
      });
    }

    this.emit('messageUpserted', { message: optimistic });

    const req = create(SendMsgReqSchema, {
      clientMsgId,
      conversationId,
      convType: convType === 'group' ? ConversationType.GROUP : ConversationType.SINGLE,
      targetId: BigInt(normalizedTargetId),
      msgType: protoMsgType,
      payload,
    });

    const requestId = this.nextRequestId('send');
    const frame = buildFrame(Command.SEND_MSG_REQ, requestId, SendMsgReqSchema, req, createdAtMs);
    const encoded = this.codec.encode(frame);

    const existingPending = this.pendingSends.get(clientMsgId);
    if (existingPending) {
      clearTimeout(existingPending.timer);
      this.pendingByRequestId.delete(existingPending.requestId);
      this.pendingSends.delete(clientMsgId);
    }

    const sent = this.transport.sendBinary(encoded);
    if (!sent) {
      const reason = 'WebSocket 未连接，请待重连后点击重试';
      await this.failPendingMessage(clientMsgId, conversationId, reason);
      return { ...optimistic, status: 'failed', errorReason: reason, errorMessage: reason };
    }

    this.log(
      'info',
      'protocol',
      `-> SEND_MSG_REQ type=${msgType} conv=${conversationId} (${convType}) clientMsgId=${clientMsgId}${params.logDetail ?? ''}${options?.retryClientMsgId ? ' (幂等重发)' : ''}`,
    );

    const timer = setTimeout(() => {
      void this.failPendingMessage(
        clientMsgId,
        conversationId,
        `等待服务端 ACK 超时 (${Math.round(this.ackTimeoutMs / 1000)}s)`,
      );
    }, this.ackTimeoutMs);

    this.pendingSends.set(clientMsgId, {
      clientMsgId,
      requestId,
      conversationId,
      targetId: normalizedTargetId,
      convType,
      text,
      createdAtMs,
      timer,
    });
    this.pendingByRequestId.set(requestId, clientMsgId);

    return optimistic;
  }

  /**
   * 标记某会话已读到 readSeq（调用 REST POST /api/v1/conversations/{conv_id}/read）。
   */
  async markRead(
    conversationId: string,
    readSeq: number,
  ): Promise<{ readSeq: number; unreadCount: number } | null> {
    if (!this.session || readSeq <= 0) {
      return null;
    }
    try {
      const resp = await this.httpClient.markRead(conversationId, readSeq, this.session.deviceId);
      if (this.db) {
        await this.db.updateConversationReadSeq(conversationId, resp.read_seq, resp.unread_count);
      }
      this.log(
        'debug',
        'sync',
        `MarkRead 上报成功 conv=${conversationId} readSeq=${resp.read_seq} unread=${resp.unread_count}`,
      );
      return {
        readSeq: resp.read_seq,
        unreadCount: resp.unread_count,
      };
    } catch (err) {
      this.log(
        'warn',
        'sync',
        `MarkRead 上报失败 conv=${conversationId}: ${err instanceof Error ? err.message : String(err)}`,
      );
      return null;
    }
  }

  /**
   * 加载某会话本地历史消息，并在本地滞后于 serverMaxSeq 时触发增量区间补拉。
   */
  async loadConversationMessages(
    conversationId: string,
    serverMaxSeq = 0,
    minVisibleSeq = 0,
  ): Promise<ChatMessage[]> {
    let cached: ChatMessage[] = [];
    if (this.db) {
      const stored = await this.db.getMessagesByConversation(conversationId, 100);
      cached = stored.map(storedMessageToChatMessage);
    }

    const localSeq = this.gapTracker.getLocalSeq(conversationId);
    const startFrom = Math.max(localSeq + 1, minVisibleSeq + 1);
    if (serverMaxSeq >= startFrom) {
      await this.pullMessageRange(conversationId, startFrom, serverMaxSeq, 'open');
      if (this.db) {
        const refreshed = await this.db.getMessagesByConversation(conversationId, 100);
        cached = refreshed.map(storedMessageToChatMessage);
      }
    }

    return cached;
  }

  /**
   * Two-Phase Sync：
   * Phase 1: SyncConversations 拉取增量/全量会话列表并批量补齐对方用户资料；
   * Phase 2: 对所有 max_seq > localSeq 的会话自动调用 SyncMessages 补齐离线消息。
   */
  async syncAll(reason: 'reconnect' | 'manual' = 'reconnect'): Promise<void> {
    if (!this.session) {
      return;
    }
    if (this.syncInFlight) {
      return this.syncInFlight;
    }

    this.syncInFlight = this.runTwoPhaseSync(reason).finally(() => {
      this.syncInFlight = null;
    });
    return this.syncInFlight;
  }

  /**
   * 区间补拉指定会话的 [fromSeq, toSeq] 缺失消息，落库并推进 SeqGapTracker。
   */
  async pullMessageRange(
    conversationId: string,
    fromSeq: number,
    toSeq: number,
    reason: 'gap' | 'reconnect' | 'manual' | 'open' | 'sync_notify',
  ): Promise<ChatMessage[]> {
    if (fromSeq < 1) {
      return [];
    }
    const pullKey = `${conversationId}:${fromSeq}:${toSeq}`;
    if (this.inflightGapPulls.has(pullKey)) {
      return [];
    }

    this.inflightGapPulls.add(pullKey);
    const collected: ChatMessage[] = [];

    try {
      this.log(
        'info',
        'sync',
        reason === 'sync_notify'
          ? `[READ-FANOUT SyncNotify -> Pull] 发起批量拉取 conv=${conversationId} range=[${fromSeq}..${toSeq || 'latest'}]`
          : `开始 HTTP 区间补拉 (${reason}) conv=${conversationId} range=[${fromSeq}..${toSeq || 'latest'}]`,
      );

      let cursor = fromSeq;
      let pages = 0;
      const maxPages = 10;

      while (pages < maxPages) {
        pages += 1;
        const resp = await this.httpClient.syncMessages(conversationId, cursor, toSeq, 50);
        const batch = (resp.messages ?? []).map(dtoToChatMessage);
        if (batch.length === 0) {
          break;
        }
        collected.push(...batch);
        const maxInBatch = batch.reduce((acc, m) => Math.max(acc, m.seq), 0);
        if (!resp.has_more || (toSeq > 0 && maxInBatch >= toSeq) || maxInBatch < cursor) {
          break;
        }
        cursor = maxInBatch + 1;
      }

      if (collected.length > 0) {
        collected.sort((a, b) => a.seq - b.seq);
        if (this.db) {
          await this.db.upsertMessages(collected.map(chatMessageToStoredMessage));
        }

        const seqs = collected.map((m) => m.seq).filter((s) => s >= 1);
        const syncRes = this.gapTracker.applySyncedSeqs(conversationId, seqs);

        if (this.db && syncRes.localSeq > 0) {
          await this.db.advanceConversationLocalSeq(conversationId, syncRes.localSeq);
        }

        if (syncRes.localSeq > syncRes.previousLocalSeq) {
          this.sendClientAck(conversationId, syncRes.localSeq);
        }

        this.log(
          'info',
          'sync',
          reason === 'sync_notify'
            ? `[READ-FANOUT SyncNotify -> Pull] 拉取完成 conv=${conversationId}，写入 ${collected.length} 条，localSeq: ${syncRes.previousLocalSeq} -> ${syncRes.localSeq}`
            : `区间补拉完成 (${reason}) conv=${conversationId}，补齐 ${collected.length} 条，localSeq: ${syncRes.previousLocalSeq} -> ${syncRes.localSeq}`,
        );

        this.emit('messagesSynced', {
          conversationId,
          messages: collected,
          localSeq: syncRes.localSeq,
          reason,
        });
      }
    } catch (err) {
      this.log(
        'error',
        'sync',
        `区间补拉失败 conv=${conversationId} [${fromSeq}..${toSeq}]: ${err instanceof Error ? err.message : String(err)}`,
      );
    } finally {
      this.inflightGapPulls.delete(pullKey);
    }

    return collected;
  }

  /**
   * 将到达的消息 seq 送入空洞检测器，并在检测到 GAP 时发射 gapDetected 事件。
   */
  handleIncomingSeq(conversationId: string, incomingSeq: number): TrackerApplyResult {
    const result = this.gapTracker.receive(conversationId, incomingSeq);

    if (result.evaluation.kind === 'CONTIGUOUS') {
      if (this.db) {
        void this.db.advanceConversationLocalSeq(conversationId, result.localSeq);
      }
      this.log(
        'debug',
        'sync',
        `会话 ${conversationId} 连续推进 seq=${incomingSeq} (localSeq=${result.localSeq})`,
      );
    } else if (result.evaluation.kind === 'DUPLICATE') {
      this.log(
        'debug',
        'sync',
        `会话 ${conversationId} 忽略重复 seq=${incomingSeq} (localSeq=${result.localSeq})`,
      );
    } else {
      const { from, to } = result.evaluation;
      this.log(
        'warn',
        'sync',
        `会话 ${conversationId} 检测到 Seq 空洞 [${from}..${to}]，收到 incomingSeq=${incomingSeq}`,
        { conversationId, from, to, incomingSeq },
      );
      this.emit('gapDetected', {
        conversationId,
        from,
        to,
        incomingSeq,
        missingRanges: result.missingRanges,
      });
    }

    return result;
  }

  destroy(): void {
    this.session = null;
    this.accessToken = null;
    this.clearPendingSends('客户端已销毁');
    this.clearPendingSyncNotifies();
    for (const unsub of this.unsubscribers) {
      unsub();
    }
    this.unsubscribers.length = 0;
    this.transport.destroy();
    if (this.db) {
      this.db.close();
      this.db = null;
    }
    this.listeners.clear();
  }

  private async runTwoPhaseSync(reason: 'reconnect' | 'manual'): Promise<void> {
    if (!this.session) {
      return;
    }

    const session = this.session;
    const sinceVer = reason === 'manual' ? 0 : this.lastSyncVersion;
    this.log('info', 'sync', `启动 Two-Phase Sync (${reason}) since_ver=${sinceVer}`);

    try {
      const allConversations: ConversationDTO[] = [];
      let currentVer = sinceVer;
      let latestVersion = this.lastSyncVersion;
      let pages = 0;

      while (pages < 10) {
        pages += 1;
        const resp = await this.httpClient.syncConversations(currentVer, 50);
        if (this.session !== session) return;
        const list = resp.conversations ?? [];
        allConversations.push(...list);
        latestVersion = Math.max(latestVersion, Number(resp.latest_version ?? 0));
        if (!resp.has_more || list.length === 0) {
          break;
        }
        currentVer = latestVersion;
      }

      this.lastSyncVersion = latestVersion;

      // 收集需要批量查询资料的单聊对端用户 ID（群聊的 peer_id 为 group_id，不走用户资料查询）
      const missingPeerIds: string[] = [];
      for (const conv of allConversations) {
        if (conv.conv_type === 2 || conv.conversation_id.startsWith('grp:')) {
          continue;
        }
        const peerId =
          conv.peer_id && conv.peer_id !== '0'
            ? String(conv.peer_id)
            : parseSingleConversationPeerId(conv.conversation_id, this.session.userId);
        if (peerId && !this.knownProfiles.has(peerId)) {
          missingPeerIds.push(peerId);
        }
      }

      let fetchedProfiles: UserProfileDTO[] = [];
      if (missingPeerIds.length > 0) {
        try {
          const batchResp = await this.httpClient.batchGetUsers(missingPeerIds);
          if (this.session !== session) return;
          fetchedProfiles = batchResp.profiles ?? [];
          for (const p of fetchedProfiles) {
            this.knownProfiles.set(p.user_id, p);
          }
        } catch (err) {
          this.log(
            'warn',
            'sync',
            `批量拉取用户资料失败: ${err instanceof Error ? err.message : String(err)}`,
          );
        }
      }

      if (this.session !== session) return;
      // 落盘会话元数据
      if (this.db && allConversations.length > 0) {
        const storedList: StoredConversation[] = allConversations.map((conv) => {
          const isGroup = conv.conv_type === 2 || conv.conversation_id.startsWith('grp:');
          const peerId = isGroup
            ? (conv.peer_id && conv.peer_id !== '0'
                ? String(conv.peer_id)
                : (parseGroupConversationId(conv.conversation_id) ?? ''))
            : (conv.peer_id && conv.peer_id !== '0'
                ? String(conv.peer_id)
                : (parseSingleConversationPeerId(conv.conversation_id, this.session!.userId) ?? ''));
          const profile = isGroup ? undefined : this.knownProfiles.get(peerId);
          return {
            conversationId: conv.conversation_id,
            convType: isGroup ? 'group' : 'single',
            targetId: peerId,
            title: isGroup
              ? ''
              : (profile?.nickname || profile?.username || (peerId ? `用户 ${peerId}` : conv.conversation_id)),
            avatarUrl: profile?.avatar || '',
            fanoutMode: conv.fanout_mode === 2 ? 'read' : 'write',
            localSeq: this.gapTracker.getLocalSeq(conv.conversation_id),
            serverMaxSeq: Number(conv.max_seq ?? 0),
            minVisibleSeq: Number(conv.min_visible_seq ?? 0),
            readSeq: Number(conv.read_seq ?? 0),
            unreadCount: Number(conv.unread_count ?? 0),
            isPinned: Boolean(conv.is_pinned),
            isMuted: Boolean(conv.is_muted),
            draft: conv.draft ?? '',
            lastMessagePreview: conv.last_msg_preview ?? '',
            lastMessageAtMs: Number(conv.last_msg_at_ms ?? 0),
            updatedAtMs: Date.now(),
          };
        });
        await this.db.upsertConversations(storedList);
        if (this.session !== session) return;
      }

      this.emit('conversationsSynced', {
        conversations: allConversations,
        latestVersion,
        profiles: fetchedProfiles,
      });

      this.log(
        'info',
        'sync',
        `Phase 1 完成：同步 ${allConversations.length} 个会话 (latest_ver=${latestVersion})`,
      );

      // Phase 2: 对比 localSeq 与 server max_seq，自动补拉缺失消息（跳过已清空的 min_visible_seq 之前消息）
      for (const conv of allConversations) {
        const localSeq = this.gapTracker.getLocalSeq(conv.conversation_id);
        const minVisibleSeq = Number(conv.min_visible_seq ?? 0);
        const maxSeq = Number(conv.max_seq ?? 0);
        const fromSeq = Math.max(localSeq + 1, minVisibleSeq + 1);
        if (maxSeq >= fromSeq) {
          await this.pullMessageRange(conv.conversation_id, fromSeq, maxSeq, reason);
          if (this.session !== session) return;
        }
      }
    } catch (err) {
      this.log(
        'error',
        'sync',
        `Two-Phase Sync 失败: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  private bindTransportEvents(): void {
    this.unsubscribers.push(
      this.transport.on('statusChange', (event) => {
        this.emit('statusChange', event);
        this.log(
          'info',
          'transport',
          `连接状态变更: ${event.prevStatus} -> ${event.status} (${event.gatewayId})`,
          { attempt: event.attempt },
        );
      }),
      this.transport.on('gatewaySwitched', (event) => {
        this.emit('gatewaySwitched', event);
        this.log(
          'info',
          'transport',
          `Gateway 切换: ${event.fromGatewayId} -> ${event.toGatewayId} (${event.reason})`,
          { url: event.url },
        );
      }),
      this.transport.on('open', (event) => {
        this.log('info', 'transport', `WebSocket 已建立连接 (${event.gatewayId})，发起 AUTH_REQ 握手`);
        this.sendAuthReq();
      }),
      this.transport.on('heartbeatTick', () => {
        this.sendPing();
      }),
      this.transport.on('binaryMessage', (event) => {
        this.emit('binaryFrame', event);
        this.handleBinaryFrame(event.data);
      }),
      this.transport.on('reconnectScheduled', (event) => {
        this.log(
          'warn',
          'transport',
          `计划第 ${event.attempt} 次重连 -> ${event.gatewayId}，退避 ${event.delayMs}ms`,
        );
      }),
      this.transport.on('error', (event) => {
        this.log('error', 'transport', event.error.message, { gatewayId: event.gatewayId });
      }),
    );
  }

  private sendAuthReq(): void {
    if (!this.session || !this.accessToken) {
      this.log('error', 'protocol', '无法发送 AUTH_REQ：缺少 accessToken 或 session');
      return;
    }

    const payload = create(AuthReqSchema, {
      accessToken: this.accessToken,
      deviceId: this.session.deviceId,
      platform: Platform.WEB,
    });
    const frame = buildFrame(Command.AUTH_REQ, this.nextRequestId('auth'), AuthReqSchema, payload);
    const bytes = this.codec.encode(frame);
    this.transport.sendBinary(bytes);
    this.log('debug', 'protocol', `-> AUTH_REQ device=${this.session.deviceId}`);
  }

  private sendPing(): void {
    const now = Date.now();
    const payload = create(PingPayloadSchema, {
      clientTsMs: BigInt(now),
    });
    const frame = buildFrame(Command.PING, this.nextRequestId('ping'), PingPayloadSchema, payload, now);
    const bytes = this.codec.encode(frame);
    this.transport.sendBinary(bytes);
  }

  private sendClientAck(conversationId: string, seq: number): void {
    if (seq <= 0 || this.transport.getStatus() !== 'connected') {
      return;
    }
    const payload = create(ClientAckSchema, {
      conversationId,
      seq: BigInt(seq),
    });
    const frame = buildFrame(Command.CLIENT_ACK, this.nextRequestId('ack'), ClientAckSchema, payload);
    this.transport.sendBinary(this.codec.encode(frame));
    this.log('debug', 'protocol', `-> CLIENT_ACK conv=${conversationId} seq=${seq}`);
  }

  private handleBinaryFrame(buffer: ArrayBuffer): void {
    let frame: Frame;
    try {
      frame = this.codec.decode(buffer);
    } catch (err) {
      this.log(
        'error',
        'protocol',
        `解码 Protobuf Frame 失败: ${err instanceof Error ? err.message : String(err)}`,
      );
      return;
    }

    switch (frame.command) {
      case Command.AUTH_RESP:
        void this.handleAuthResp(frame);
        break;
      case Command.PONG:
        this.handlePong(frame);
        break;
      case Command.SEND_MSG_ACK:
        void this.handleSendMsgAck(frame);
        break;
      case Command.PUSH_MSG:
        void this.handlePushMsg(frame);
        break;
      case Command.SYNC_NOTIFY:
        this.handleSyncNotify(frame);
        break;
      case Command.READ_RECEIPT_NOTIFY:
        void this.handleReadReceiptNotify(frame);
        break;
      case Command.RECALL_NOTIFY:
        void this.handleRecallNotify(frame);
        break;
      case Command.SYSTEM_NOTIFY:
        this.handleSystemNotify(frame);
        break;
      case Command.KICK_NOTIFY:
        this.handleKickNotify(frame);
        break;
      case Command.ERROR:
        void this.handleErrorFrame(frame);
        break;
      default:
        this.log('debug', 'protocol', `收到未处理指令 command=${frame.command}`);
    }
  }

  private async handleAuthResp(frame: Frame): Promise<void> {
    const resp = decodeFramePayload(frame, AuthRespSchema);
    const currentGw = this.transport.getCurrentGateway().id;

    if (!resp.success) {
      const errorMsg = resp.errorMsg || 'WebSocket 鉴权失败';
      this.log('error', 'protocol', `<- AUTH_RESP 失败: ${errorMsg}`);

      // 若 token 过期导致握手失败，尝试自动刷新一次 token 后重发 AUTH_REQ
      if (!this.authRefreshAttempted) {
        this.authRefreshAttempted = true;
        const refreshed = await this.httpClient.tryRefreshAccessToken();
        if (refreshed) {
          this.accessToken = refreshed;
          this.log('info', 'protocol', '已自动续签 AccessToken，重新发起 AUTH_REQ');
          this.sendAuthReq();
          return;
        }
      }

      this.emit('authFailed', { errorMsg, gatewayId: currentGw });
      this.transport.disconnect('auth-failed');
      return;
    }

    this.authRefreshAttempted = false;
    this.connId = resp.connId;
    this.serverGatewayId = resp.gatewayId || currentGw;
    this.transport.markAuthenticated();

    this.log(
      'info',
      'protocol',
      `<- AUTH_RESP 成功 gateway=${this.serverGatewayId} conn_id=${resp.connId} user_id=${resp.userId.toString()}`,
    );

    this.emit('authenticated', {
      userId: resp.userId.toString(),
      gatewayId: this.serverGatewayId,
      connId: resp.connId,
      serverTsMs: Number(resp.serverTsMs),
    });

    // 建连后立刻测量一次 RTT，并触发 Two-Phase Sync
    this.sendPing();
    void this.syncAll('reconnect');
  }

  private handlePong(frame: Frame): void {
    const pong = decodeFramePayload(frame, PongPayloadSchema);
    const clientTsMs = Number(pong.clientTsMs);
    const rttMs = Math.max(0, Date.now() - clientTsMs);
    this.recordHeartbeatRtt(rttMs);
    this.log('debug', 'protocol', `<- PONG rtt=${rttMs}ms`);
  }

  private async handleSendMsgAck(frame: Frame): Promise<void> {
    const ack = decodeFramePayload(frame, SendMsgAckSchema);
    const clientMsgId = ack.clientMsgId;
    const conversationId = ack.conversationId;
    const msgId = ack.msgId.toString();
    const seq = Number(ack.seq);
    const serverTsMs = Number(ack.serverTsMs) || Date.now();

    const pending = this.pendingSends.get(clientMsgId);
    if (pending) {
      clearTimeout(pending.timer);
      this.pendingSends.delete(clientMsgId);
      this.pendingByRequestId.delete(pending.requestId);
    }

    this.log(
      'info',
      'protocol',
      `<- SEND_MSG_ACK conv=${conversationId} seq=${seq} msgId=${msgId} clientMsgId=${clientMsgId}`,
    );

    if (this.db) {
      await this.db.removeOutbox(clientMsgId);
      const existing = await this.db.messages.get(clientMsgId);
      if (existing) {
        await this.db.upsertMessage({
          ...existing,
          msgId,
          seq,
          status: 'sent',
          createdAtMs: serverTsMs,
        });
      }
    }

    this.emit('messageAck', {
      clientMsgId,
      conversationId,
      msgId,
      seq,
      serverTsMs,
    });

    if (seq >= 1) {
      const seqRes = this.handleIncomingSeq(conversationId, seq);
      if (seqRes.evaluation.kind === 'GAP') {
        const { from, to } = seqRes.evaluation;
        void this.pullMessageRange(conversationId, from, to, 'gap');
      }
    }
  }

  private async handlePushMsg(frame: Frame): Promise<void> {
    const push = decodeFramePayload(frame, PushMsgSchema);
    const item = push.message;
    if (!item) {
      return;
    }

    const msg = protoMessageToChatMessage(item);

    // DevTools 混沌测试：主动丢弃下一条下行 PUSH_MSG 包，制造真实空洞！
    if (this.dropNextPush) {
      this.dropNextPush = false;
      this.emit('dropNextPushChanged', { enabled: false });
      this.log(
        'warn',
        'chaos',
        `[模拟丢包] 已丢弃 PUSH_MSG conv=${msg.conversationId} seq=${msg.seq} msgId=${msg.msgId}，下一条消息将触发空洞补拉！`,
      );
      return;
    }

    this.log(
      'info',
      'protocol',
      `<- PUSH_MSG conv=${msg.conversationId} seq=${msg.seq} sender=${msg.senderId}${push.isSelfSync ? ' (self-sync)' : ''}`,
    );

    if (msg.seq < 1) {
      return;
    }

    const result = this.handleIncomingSeq(msg.conversationId, msg.seq);

    if (result.evaluation.kind === 'DUPLICATE') {
      this.log(
        'info',
        'sync',
        `PUSH_MSG 幂等去重忽略 conv=${msg.conversationId} seq=${msg.seq} (localSeq=${result.localSeq})`,
      );
      return;
    }

    if (this.db) {
      await this.db.upsertMessage(chatMessageToStoredMessage(msg));
    }

    this.emit('messageUpserted', {
      message: msg,
      isSelfSync: push.isSelfSync,
    });

    if (result.evaluation.kind === 'CONTIGUOUS') {
      this.sendClientAck(msg.conversationId, result.localSeq);
    } else if (result.evaluation.kind === 'GAP') {
      const { from, to } = result.evaluation;
      void this.pullMessageRange(msg.conversationId, from, to, 'gap');
    }
  }

  /**
   * 大群读扩散轻信号 SYNC_NOTIFY：
   * 对同一 conversationId 执行 250ms debounce 节流合并，防刷屏惊群，到期后批量拉取 [localSeq + 1 .. maxSeq]。
   */
  private handleSyncNotify(frame: Frame): void {
    const notify = decodeFramePayload(frame, SyncNotifySchema);
    const convId = notify.conversationId;
    const maxSeq = Number(notify.maxSeq);
    const updatedAtMs = Number(notify.updatedAtMs) || Date.now();
    if (!convId || maxSeq <= 0) {
      return;
    }

    this.emit('syncNotify', {
      conversationId: convId,
      maxSeq,
      updatedAtMs,
    });

    const localSeq = this.gapTracker.getLocalSeq(convId);
    const existing = this.pendingSyncNotifies.get(convId);
    if (existing) {
      clearTimeout(existing.timer);
    }

    const mergedMaxSeq = existing ? Math.max(existing.maxSeq, maxSeq) : maxSeq;
    const signalCount = existing ? existing.signalCount + 1 : 1;

    this.log(
      'info',
      'protocol',
      `<- SYNC_NOTIFY conv=${convId} maxSeq=${maxSeq} (localSeq=${localSeq}, 节流窗口合并#${signalCount} -> targetMaxSeq=${mergedMaxSeq})`,
    );

    const timer = setTimeout(() => {
      const entry = this.pendingSyncNotifies.get(convId);
      this.pendingSyncNotifies.delete(convId);
      if (!entry) {
        return;
      }
      const currentLocalSeq = this.gapTracker.getLocalSeq(convId);
      if (entry.maxSeq > currentLocalSeq) {
        this.log(
          'info',
          'sync',
          `[READ-FANOUT SyncNotify -> Pull] conv=${convId} 合并 ${entry.signalCount} 次信号 (${this.syncNotifyDebounceMs}ms debounce)，拉取 [${currentLocalSeq + 1}..${entry.maxSeq}]`,
        );
        void this.pullMessageRange(convId, currentLocalSeq + 1, entry.maxSeq, 'sync_notify');
      } else {
        this.log(
          'debug',
          'sync',
          `[READ-FANOUT SyncNotify -> Pull] conv=${convId} 本地已同步至 localSeq=${currentLocalSeq} >= maxSeq=${entry.maxSeq}，跳过拉取`,
        );
      }
    }, this.syncNotifyDebounceMs);

    this.pendingSyncNotifies.set(convId, {
      maxSeq: mergedMaxSeq,
      updatedAtMs,
      signalCount,
      timer,
    });
  }

  private handleSystemNotify(frame: Frame): void {
    const notify = decodeFramePayload(frame, SystemNotifySchema);
    const eventType = notify.eventType || 'UNKNOWN';
    let rawParamsJson = '';
    let params: Record<string, unknown> = {};

    if (notify.paramsJson && notify.paramsJson.byteLength > 0) {
      try {
        rawParamsJson = new TextDecoder().decode(notify.paramsJson);
        const parsed: unknown = JSON.parse(rawParamsJson);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          params = parsed as Record<string, unknown>;
        }
      } catch {
        // 保留原始文本，避免异常 JSON 中断通知分发
      }
    }

    const event: SystemNotifyEvent = {
      eventType,
      params,
      rawParamsJson,
      occurredAtMs: Number(notify.occurredAtMs) || Date.now(),
    };

    this.log(
      'info',
      'protocol',
      `<- SYSTEM_NOTIFY event=${event.eventType}${rawParamsJson ? ` params=${rawParamsJson}` : ''}`,
    );

    this.emit('systemNotify', event);
  }

  private async handleReadReceiptNotify(frame: Frame): Promise<void> {
    const notify = decodeFramePayload(frame, ReadReceiptNotifySchema);
    const event: ReadReceiptEvent = {
      conversationId: notify.conversationId,
      readerUserId: notify.readerUserId.toString(),
      readSeq: Number(notify.readSeq),
      isSelfSync: notify.isSelfSync,
      readAtMs: Number(notify.readAtMs) || Date.now(),
    };

    this.log(
      'info',
      'protocol',
      `<- READ_RECEIPT_NOTIFY conv=${event.conversationId} readSeq=${event.readSeq} isSelfSync=${event.isSelfSync}`,
    );

    if (this.db) {
      if (event.isSelfSync || event.readerUserId === this.session?.userId) {
        await this.db.updateConversationReadSeq(event.conversationId, event.readSeq, 0);
      } else {
        await this.db.updateConversationPeerReadSeq(event.conversationId, event.readSeq);
      }
    }

    this.emit('readReceipt', event);
  }

  private async handleRecallNotify(frame: Frame): Promise<void> {
    const notify = decodeFramePayload(frame, RecallNotifySchema);
    const event: MessageRecalledEvent = {
      conversationId: notify.conversationId,
      msgId: notify.msgId.toString(),
      seq: Number(notify.seq),
      operatorId: notify.operatorId.toString(),
      recalledAtMs: Number(notify.recalledAtMs) || Date.now(),
    };

    this.log(
      'info',
      'protocol',
      `<- RECALL_NOTIFY conv=${event.conversationId} seq=${event.seq} msgId=${event.msgId} operator=${event.operatorId}`,
    );

    if (this.db) {
      await this.db.markMessageRecalled(
        event.conversationId,
        event.msgId,
        event.seq,
        event.operatorId,
        event.recalledAtMs,
      );
    }

    this.emit('messageRecalled', event);
  }

  private handleKickNotify(frame: Frame): void {
    const notify = decodeFramePayload(frame, KickNotifySchema);
    const event: KickedEvent = {
      reason: notify.reason || '账号在其他设备登录',
      byDevice: notify.byDevice || 'unknown',
      kickedAtMs: Number(notify.kickedAtMs) || Date.now(),
    };

    this.log(
      'error',
      'protocol',
      `<- KICK_NOTIFY: ${event.reason} (by_device=${event.byDevice})`,
    );

    this.connId = null;
    this.transport.markKicked(event.reason);
    this.emit('kicked', event);
  }

  private async handleErrorFrame(frame: Frame): Promise<void> {
    const payload = decodeFramePayload(frame, ErrorPayloadSchema);
    this.log(
      'error',
      'protocol',
      `<- ERROR code=${payload.code} message=${payload.message} reqId=${frame.requestId}`,
    );

    let clientMsgId = frame.requestId ? this.pendingByRequestId.get(frame.requestId) : undefined;
    if (!clientMsgId && frame.requestId && this.pendingSends.has(frame.requestId)) {
      clientMsgId = frame.requestId;
    }
    if (!clientMsgId && !frame.requestId && this.pendingSends.size === 1) {
      clientMsgId = this.pendingSends.keys().next().value;
    }

    if (clientMsgId) {
      const pending = this.pendingSends.get(clientMsgId);
      if (pending) {
        await this.failPendingMessage(
          clientMsgId,
          pending.conversationId,
          payload.message || `服务端拒绝 (code=${payload.code})`,
          payload.code,
        );
      }
    }
  }

  private async failPendingMessage(
    clientMsgId: string,
    conversationId: string,
    reason: string,
    code?: number,
  ): Promise<void> {
    const pending = this.pendingSends.get(clientMsgId);
    if (pending) {
      clearTimeout(pending.timer);
      this.pendingSends.delete(clientMsgId);
      this.pendingByRequestId.delete(pending.requestId);
    }

    if (this.db) {
      if (code !== undefined && code >= 400 && code < 500) {
        await this.db.removeOutbox(clientMsgId);
      }
      const existing = await this.db.messages.get(clientMsgId);
      if (existing && existing.status === 'sending') {
        let nextPayloadJson = existing.payloadJson;
        try {
          const parsed = JSON.parse(existing.payloadJson) as Record<string, unknown>;
          parsed.errorReason = reason;
          nextPayloadJson = JSON.stringify(parsed);
        } catch {
          nextPayloadJson = JSON.stringify({ text: existing.payloadJson, errorReason: reason });
        }
        await this.db.upsertMessage({
          ...existing,
          payloadJson: nextPayloadJson,
          status: 'failed',
        });
      }
    }

    this.log(
      'warn',
      'protocol',
      `消息发送失败 clientMsgId=${clientMsgId}${code !== undefined ? ` code=${code}` : ''}: ${reason}`,
    );
    this.emit('messageFailed', {
      clientMsgId,
      conversationId,
      reason,
      ...(code !== undefined ? { code } : {}),
    });
  }

  private clearPendingSyncNotifies(): void {
    for (const entry of this.pendingSyncNotifies.values()) {
      clearTimeout(entry.timer);
    }
    this.pendingSyncNotifies.clear();
  }

  private clearPendingSends(reason: string): void {
    for (const entry of this.pendingSends.values()) {
      clearTimeout(entry.timer);
      this.emit('messageFailed', {
        clientMsgId: entry.clientMsgId,
        conversationId: entry.conversationId,
        reason,
      });
    }
    this.pendingSends.clear();
    this.pendingByRequestId.clear();
  }

  private nextRequestId(prefix: string): string {
    this.reqSeq += 1;
    return `${prefix}-${Date.now().toString(36)}-${this.reqSeq}`;
  }

  private log(
    level: ClientLogLevel,
    category: ClientLogCategory,
    message: string,
    meta?: Record<string, unknown>,
  ): void {
    this.logSeq += 1;
    this.emit('log', {
      id: `log-${Date.now()}-${this.logSeq}`,
      timestampMs: Date.now(),
      level,
      category,
      message,
      meta,
    });
  }

  private emit<K extends IMClientEventName>(event: K, payload: IMClientEventMap[K]): void {
    const bucket = this.listeners.get(event);
    if (!bucket || bucket.size === 0) {
      return;
    }
    for (const handler of bucket) {
      handler(payload);
    }
  }
}
