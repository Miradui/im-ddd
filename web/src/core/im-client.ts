import { create, toBinary } from '@bufbuild/protobuf';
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
  type PendingOutboxItem,
  type StoredConversation,
  type StoredMessage,
  type StoredMessageStatus,
} from '@/core/storage/db';
import { SeqGapTracker, type SeqRange, type TrackerApplyResult } from '@/core/sync/gap-detector';
import { SendQueue } from '@/core/sync/send-queue';
import { RECALLED_PREVIEW, recallOf, redactMessage, sanitizeMessage } from '@/core/sync/recall';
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
  readonly mentionAll?: boolean;
  readonly ext?: Readonly<Record<string, string>>;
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
  readonly hidden?: boolean;
  readonly recall?: MessageRecalledEvent;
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
  historyCleared: { conversationId: string; floor: number; pendingIds: ReadonlySet<string> };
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
  ext?: Record<string, string>;
}

export interface SendMediaMessageOptions {
  retryClientMsgId?: string;
  conversationId?: string;
  convType?: ConversationTypeValue;
  ext?: Record<string, string>;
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
  const rawExt = item.payload?.ext;
  const ext = rawExt && Object.keys(rawExt).length > 0 ? { ...rawExt } : undefined;
  const mentionAll = item.payload?.body.case === 'text' && item.payload.body.value.mentionAll;

  return sanitizeMessage({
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
    ...(mentionAll ? { mentionAll: true } : {}),
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
    ...(ext ? { ext } : {}),
  });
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
  const rawExt = dto.payload?.ext;
  const ext = rawExt && Object.keys(rawExt).length > 0 ? { ...rawExt } : undefined;
  const mentionAll = dto.payload?.text?.mention_all === true;

  return sanitizeMessage({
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
    ...(mentionAll ? { mentionAll: true } : {}),
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
    ...(ext ? { ext } : {}),
  });
}

export function storedMessageToChatMessage(stored: StoredMessage): ChatMessage {
  let text = '';
  let image: ImageMediaPayload | undefined;
  let file: FileMediaPayload | undefined;
  let voice: VoiceMediaPayload | undefined;
  let mentionedUserIds: string[] | undefined;
  let mentionAll = false;
  let ext: Record<string, string> | undefined;
  let errorReason: string | undefined;
  try {
    const parsed = JSON.parse(stored.payloadJson) as {
      text?: string;
      content?: string;
      image?: ImageMediaPayload;
      file?: FileMediaPayload;
      voice?: VoiceMediaPayload;
      mentionedUserIds?: string[];
      mentionAll?: boolean;
      ext?: Record<string, string>;
      errorReason?: string;
    };
    text = parsed.text ?? parsed.content ?? '';
    mentionAll = parsed.mentionAll === true;
    if (parsed.ext && typeof parsed.ext === 'object' && Object.keys(parsed.ext).length > 0) {
      ext = { ...parsed.ext };
    }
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
  return sanitizeMessage({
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
    ...(mentionAll ? { mentionAll } : {}),
    ...(mentionedUserIds ? { mentionedUserIds } : {}),
    ...(ext ? { ext } : {}),
    ...(errorReason ? { errorReason, errorMessage: errorReason } : {}),
  });
}

export function chatMessageToStoredMessage(msg: ChatMessage): StoredMessage {
  const payloadObj: Record<string, unknown> = { text: msg.text };
  if (msg.mentionAll) payloadObj.mentionAll = true;
  if (msg.ext && Object.keys(msg.ext).length > 0) payloadObj.ext = msg.ext;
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
    payloadJson: msg.status === 'recalled' ? '{}' : JSON.stringify(payloadObj),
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
  private sendQueue: SendQueue;
  private readonly pendingSyncNotifies = new Map<string, PendingSyncNotifyEntry>();
  private readonly inflightGapPulls = new Map<string, Promise<ChatMessage[]>>();
  private readonly visibilityFloors = new Map<string, number>();
  private readonly recalls = new Map<string, MessageRecalledEvent>();
  private readonly unsavedRecalls = new Set<MessageRecalledEvent>();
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
  private queuedSync: 'manual' | 'reconnect' | null = null;
  private logSeq = 0;
  private reqSeq = 0;

  constructor(config: IMClientConfig = {}) {
    this.codec = config.codec ?? new ProtobufFrameCodec();
    this.httpClient = config.httpClient ?? new IMHttpClient();
    this.ackTimeoutMs = config.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS;
    this.sendQueue = this.createSendQueue();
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
    if (this.session && (identity.userId !== this.session.userId || identity.deviceId !== this.session.deviceId)) {
      this.recalls.clear();
      this.unsavedRecalls.clear();
      this.disconnect();
      this.sendQueue.close();
      this.sendQueue = this.createSendQueue();
      this.db?.close();
      this.db = null;
      this.accessToken = null;
    }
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
    let outbox: PendingOutboxItem[];
    let recalls: MessageRecalledEvent[];
    const buffered = new Map<string, number[]>();
    try {
      await db.open();
      conversations = signal?.aborted ? [] : await db.getAllConversations();
      recalls = signal?.aborted ? [] : await db.getAllRecalls();
      await Promise.all(conversations.filter((conv) => conv.serverMaxSeq > conv.localSeq).map(async (conv) => {
        buffered.set(conv.conversationId, await db.getBufferedSeqs(conv));
      }));
      outbox = signal?.aborted ? [] : await db.restoreOutgoing();
    } catch (error) {
      db.close();
      if (signal?.aborted) return [];
      throw error;
    }
    if (signal?.aborted) {
      db.close();
      return [];
    }

    this.setSessionIdentity(identity);
    this.db?.close();
    this.db = db;
    this.recalls.clear();
    for (const marker of recalls) this.recalls.set(`${marker.conversationId}:${marker.seq}`, marker);
    for (const marker of this.unsavedRecalls) this.recalls.set(`${marker.conversationId}:${marker.seq}`, marker);
    this.sendQueue.close();
    this.sendQueue = this.createSendQueue(db);
    for (const item of outbox) void this.sendQueue.add(item);
    this.sendQueue.setOnline(this.getStatus() === 'connected');
    this.gapTracker.clear();
    this.visibilityFloors.clear();
    this.inflightGapPulls.clear();
    this.syncInFlight = null;
    this.queuedSync = null;
    this.lastSyncVersion = 0;
    this.clearPendingSyncNotifies();
    for (const conv of conversations) {
      this.visibilityFloors.set(conv.conversationId, conv.minVisibleSeq ?? 0);
      this.gapTracker.hydrateLocalSeq(conv.conversationId, Math.max(conv.localSeq, conv.minVisibleSeq ?? 0));
      const seqs = buffered.get(conv.conversationId);
      if (seqs?.length) this.gapTracker.applySyncedSeqs(conv.conversationId, seqs);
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

  isRecalled(conversationId: string, seq: number): boolean {
    return this.recalls.has(`${conversationId}:${seq}`);
  }

  private applyRecall(message: ChatMessage): ChatMessage {
    const marker = this.recalls.get(`${message.conversationId}:${message.seq}`);
    return marker ? redactMessage(message, marker) : message;
  }

  private rememberRecall(event: MessageRecalledEvent): MessageRecalledEvent {
    const key = `${event.conversationId}:${event.seq}`;
    const existing = this.recalls.get(key);
    if (existing) return existing;
    this.recalls.set(key, event);
    this.emit('messageRecalled', event);
    return event;
  }

  private async receiveRecall(event: MessageRecalledEvent): Promise<void> {
    if (!event.conversationId || !event.msgId || event.msgId === '0' ||
        !Number.isSafeInteger(event.seq) || event.seq < 1) return;
    // Hide the body synchronously. Retry a transient abort in a fresh transaction.
    const marker = this.rememberRecall(event);
    const db = this.db;
    if (!db) return;
    this.unsavedRecalls.add(marker);
    try {
      await db.markMessageRecalled(marker);
    } catch {
      if (db !== this.db) return;
      await db.markMessageRecalled(marker);
    }
    if (db === this.db) this.unsavedRecalls.delete(marker);
  }

  private safeSnapshot(conv: ConversationDTO): ConversationDTO {
    return this.isRecalled(conv.conversation_id, conv.max_seq)
      ? { ...conv, last_msg_preview: RECALLED_PREVIEW } : conv;
  }

  private async storeIncoming(batch: ChatMessage[]): Promise<void> {
    const db = this.db;
    const markers = batch.filter((msg) => msg.status === 'recalled')
      .map((msg) => this.rememberRecall(recallOf(msg)));
    if (!db) return;
    try {
      await db.upsertMessages(batch.map(chatMessageToStoredMessage));
    } catch (error) {
      // Keep confirmed recalls even when the page and its progress roll back.
      if (db === this.db) await Promise.allSettled(markers.map((marker) => this.receiveRecall(marker)));
      throw error;
    }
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
    this.sendQueue.setOnline(false);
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

    const ext = options?.ext && Object.keys(options.ext).length > 0 ? { ...options.ext } : {};
    const payload = create(MessagePayloadSchema, {
      body: {
        case: 'text',
        value: create(TextBodySchema, {
          content: trimmed,
          mentionedUserIds: validMentionedIds.map((id) => BigInt(id)),
          mentionAll: Boolean(options?.mentionAll),
        }),
      },
      ext,
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'text',
      protoMsgType: MessageType.TEXT,
      text: trimmed,
      payload,
      mentionedUserIds: validMentionedIds.length > 0 ? validMentionedIds : undefined,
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

    const ext = options?.ext && Object.keys(options.ext).length > 0 ? { ...options.ext } : {};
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
      ext,
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'image',
      protoMsgType: MessageType.IMAGE,
      text: '[图片]',
      payload,
      image: normalizedImage,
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

    const ext = options?.ext && Object.keys(options.ext).length > 0 ? { ...options.ext } : {};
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
      ext,
    });

    return this.dispatchOutgoingMessage({
      targetId,
      options,
      msgType: 'file',
      protoMsgType: MessageType.FILE,
      text: `[文件] ${normalizedFile.fileName}`,
      payload,
      file: normalizedFile,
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
    const session = this.session;
    const resp = await this.httpClient.recallMessage(msgId);
    if (session !== this.session) throw new DOMException('会话已切换', 'AbortError');
    const recalledAtMs = Number(resp.recalled_at_ms) || Date.now();
    if (resp.ok) {
      await this.receiveRecall({ conversationId, msgId, seq, operatorId: session.userId, recalledAtMs });
      this.log(
        'info',
        'client',
        `消息撤回成功 conv=${conversationId} msgId=${msgId} seq=${seq}`,
      );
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
    const queue = this.sendQueue;
    const session = this.session;
    const assertCurrent = () => {
      if (queue !== this.sendQueue || this.session !== session) throw new DOMException('会话已切换', 'AbortError');
    };
    const pendingIds = await queue.unconfirmedIds(conversationId);
    assertCurrent();
    const resp = await this.httpClient.clearConversationHistory(conversationId);
    assertCurrent();
    const minVisibleSeq = Math.max(this.visibilityFloors.get(conversationId) ?? 0, Number(resp.min_visible_seq ?? 0));
    await queue.clearConversation(conversationId, minVisibleSeq, pendingIds);
    assertCurrent();
    const floor = Math.max(this.visibilityFloors.get(conversationId) ?? 0, minVisibleSeq);
    this.visibilityFloors.set(conversationId, floor);
    this.gapTracker.hydrateLocalSeq(conversationId, floor);
    this.emit('historyCleared', { conversationId, floor, pendingIds });
    this.log(
      'info',
      'client',
      `已清空会话历史记录 conv=${conversationId} minVisibleSeq=${floor}`,
    );
    return floor;
  }

  private createSendQueue(db?: IMDatabase): SendQueue {
    return new SendQueue(this.ackTimeoutMs, {
      requestId: () => generateId('send'),
      send: (item, requestId) => {
        if (this.getStatus() !== 'connected' || !item.request) return false;
        const frame = buildFrame(Command.SEND_MSG_REQ, requestId);
        frame.payload = item.request;
        const sent = this.transport.sendBinary(this.codec.encode(frame));
        if (sent) this.log('info', 'protocol',
          `-> SEND_MSG_REQ type=${item.msgType} conv=${item.conversationId} clientMsgId=${item.clientMsgId} retry=${item.retryCount}`);
        return sent;
      },
      failed: ({ conversationId, clientMsgId }, reason, code) => {
        this.log('warn', 'protocol', `消息发送失败 clientMsgId=${clientMsgId}: ${reason}`);
        this.emit('messageFailed', { conversationId, clientMsgId, reason, code });
      },
      storageError: (err) => this.log('error', 'storage', `待发队列更新失败: ${String(err)}`),
    }, db);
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

    const payloadExt = payload.ext && Object.keys(payload.ext).length > 0 ? { ...payload.ext } : undefined;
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
      ...(payload.body.case === 'text' && payload.body.value.mentionAll ? { mentionAll: true } : {}),
      ...(mentionedUserIds && mentionedUserIds.length > 0 ? { mentionedUserIds } : {}),
      ...(payloadExt ? { ext: payloadExt } : {}),
    };

    const req = create(SendMsgReqSchema, {
      clientMsgId,
      conversationId,
      convType: convType === 'group' ? ConversationType.GROUP : ConversationType.SINGLE,
      targetId: BigInt(normalizedTargetId),
      msgType: protoMsgType,
      payload,
    });

    const stored = chatMessageToStoredMessage(optimistic);
    const item: PendingOutboxItem = {
      clientMsgId, conversationId, convType, msgType, createdAtMs,
      targetId: normalizedTargetId,
      request: toBinary(SendMsgReqSchema, req),
      payloadJson: stored.payloadJson,
      retryCount: 0, maxRetries: 3, nextRetryAtMs: createdAtMs,
    };
    const queue = this.sendQueue;
    if (this.db && !(await this.db.queueOutgoing(stored, item))) {
      throw new Error('消息已确认或正在发送');
    }
    if (!this.session || queue !== this.sendQueue) throw new DOMException('会话已切换', 'AbortError');
    this.emit('messageUpserted', { message: optimistic });
    await queue.add(item);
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

    const localSeq = this.gapTracker.hydrateLocalSeq(conversationId, minVisibleSeq);
    const startFrom = localSeq + 1;
    if (serverMaxSeq >= startFrom) {
      await this.pullMessageRange(conversationId, startFrom, serverMaxSeq, 'open');
      if (this.db) {
        const refreshed = await this.db.getMessagesByConversation(conversationId, 100);
        cached = refreshed.map(storedMessageToChatMessage);
      }
    }

    const floor = Math.max(minVisibleSeq, this.visibilityFloors.get(conversationId) ?? 0);
    return cached.filter((msg) => !msg.seq || msg.seq > floor).map((msg) => this.applyRecall(msg));
  }

  /**
   * 向上分页加载更早的历史消息（先读本地 IndexedDB，缺段时按 [fromSeq, beforeSeq-1] 补拉远端）。
   */
  async loadOlderMessages(
    conversationId: string,
    beforeSeq: number,
    minVisibleSeq = 0,
    limit = 50,
  ): Promise<{ messages: ChatMessage[]; hasMore: boolean }> {
    const floor = Math.max(minVisibleSeq, this.visibilityFloors.get(conversationId) ?? 0);
    const wantTo = beforeSeq - 1;
    if (wantTo <= floor) {
      return { messages: [], hasMore: false };
    }
    const wantFrom = Math.max(floor + 1, beforeSeq - limit);
    const expectedCount = wantTo - wantFrom + 1;

    let rows: ChatMessage[] = [];
    if (this.db) {
      const stored = await this.db.getMessagesBeforeSeq(conversationId, beforeSeq, limit);
      rows = stored.map(storedMessageToChatMessage).filter((m) => m.seq >= wantFrom && m.seq <= wantTo);
    }

    if (rows.length < expectedCount && this.session) {
      try {
        const resp = await this.httpClient.syncMessages(conversationId, wantFrom, wantTo, limit);
        const fetched = (resp.messages ?? [])
          .map(dtoToChatMessage)
          .filter((m) => m.conversationId === conversationId && m.seq >= wantFrom && m.seq <= wantTo && m.seq > floor)
          .map((m) => this.applyRecall(m));
        if (fetched.length > 0 && this.db) {
          await this.db.upsertMessages(fetched.map(chatMessageToStoredMessage));
          const merged = await this.db.getMessagesBeforeSeq(conversationId, beforeSeq, limit);
          rows = merged.map(storedMessageToChatMessage).filter((m) => m.seq > floor);
        } else if (fetched.length > 0) {
          rows = fetched;
        }
      } catch (err) {
        this.log(
          'warn',
          'sync',
          `向上分页加载历史失败 conv=${conversationId} range=[${wantFrom}..${wantTo}]: ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    }

    const visible = rows
      .filter((m) => m.seq > floor)
      .map((m) => this.applyRecall(m))
      .sort((a, b) => a.seq - b.seq);
    const oldestSeq = visible.length > 0 ? visible[0].seq : wantFrom;
    return {
      messages: visible,
      hasMore: oldestSeq > floor + 1,
    };
  }

  /**
   * 仅本地落盘当前会话草稿，切换会话与刷新页面后独立恢复。
   */
  async saveLocalDraft(conversationId: string, draft: string): Promise<void> {
    if (!this.db) return;
    await this.db.updateConversationSettings(conversationId, { draft });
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
      if (this.queuedSync !== 'manual') this.queuedSync = reason;
      return this.syncInFlight;
    }

    const session = this.session;
    const drain = async () => {
      let next: 'manual' | 'reconnect' | null = reason;
      try {
        while (next && this.session === session) {
          this.queuedSync = null;
          await this.runTwoPhaseSync(next);
          next = this.queuedSync;
        }
      } finally {
        if (this.session === session) this.syncInFlight = null;
      }
    };
    this.syncInFlight = drain();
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
    const inflight = this.inflightGapPulls.get(pullKey);
    if (inflight) return inflight;
    const task = this.pullPages(conversationId, fromSeq, toSeq, reason).finally(() => {
      if (this.inflightGapPulls.get(pullKey) === task) this.inflightGapPulls.delete(pullKey);
    });
    this.inflightGapPulls.set(pullKey, task);
    return task;
  }

  private async pullPages(
    conversationId: string, fromSeq: number, toSeq: number, reason: MessagesSyncedEvent['reason'],
    verifyLastId?: string,
  ): Promise<ChatMessage[]> {
    const session = this.session;
    const db = this.db;
    const isCurrent = () => this.session === session && this.db === db;
    const floor = () => this.visibilityFloors.get(conversationId) ?? 0;
    const collected: ChatMessage[] = [];

    try {
      this.log(
        'info',
        'sync',
        reason === 'sync_notify'
          ? `[READ-FANOUT SyncNotify -> Pull] 发起批量拉取 conv=${conversationId} range=[${fromSeq}..${toSeq || 'latest'}]`
          : `开始 HTTP 区间补拉 (${reason}) conv=${conversationId} range=[${fromSeq}..${toSeq || 'latest'}]`,
      );

      let cursor = Math.max(fromSeq, floor() + 1);
      while (isCurrent() && (!toSeq || cursor <= toSeq)) {
        const resp = await this.httpClient.syncMessages(conversationId, cursor, toSeq, 50);
        if (!isCurrent()) return [];
        const batch = (resp.messages ?? []).map(dtoToChatMessage)
          .filter((msg) => msg.conversationId === conversationId && Number.isSafeInteger(msg.seq) &&
            msg.seq >= cursor && msg.seq > floor() && (!toSeq || msg.seq <= toSeq))
          .map((msg) => this.applyRecall(msg))
          .filter((msg) => verifyLastId === undefined || msg.seq !== toSeq ||
            (msg.msgId === verifyLastId && (msg.status === 'recalled' || msg.text === RECALLED_PREVIEW)))
          .sort((a, b) => a.seq - b.seq);
        if (!batch.length) {
          // A clear can cover the complete in-flight page without covering the next one.
          if (floor() < cursor) break;
          cursor = floor() + 1;
          continue;
        }
        cursor = batch[batch.length - 1].seq + 1;
        await this.storeIncoming(batch);
        if (!isCurrent()) return [];
        const visible = batch.filter((msg) => msg.seq > floor()).map((msg) => this.applyRecall(msg));
        for (const msg of visible) {
          if (msg.senderId === this.session?.userId && msg.seq > 0) {
            this.sendQueue.remove(msg.clientMsgId, msg.conversationId);
          }
        }

        const seqs = visible.map((m) => m.seq);
        const syncRes = this.gapTracker.applySyncedSeqs(conversationId, seqs);

        if (syncRes.localSeq > syncRes.previousLocalSeq) {
          this.sendClientAck(conversationId, syncRes.localSeq);
        }

        collected.push(...visible);
        this.emit('messagesSynced', {
          conversationId,
          messages: visible.filter((msg) => msg.seq > floor()),
          localSeq: syncRes.localSeq,
          reason,
        });
        if (!resp.has_more) break;
      }
    } catch (err) {
      this.log(
        'error',
        'sync',
        `区间补拉失败 conv=${conversationId} [${fromSeq}..${toSeq}]: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
    return collected.filter((msg) => msg.seq > floor()).map((msg) => this.applyRecall(msg));
  }

  /**
   * 将到达的消息 seq 送入空洞检测器，并在检测到 GAP 时发射 gapDetected 事件。
   */
  handleIncomingSeq(conversationId: string, incomingSeq: number): TrackerApplyResult {
    const result = this.gapTracker.receive(conversationId, incomingSeq);

    if (result.evaluation.kind === 'CONTIGUOUS') {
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
    this.recalls.clear();
    this.unsavedRecalls.clear();
    this.accessToken = null;
    this.sendQueue.close();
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
      for (const marker of this.unsavedRecalls) {
        if (!this.db) break;
        try {
          await this.db.markMessageRecalled(marker);
          if (this.session !== session) return;
          this.unsavedRecalls.delete(marker);
        } catch (err) {
          if (this.session !== session) return;
          this.log('error', 'storage', `保存撤回失败: ${String(err)}`);
        }
      }
      const allConversations: ConversationDTO[] = [];
      let currentVer = sinceVer;
      let latestVersion = sinceVer;
      while (true) {
        const resp = await this.httpClient.syncConversations(currentVer, 50);
        if (this.session !== session) return;
        const list = resp.conversations ?? [];
        allConversations.push(...list);
        latestVersion = Number(resp.latest_version ?? 0);
        if (!resp.has_more) break;
        if (!list.length || !Number.isSafeInteger(latestVersion) || latestVersion <= currentVer) {
          throw new Error('会话分页游标未推进');
        }
        currentVer = latestVersion;
      }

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
            lastMessagePreview: this.safeSnapshot(conv).last_msg_preview ?? '',
            lastMessageAtMs: Number(conv.last_msg_at_ms ?? 0),
            updatedAtMs: Date.now(),
          };
        });
        await this.db.upsertConversations(storedList);
        if (this.session !== session) return;
      }

      for (const conv of allConversations) {
        const id = conv.conversation_id;
        const floor = Math.max(this.visibilityFloors.get(id) ?? 0, conv.min_visible_seq ?? 0);
        this.visibilityFloors.set(id, floor);
        this.gapTracker.hydrateLocalSeq(id, floor);
      }
      this.emit('conversationsSynced', {
        conversations: allConversations.map((conv) => this.safeSnapshot(conv)),
        latestVersion,
        profiles: fetchedProfiles,
      });

      this.log(
        'info',
        'sync',
        `Phase 1 完成：同步 ${allConversations.length} 个会话 (latest_ver=${latestVersion})`,
      );

      // Phase 2: 对比 localSeq 与 server max_seq，自动补拉缺失消息（跳过已清空的 min_visible_seq 之前消息）
      let complete = true;
      for (const conv of allConversations) {
        const localSeq = this.gapTracker.getLocalSeq(conv.conversation_id);
        const minVisibleSeq = Number(conv.min_visible_seq ?? 0);
        const maxSeq = Number(conv.max_seq ?? 0);
        const fromSeq = Math.max(localSeq + 1, minVisibleSeq + 1);
        if (maxSeq > minVisibleSeq && conv.last_msg_preview === RECALLED_PREVIEW &&
            !this.isRecalled(conv.conversation_id, maxSeq)) {
          // A pre-snapshot request may still return the original body. Read afresh
          // even when a replayed push has already closed the gap at maxSeq.
          const verified = await this.pullPages(conv.conversation_id, Math.min(fromSeq, maxSeq), maxSeq,
            reason, conv.last_msg_id);
          if (this.session !== session) return;
          if (!verified.some((m) => m.msgId === conv.last_msg_id && m.seq === maxSeq)) complete = false;
        } else if (maxSeq >= fromSeq) {
          await this.pullMessageRange(conv.conversation_id, fromSeq, maxSeq, reason);
          if (this.session !== session) return;
        }
        if (this.gapTracker.getLocalSeq(conv.conversation_id) < maxSeq) complete = false;
      }
      // Keep failed pages and in-memory-only recalls discoverable by the next sync.
      if (complete && !this.unsavedRecalls.size) this.lastSyncVersion = Math.max(this.lastSyncVersion, latestVersion);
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
        this.sendQueue.setOnline(event.status === 'connected');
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
        void this.handleSendMsgAck(frame).catch((err) => this.log('error', 'storage', `确认消息失败: ${String(err)}`));
        break;
      case Command.PUSH_MSG:
        void this.handlePushMsg(frame).catch((err) => this.log('error', 'storage', `保存推送失败: ${String(err)}`));
        break;
      case Command.SYNC_NOTIFY:
        this.handleSyncNotify(frame);
        break;
      case Command.READ_RECEIPT_NOTIFY:
        void this.handleReadReceiptNotify(frame);
        break;
      case Command.RECALL_NOTIFY:
        void this.handleRecallNotify(frame).catch((err) => this.log('error', 'storage', `保存撤回失败: ${String(err)}`));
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

    if (!clientMsgId || !conversationId || !Number.isSafeInteger(seq) || seq < 1) return;

    this.log(
      'info',
      'protocol',
      `<- SEND_MSG_ACK conv=${conversationId} seq=${seq} msgId=${msgId} clientMsgId=${clientMsgId}`,
    );

    const db = this.db;
    const marker = this.recalls.get(`${conversationId}:${seq}`);
    const result = db ? await db.acknowledgeOutgoing(clientMsgId, conversationId, msgId, seq, serverTsMs, marker) : 'accepted';
    if (this.db !== db || result === 'ignored') return;
    this.sendQueue.remove(clientMsgId, conversationId);
    if (result === 'hidden' || seq <= (this.visibilityFloors.get(conversationId) ?? 0)) {
      this.emit('messageAck', { clientMsgId, conversationId, msgId, seq, serverTsMs, hidden: true });
      return;
    }
    const recall = this.recalls.get(`${conversationId}:${seq}`);
    const seqRes = this.handleIncomingSeq(conversationId, seq);

    this.emit('messageAck', {
      clientMsgId,
      conversationId,
      msgId,
      seq,
      serverTsMs,
      ...(recall ? { recall } : {}),
    });

    if (seqRes.evaluation.kind === 'GAP') {
      const { from, to } = seqRes.evaluation;
      void this.pullMessageRange(conversationId, from, to, 'gap');
    }
  }

  private async handlePushMsg(frame: Frame): Promise<void> {
    const push = decodeFramePayload(frame, PushMsgSchema);
    const item = push.message;
    if (!item) {
      return;
    }

    const msg = this.applyRecall(protoMessageToChatMessage(item));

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

    if (!Number.isSafeInteger(msg.seq) || msg.seq < 1) return;
    if (msg.seq <= this.gapTracker.getLocalSeq(msg.conversationId)) {
      if (msg.status === 'recalled') await this.receiveRecall(recallOf(msg));
      return;
    }

    // Publish only after the message and its contiguous watermark have committed.
    const db = this.db;
    await this.storeIncoming([msg]);
    if (this.db !== db) return;
    const result = this.handleIncomingSeq(msg.conversationId, msg.seq);

    if (result.evaluation.kind === 'DUPLICATE') {
      this.log(
        'info',
        'sync',
        `PUSH_MSG 幂等去重忽略 conv=${msg.conversationId} seq=${msg.seq} (localSeq=${result.localSeq})`,
      );
      return;
    }

    if (msg.senderId === this.session?.userId) this.sendQueue.remove(msg.clientMsgId, msg.conversationId);

    this.emit('messageUpserted', {
      message: this.applyRecall(msg),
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

    await this.receiveRecall(event);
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

    this.sendQueue.reject(frame.requestId, payload.code, payload.message || `服务端拒绝 (code=${payload.code})`);
  }

  private clearPendingSyncNotifies(): void {
    for (const entry of this.pendingSyncNotifies.values()) {
      clearTimeout(entry.timer);
    }
    this.pendingSyncNotifies.clear();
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
