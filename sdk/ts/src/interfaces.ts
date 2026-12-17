export const PROTOCOL_VERSION = 1;
export const MIN_SUPPORTED_PROTOCOL_VERSION = 1;
export const MAX_COMPATIBLE_PROTOCOL_VERSION = 2;

export type ConnectionState =
  | 'disconnected'
  | 'connecting'
  | 'authenticating'
  | 'connected'
  | 'reconnecting'
  | 'kicked';

export type ConvType = 'single' | 'group';
export type MsgType = 'text' | 'image' | 'voice' | 'file' | 'system';
export type MessageStatus = 'sending' | 'sent' | 'failed' | 'recalled';

export interface AuthSession {
  userId: string;
  username: string;
  nickname: string;
  deviceId: string;
  accessToken: string;
  refreshToken: string;
  wsEndpoints: string[];
}

export interface IMMessage {
  clientMsgId: string;
  msgId: string;
  conversationId: string;
  convType: ConvType;
  seq: number;
  senderId: string;
  msgType: MsgType;
  text: string;
  ext?: Record<string, string>;
  mentionedUserIds?: string[];
  mentionAll?: boolean;
  status: MessageStatus;
  recalledBy?: string;
  recalledAtMs?: number;
  createdAtMs: number;
}

export interface IMConversation {
  conversationId: string;
  convType: ConvType;
  peerId: string;
  localSeq: number;
  serverMaxSeq: number;
  readSeq: number;
  unreadCount: number;
  minVisibleSeq: number;
  lastMessagePreview: string;
  lastMessageAtMs: number;
}

export interface IMReadReceipt {
  conversationId: string;
  readerUserId: string;
  readSeq: number;
  isSelfSync: boolean;
  readAtMs: number;
}

export interface IMRecallEvent {
  conversationId: string;
  msgId: string;
  seq: number;
  operatorId: string;
  recalledAtMs: number;
}

export interface PendingOutboxEntry {
  clientMsgId: string;
  conversationId: string;
  convType: ConvType;
  targetId: string;
  text: string;
  ext?: Record<string, string>;
  attempts: number;
  createdAtMs: number;
}

export interface SendTextOptions {
  clientMsgId?: string;
  ext?: Record<string, string>;
  mentionedUserIds?: string[];
  mentionAll?: boolean;
}

export interface MediaUploadInput {
  fileName: string;
  mimeType: string;
  bytes: Uint8Array;
  kind?: 'image' | 'file' | 'voice';
}

export interface MediaUploadResult {
  mediaId: string;
  objectKey: string;
  sha256: string;
  instantHit: boolean;
  sizeBytes: number;
}

/**
 * Storage contract allowing the SDK to plug into Memory (Node/CLI/bots),
 * IndexedDB (Browser), or SQLite (Electron/Mobile) without React coupling.
 */
export interface IMStorageAdapter {
  saveMessages(messages: readonly IMMessage[]): Promise<void>;
  getMessages(conversationId: string, limit?: number): Promise<IMMessage[]>;
  markRecalled(event: IMRecallEvent): Promise<void>;
  saveConversation(conv: IMConversation): Promise<void>;
  getConversation(conversationId: string): Promise<IMConversation | undefined>;
  getAllConversations(): Promise<IMConversation[]>;
  saveOutbox(entry: PendingOutboxEntry): Promise<void>;
  removeOutbox(clientMsgId: string): Promise<void>;
  listOutbox(): Promise<PendingOutboxEntry[]>;
  clear(): Promise<void>;
}

/**
 * Minimal WebSocket contract compatible with Browser WebSocket, Node 22 global WebSocket,
 * `ws`, and mock sockets in unit tests.
 */
export interface WSLike {
  readonly readyState: number;
  binaryType: string;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onerror: ((ev: unknown) => void) | null;
  onclose: ((ev: { code?: number; reason?: string }) => void) | null;
  send(data: Uint8Array | ArrayBuffer): void;
  close(code?: number, reason?: string): void;
}

export interface IMSDKConfig {
  apiBaseUrl: string;
  wsUrls?: string[];
  deviceId?: string;
  platform?: 'web' | 'desktop' | 'ios' | 'android';
  storage?: IMStorageAdapter;
  fetchImpl?: typeof fetch;
  webSocketFactory?: (url: string) => WSLike;
  heartbeatIntervalMs?: number;
  ackTimeoutMs?: number;
  maxSendRetries?: number;
  autoReconnect?: boolean;
  reconnectBaseDelayMs?: number;
}

export interface IMEventMap {
  stateChange: { prev: ConnectionState; next: ConnectionState; gatewayUrl?: string };
  authenticated: { userId: string; gatewayId: string; connId: string };
  message: IMMessage;
  messageAck: { clientMsgId: string; msgId: string; conversationId: string; seq: number; serverTsMs: number };
  readReceipt: IMReadReceipt;
  recall: IMRecallEvent;
  kicked: { reason: string; byDevice: string };
  protocolNotice: { version: number; command: number; note: string };
  error: { code: number; message: string; requestId?: string };
}
