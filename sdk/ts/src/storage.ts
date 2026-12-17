import type {
  IMConversation,
  IMMessage,
  IMRecallEvent,
  IMStorageAdapter,
  PendingOutboxEntry,
} from './interfaces.js';

/**
 * Framework-free in-memory IMStorageAdapter suitable for Node.js headless clients,
 * server bots, CLI tools, and deterministic unit tests.
 */
export class MemoryStorageAdapter implements IMStorageAdapter {
  private readonly messages = new Map<string, Map<string, IMMessage>>();
  private readonly conversations = new Map<string, IMConversation>();
  private readonly outbox = new Map<string, PendingOutboxEntry>();

  async saveMessages(list: readonly IMMessage[]): Promise<void> {
    for (const msg of list) {
      let convMap = this.messages.get(msg.conversationId);
      if (!convMap) {
        convMap = new Map();
        this.messages.set(msg.conversationId, convMap);
      }
      const key = `${msg.senderId}:${msg.clientMsgId}`;
      const existing = convMap.get(key);
      if (existing && existing.status === 'recalled') {
        continue;
      }
      convMap.set(key, { ...msg, ...(msg.ext ? { ext: { ...msg.ext } } : {}) });
    }
  }

  async getMessages(conversationId: string, limit = 100): Promise<IMMessage[]> {
    const convMap = this.messages.get(conversationId);
    if (!convMap) return [];
    const sorted = Array.from(convMap.values()).sort((a, b) => {
      if (a.seq > 0 && b.seq > 0) return a.seq - b.seq;
      if (a.seq > 0) return -1;
      if (b.seq > 0) return 1;
      return a.createdAtMs - b.createdAtMs;
    });
    return sorted.slice(Math.max(0, sorted.length - limit));
  }

  async markRecalled(event: IMRecallEvent): Promise<void> {
    const convMap = this.messages.get(event.conversationId);
    if (!convMap) return;
    for (const [k, msg] of convMap.entries()) {
      if ((event.msgId && msg.msgId === event.msgId) || (event.seq > 0 && msg.seq === event.seq)) {
        convMap.set(k, {
          ...msg,
          status: 'recalled',
          text: '',
          ext: undefined,
          recalledBy: event.operatorId,
          recalledAtMs: event.recalledAtMs,
        });
      }
    }
  }

  async saveConversation(conv: IMConversation): Promise<void> {
    this.conversations.set(conv.conversationId, { ...conv });
  }

  async getConversation(conversationId: string): Promise<IMConversation | undefined> {
    const c = this.conversations.get(conversationId);
    return c ? { ...c } : undefined;
  }

  async getAllConversations(): Promise<IMConversation[]> {
    return Array.from(this.conversations.values()).map((c) => ({ ...c }));
  }

  async saveOutbox(entry: PendingOutboxEntry): Promise<void> {
    this.outbox.set(entry.clientMsgId, {
      ...entry,
      ...(entry.ext ? { ext: { ...entry.ext } } : {}),
    });
  }

  async removeOutbox(clientMsgId: string): Promise<void> {
    this.outbox.delete(clientMsgId);
  }

  async listOutbox(): Promise<PendingOutboxEntry[]> {
    return Array.from(this.outbox.values()).sort((a, b) => a.createdAtMs - b.createdAtMs);
  }

  async clear(): Promise<void> {
    this.messages.clear();
    this.conversations.clear();
    this.outbox.clear();
  }
}
