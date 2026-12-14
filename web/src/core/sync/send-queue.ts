import type { IMDatabase, PendingOutboxItem } from '@/core/storage/db';

const RETRY_DELAYS = [2_000, 4_000, 8_000];

interface Entry {
  item: PendingOutboxItem;
  timer?: ReturnType<typeof setTimeout>;
  busy?: boolean;
  clearing?: boolean;
  rejection?: { code: number; reason: string };
}

interface Callbacks {
  requestId: () => string;
  send: (item: PendingOutboxItem, requestId: string) => boolean;
  failed: (item: PendingOutboxItem, reason: string, code?: number) => void;
  storageError: (error: unknown) => void;
}

/** A requestId without lastError means an attempt is awaiting its ACK. */
export class SendQueue {
  private readonly entries = new Map<string, Entry>();
  private readonly requests = new Map<string, Entry>();
  private online = false;

  constructor(
    private readonly ackTimeoutMs: number,
    private readonly callbacks: Callbacks,
    private readonly db?: IMDatabase,
  ) {}

  async add(item: PendingOutboxItem): Promise<void> {
    const entry: Entry = { item };
    this.remove(item.clientMsgId);
    this.entries.set(item.clientMsgId, entry);
    if (this.online) await this.run(entry);
  }

  setOnline(online: boolean): void {
    this.online = online;
    for (const entry of this.entries.values()) {
      clearTimeout(entry.timer);
      if (online && !entry.busy) {
        if (entry.item.nextRetryAtMs <= Date.now()) void this.run(entry);
        else this.schedule(entry);
      }
    }
  }

  close(): void {
    this.setOnline(false);
    this.entries.clear();
    this.requests.clear();
  }

  async unconfirmedIds(conversationId: string): Promise<Set<string>> {
    if (this.db) return this.db.unconfirmedIds(conversationId);
    return new Set([...this.entries.values()].filter((entry) => entry.item.conversationId === conversationId)
      .map((entry) => entry.item.clientMsgId));
  }

  async clearConversation(conversationId: string, minVisibleSeq: number, pendingIds: ReadonlySet<string>): Promise<void> {
    const affected = [...this.entries.values()].filter((entry) =>
      entry.item.conversationId === conversationId && pendingIds.has(entry.item.clientMsgId));
    for (const entry of affected) {
      entry.clearing = true;
      clearTimeout(entry.timer);
    }
    try {
      await this.db?.clearConversationMessages(conversationId, minVisibleSeq, pendingIds);
      for (const entry of affected) this.remove(entry.item.clientMsgId, conversationId);
    } catch (error) {
      for (const entry of affected) {
        entry.clearing = false;
        this.schedule(entry);
      }
      throw error;
    }
  }

  remove(id: string, conversationId?: string): void {
    const entry = this.entries.get(id);
    if (!entry || (conversationId && entry.item.conversationId !== conversationId)) return;
    clearTimeout(entry.timer);
    if (entry.item.requestId) this.requests.delete(entry.item.requestId);
    this.entries.delete(id);
  }

  reject(requestId: string, code: number, reason: string): void {
    const entry = this.requests.get(requestId);
    if (!entry || entry.rejection) return;
    clearTimeout(entry.timer);
    entry.rejection = { code, reason };
    void this.run(entry);
  }

  private schedule(entry: Entry, delay = entry.item.nextRetryAtMs - Date.now()): void {
    if (!this.online || entry.clearing || this.entries.get(entry.item.clientMsgId) !== entry) return;
    clearTimeout(entry.timer);
    entry.timer = setTimeout(() => void this.run(entry), Math.max(0, delay));
  }

  private async run(entry: Entry): Promise<void> {
    const item = entry.item;
    const rejection = entry.rejection;
    const active = () => this.entries.get(item.clientMsgId) === entry;
    if (entry.busy || entry.clearing || !active() || (!this.online && !rejection)) return;
    entry.busy = true;
    try {
      if (rejection || (item.requestId && !item.lastError)) {
        const reason = rejection?.reason || '等待服务端 ACK 超时';
        const code = rejection?.code;
        const transient = code === undefined || code === 429 || (code >= 500 && code < 600);
        if (!transient || item.retryCount >= Math.min(item.maxRetries, RETRY_DELAYS.length)) {
          if (this.db && !transient) {
            await this.db.recordRejection(item, reason).catch(this.callbacks.storageError);
          }
          const changed = !this.db || await this.db.transitionOutgoing(item, reason);
          if (active()) {
            this.remove(item.clientMsgId);
            if (changed) this.callbacks.failed(item, reason, code);
          }
          return;
        }
        const failedAt = rejection ? Date.now() : item.nextRetryAtMs;
        const next = { ...item, lastError: reason, nextRetryAtMs: failedAt + RETRY_DELAYS[item.retryCount] };
        if (this.db && !(await this.db.transitionOutgoing(item, next))) {
          if (active()) this.remove(item.clientMsgId);
          return;
        }
        if (!active()) return;
        if (entry.rejection === rejection) entry.rejection = undefined;
        entry.item = next;
      } else {
        const requestId = this.callbacks.requestId();
        const next = {
          ...item, requestId, lastError: undefined,
          retryCount: item.retryCount + (item.lastError ? 1 : 0),
          nextRetryAtMs: Date.now() + this.ackTimeoutMs,
        };
        if (this.db && !(await this.db.transitionOutgoing(item, next))) {
          if (active()) this.remove(item.clientMsgId);
          return;
        }
        if (!active()) return;
        entry.item = next;
        if (entry.rejection) {
          if (item.requestId) this.requests.delete(item.requestId);
          return;
        }
        this.requests.set(requestId, entry);
        if (this.online && !entry.clearing && this.callbacks.send(next, requestId)) {
          if (item.requestId) this.requests.delete(item.requestId);
          return;
        }
        // Socket closed during the transaction. Restore the unused attempt.
        this.requests.delete(requestId);
        const deferred = { ...item, nextRetryAtMs: Date.now() + RETRY_DELAYS[0] };
        if (!this.db || await this.db.transitionOutgoing(next, deferred)) entry.item = deferred;
        else if (active()) this.remove(item.clientMsgId);
      }
    } catch (error) {
      if (active()) {
        this.callbacks.storageError(error);
        this.schedule(entry, RETRY_DELAYS[0]);
      }
      return;
    } finally {
      entry.busy = false;
      if (active() && item !== entry.item) {
        if (entry.rejection || (this.online && entry.item.nextRetryAtMs <= Date.now())) void this.run(entry);
        else this.schedule(entry);
      }
    }
  }
}
