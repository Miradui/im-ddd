export interface SeqRange {
  readonly startSeq: number;
  readonly endSeq: number;
}

export interface SeqDecision {
  readonly kind: 'contiguous' | 'duplicate' | 'gap';
  readonly localSeq: number;
  readonly missingRanges: SeqRange[];
}

/**
 * Per-conversation strictly monotonic sequence tracker and out-of-order gap detector.
 */
export class SeqGapTracker {
  private readonly localSeqs = new Map<string, number>();
  private readonly buffered = new Map<string, Set<number>>();

  getLocalSeq(conversationId: string): number {
    return this.localSeqs.get(conversationId) ?? 0;
  }

  hydrate(conversationId: string, seq: number): number {
    const next = Math.max(this.getLocalSeq(conversationId), Math.max(0, Math.floor(seq)));
    this.localSeqs.set(conversationId, next);
    const buf = this.buffered.get(conversationId);
    if (buf) {
      for (const s of buf) {
        if (s <= next) buf.delete(s);
      }
      this.drainBuffered(conversationId);
    }
    return this.getLocalSeq(conversationId);
  }

  observe(conversationId: string, incomingSeq: number): SeqDecision {
    const localSeq = this.getLocalSeq(conversationId);
    if (incomingSeq <= localSeq) {
      return { kind: 'duplicate', localSeq, missingRanges: [] };
    }
    if (incomingSeq === localSeq + 1) {
      this.localSeqs.set(conversationId, incomingSeq);
      this.drainBuffered(conversationId);
      return {
        kind: 'contiguous',
        localSeq: this.getLocalSeq(conversationId),
        missingRanges: this.computeMissingRanges(conversationId),
      };
    }

    let buf = this.buffered.get(conversationId);
    if (!buf) {
      buf = new Set<number>();
      this.buffered.set(conversationId, buf);
    }
    buf.add(incomingSeq);
    return {
      kind: 'gap',
      localSeq,
      missingRanges: this.computeMissingRanges(conversationId),
    };
  }

  applySynced(conversationId: string, seqs: readonly number[]): number {
    let buf = this.buffered.get(conversationId);
    if (!buf) {
      buf = new Set<number>();
      this.buffered.set(conversationId, buf);
    }
    const localSeq = this.getLocalSeq(conversationId);
    for (const s of seqs) {
      if (s > localSeq) buf.add(s);
    }
    this.drainBuffered(conversationId);
    return this.getLocalSeq(conversationId);
  }

  private drainBuffered(conversationId: string): void {
    const buf = this.buffered.get(conversationId);
    if (!buf || buf.size === 0) return;
    let cur = this.getLocalSeq(conversationId);
    while (buf.has(cur + 1)) {
      buf.delete(cur + 1);
      cur += 1;
    }
    this.localSeqs.set(conversationId, cur);
  }

  private computeMissingRanges(conversationId: string): SeqRange[] {
    const buf = this.buffered.get(conversationId);
    if (!buf || buf.size === 0) return [];
    const sorted = Array.from(buf).sort((a, b) => a - b);
    let cursor = this.getLocalSeq(conversationId) + 1;
    const ranges: SeqRange[] = [];
    for (const s of sorted) {
      if (s > cursor) {
        ranges.push({ startSeq: cursor, endSeq: s - 1 });
      }
      if (s >= cursor) {
        cursor = s + 1;
      }
    }
    return ranges;
  }
}
