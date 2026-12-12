/**
 * 会话 Seq 空洞检测与单调去重引擎（纯 TS，零外部依赖）
 *
 * 对应协议约定：
 * - 单会话内服务端分配严格单调递增且连续的 seq（从 1 开始）。
 * - 客户端维护每个会话的连续水位线 localSeq（初始为 0）。
 * - 收到 incomingSeq 时：
 *   - incomingSeq <= localSeq       => DUPLICATE（幂等忽略）
 *   - incomingSeq === localSeq + 1  => CONTIGUOUS（连续推进）
 *   - incomingSeq > localSeq + 1    => GAP(from: localSeq + 1, to: incomingSeq - 1)（触发 SyncRange 补拉）
 */

export interface SeqRange {
  readonly from: number;
  readonly to: number;
}

export interface ContiguousResult {
  readonly kind: 'CONTIGUOUS';
  readonly incomingSeq: number;
  readonly nextLocalSeq: number;
}

export interface DuplicateResult {
  readonly kind: 'DUPLICATE';
  readonly incomingSeq: number;
  readonly localSeq: number;
}

export interface GapResult {
  readonly kind: 'GAP';
  readonly incomingSeq: number;
  readonly localSeq: number;
  readonly from: number;
  readonly to: number;
  readonly missingCount: number;
}

export type SeqEvaluationResult = ContiguousResult | DuplicateResult | GapResult;

export interface TrackerApplyResult {
  readonly evaluation: SeqEvaluationResult;
  /** 应用本次消息并尝试排空乱序缓冲区后的最新连续水位线 */
  readonly localSeq: number;
  /** 本次实际连续推进消耗的 seq 列表（升序），包含触发排空的缓冲 seq */
  readonly advancedSeqs: readonly number[];
  /** 当前仍待补拉的缺失区间（升序、无重叠、已扣除缓冲区内已收到的 seq） */
  readonly missingRanges: readonly SeqRange[];
}

export interface BatchSyncApplyResult {
  readonly previousLocalSeq: number;
  readonly localSeq: number;
  readonly advancedSeqs: readonly number[];
  readonly duplicateSeqs: readonly number[];
  readonly missingRanges: readonly SeqRange[];
}

function assertValidLocalSeq(localSeq: number): void {
  if (!Number.isSafeInteger(localSeq) || localSeq < 0) {
    throw new RangeError(`localSeq must be a non-negative safe integer, got: ${localSeq}`);
  }
}

function assertValidIncomingSeq(incomingSeq: number): void {
  if (!Number.isSafeInteger(incomingSeq) || incomingSeq < 1) {
    throw new RangeError(`incomingSeq must be a positive safe integer (>= 1), got: ${incomingSeq}`);
  }
}

/**
 * 纯函数：基于当前连续水位线 localSeq 判定新到达的 incomingSeq 属于连续、重复还是空洞。
 */
export function evaluateIncomingSeq(localSeq: number, incomingSeq: number): SeqEvaluationResult {
  assertValidLocalSeq(localSeq);
  assertValidIncomingSeq(incomingSeq);

  if (incomingSeq <= localSeq) {
    return {
      kind: 'DUPLICATE',
      incomingSeq,
      localSeq,
    };
  }

  if (incomingSeq === localSeq + 1) {
    return {
      kind: 'CONTIGUOUS',
      incomingSeq,
      nextLocalSeq: incomingSeq,
    };
  }

  const from = localSeq + 1;
  const to = incomingSeq - 1;
  return {
    kind: 'GAP',
    incomingSeq,
    localSeq,
    from,
    to,
    missingCount: to - from + 1,
  };
}

interface ConversationSeqState {
  localSeq: number;
  bufferedSeqs: Set<number>;
}

/**
 * 多会话有状态空洞跟踪器：
 * - 维护每个 conversationId 的单调 localSeq 水位线；
 * - 暂存乱序提前到达的 seq，防止重复计入缺失区间；
 * - 在空洞被后续推送或 SyncRange 补拉填满时自动合并排空，一次性连续推进 localSeq。
 */
export class SeqGapTracker {
  private readonly states = new Map<string, ConversationSeqState>();

  private getOrCreateState(conversationId: string): ConversationSeqState {
    let state = this.states.get(conversationId);
    if (!state) {
      state = { localSeq: 0, bufferedSeqs: new Set<number>() };
      this.states.set(conversationId, state);
    }
    return state;
  }

  /**
   * 从本地 IndexedDB 水合某会话的已知连续 localSeq（单调不回退）。
   */
  hydrateLocalSeq(conversationId: string, localSeq: number): number {
    assertValidLocalSeq(localSeq);
    const state = this.getOrCreateState(conversationId);
    if (localSeq > state.localSeq) {
      state.localSeq = localSeq;
      for (const buffered of state.bufferedSeqs) {
        if (buffered <= state.localSeq) {
          state.bufferedSeqs.delete(buffered);
        }
      }
      this.drainBuffer(state);
    }
    return state.localSeq;
  }

  getLocalSeq(conversationId: string): number {
    return this.states.get(conversationId)?.localSeq ?? 0;
  }

  getBufferedSeqs(conversationId: string): number[] {
    const state = this.states.get(conversationId);
    if (!state) {
      return [];
    }
    return Array.from(state.bufferedSeqs).sort((a, b) => a - b);
  }

  /**
   * 计算当前会话在 (localSeq, maxBufferedSeq] 之间所有真正缺失的连续区间。
   */
  getMissingRanges(conversationId: string): SeqRange[] {
    const state = this.states.get(conversationId);
    if (!state || state.bufferedSeqs.size === 0) {
      return [];
    }

    const sortedBuffered = Array.from(state.bufferedSeqs).sort((a, b) => a - b);
    const ranges: SeqRange[] = [];
    let cursor = state.localSeq + 1;

    for (const seq of sortedBuffered) {
      if (seq > cursor) {
        ranges.push({ from: cursor, to: seq - 1 });
      }
      if (seq >= cursor) {
        cursor = seq + 1;
      }
    }
    return ranges;
  }

  /**
   * 处理单条实时推送到达的 incomingSeq。
   */
  receive(conversationId: string, incomingSeq: number): TrackerApplyResult {
    assertValidIncomingSeq(incomingSeq);
    const state = this.getOrCreateState(conversationId);

    // 若已在乱序缓冲区中存在，同样按重复处理（幂等）
    if (state.bufferedSeqs.has(incomingSeq)) {
      return {
        evaluation: {
          kind: 'DUPLICATE',
          incomingSeq,
          localSeq: state.localSeq,
        },
        localSeq: state.localSeq,
        advancedSeqs: [],
        missingRanges: this.getMissingRanges(conversationId),
      };
    }

    const evaluation = evaluateIncomingSeq(state.localSeq, incomingSeq);
    const advancedSeqs: number[] = [];

    if (evaluation.kind === 'CONTIGUOUS') {
      state.localSeq = evaluation.nextLocalSeq;
      advancedSeqs.push(incomingSeq);
      advancedSeqs.push(...this.drainBuffer(state));
    } else if (evaluation.kind === 'GAP') {
      state.bufferedSeqs.add(incomingSeq);
    }

    return {
      evaluation,
      localSeq: state.localSeq,
      advancedSeqs,
      missingRanges: this.getMissingRanges(conversationId),
    };
  }

  /**
   * 批量应用 SyncRange 补拉回来的 seq 集合（允许乱序或含重复项），自动与乱序缓冲区合并推进。
   */
  applySyncedSeqs(conversationId: string, seqs: readonly number[]): BatchSyncApplyResult {
    const state = this.getOrCreateState(conversationId);
    const previousLocalSeq = state.localSeq;
    const duplicateSeqs: number[] = [];
    const seenInBatch = new Set<number>();

    for (const seq of seqs) {
      assertValidIncomingSeq(seq);
      if (seq <= state.localSeq || state.bufferedSeqs.has(seq) || seenInBatch.has(seq)) {
        duplicateSeqs.push(seq);
        continue;
      }
      seenInBatch.add(seq);
      state.bufferedSeqs.add(seq);
    }

    const advancedSeqs = this.drainBuffer(state);

    return {
      previousLocalSeq,
      localSeq: state.localSeq,
      advancedSeqs,
      duplicateSeqs,
      missingRanges: this.getMissingRanges(conversationId),
    };
  }

  resetConversation(conversationId: string): void {
    this.states.delete(conversationId);
  }

  clear(): void {
    this.states.clear();
  }

  private drainBuffer(state: ConversationSeqState): number[] {
    const drained: number[] = [];
    while (state.bufferedSeqs.has(state.localSeq + 1)) {
      state.localSeq += 1;
      state.bufferedSeqs.delete(state.localSeq);
      drained.push(state.localSeq);
    }
    return drained;
  }
}
