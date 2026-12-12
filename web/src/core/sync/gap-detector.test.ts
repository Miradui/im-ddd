import { describe, expect, it } from 'vitest';
import { evaluateIncomingSeq, SeqGapTracker } from './gap-detector';

describe('evaluateIncomingSeq', () => {
  it('treats seq=1 on fresh localSeq=0 as CONTIGUOUS', () => {
    const res = evaluateIncomingSeq(0, 1);
    expect(res).toEqual({
      kind: 'CONTIGUOUS',
      incomingSeq: 1,
      nextLocalSeq: 1,
    });
  });

  it('treats incomingSeq === localSeq + 1 as CONTIGUOUS', () => {
    const res = evaluateIncomingSeq(42, 43);
    expect(res).toEqual({
      kind: 'CONTIGUOUS',
      incomingSeq: 43,
      nextLocalSeq: 43,
    });
  });

  it('treats incomingSeq <= localSeq as DUPLICATE (both equal and strictly less)', () => {
    expect(evaluateIncomingSeq(10, 10)).toEqual({
      kind: 'DUPLICATE',
      incomingSeq: 10,
      localSeq: 10,
    });

    expect(evaluateIncomingSeq(10, 4)).toEqual({
      kind: 'DUPLICATE',
      incomingSeq: 4,
      localSeq: 10,
    });
  });

  it('detects single-message GAP accurately', () => {
    const res = evaluateIncomingSeq(5, 7);
    expect(res).toEqual({
      kind: 'GAP',
      incomingSeq: 7,
      localSeq: 5,
      from: 6,
      to: 6,
      missingCount: 1,
    });
  });

  it('detects multi-message GAP accurately (including fresh conversation jumping ahead)', () => {
    expect(evaluateIncomingSeq(10, 15)).toEqual({
      kind: 'GAP',
      incomingSeq: 15,
      localSeq: 10,
      from: 11,
      to: 14,
      missingCount: 4,
    });

    expect(evaluateIncomingSeq(0, 3)).toEqual({
      kind: 'GAP',
      incomingSeq: 3,
      localSeq: 0,
      from: 1,
      to: 2,
      missingCount: 2,
    });
  });

  it('handles large safe integer seq values without precision loss', () => {
    const base = Number.MAX_SAFE_INTEGER - 5;
    expect(evaluateIncomingSeq(base, base + 1)).toEqual({
      kind: 'CONTIGUOUS',
      incomingSeq: base + 1,
      nextLocalSeq: base + 1,
    });
    expect(evaluateIncomingSeq(base, base + 4)).toEqual({
      kind: 'GAP',
      incomingSeq: base + 4,
      localSeq: base,
      from: base + 1,
      to: base + 3,
      missingCount: 3,
    });
  });

  it('throws RangeError on invalid localSeq or incomingSeq inputs', () => {
    expect(() => evaluateIncomingSeq(-1, 1)).toThrow(RangeError);
    expect(() => evaluateIncomingSeq(1.5, 2)).toThrow(RangeError);
    expect(() => evaluateIncomingSeq(Number.NaN, 1)).toThrow(RangeError);
    expect(() => evaluateIncomingSeq(0, 0)).toThrow(RangeError);
    expect(() => evaluateIncomingSeq(0, -3)).toThrow(RangeError);
    expect(() => evaluateIncomingSeq(0, 2.2)).toThrow(RangeError);
  });
});

describe('SeqGapTracker', () => {
  const CONV_A = 'c2c:1001_1002';
  const CONV_B = 'grp:9001';

  it('tracks contiguous monotonic sequences and isolates different conversations', () => {
    const tracker = new SeqGapTracker();

    const r1 = tracker.receive(CONV_A, 1);
    expect(r1.evaluation.kind).toBe('CONTIGUOUS');
    expect(r1.localSeq).toBe(1);
    expect(r1.advancedSeqs).toEqual([1]);
    expect(r1.missingRanges).toEqual([]);

    const r2 = tracker.receive(CONV_A, 2);
    expect(r2.evaluation.kind).toBe('CONTIGUOUS');
    expect(r2.localSeq).toBe(2);

    // 会话 B 独立从 0 开始
    expect(tracker.getLocalSeq(CONV_B)).toBe(0);
    const rb1 = tracker.receive(CONV_B, 1);
    expect(rb1.localSeq).toBe(1);
    expect(tracker.getLocalSeq(CONV_A)).toBe(2);
  });

  it('ignores duplicate deliveries idempotently without advancing localSeq', () => {
    const tracker = new SeqGapTracker();
    tracker.hydrateLocalSeq(CONV_A, 5);

    const dupEqual = tracker.receive(CONV_A, 5);
    expect(dupEqual.evaluation.kind).toBe('DUPLICATE');
    expect(dupEqual.localSeq).toBe(5);
    expect(dupEqual.advancedSeqs).toEqual([]);

    const dupOld = tracker.receive(CONV_A, 2);
    expect(dupOld.evaluation.kind).toBe('DUPLICATE');
    expect(dupOld.localSeq).toBe(5);
  });

  it('buffers out-of-order seqs and drains them automatically once the gap closes', () => {
    const tracker = new SeqGapTracker();
    tracker.hydrateLocalSeq(CONV_A, 10);

    // 乱序先到 13
    const r13 = tracker.receive(CONV_A, 13);
    expect(r13.evaluation).toEqual({
      kind: 'GAP',
      incomingSeq: 13,
      localSeq: 10,
      from: 11,
      to: 12,
      missingCount: 2,
    });
    expect(r13.localSeq).toBe(10);
    expect(r13.missingRanges).toEqual([{ from: 11, to: 12 }]);

    // 重复收到已缓冲的 13 => DUPLICATE
    const r13Dup = tracker.receive(CONV_A, 13);
    expect(r13Dup.evaluation.kind).toBe('DUPLICATE');
    expect(r13Dup.missingRanges).toEqual([{ from: 11, to: 12 }]);

    // 接着乱序到 12（仍缺 11）
    const r12 = tracker.receive(CONV_A, 12);
    expect(r12.evaluation.kind).toBe('GAP');
    expect(r12.localSeq).toBe(10);
    expect(r12.missingRanges).toEqual([{ from: 11, to: 11 }]);

    // 最后到达 11 => 触发连续排空 11, 12, 13，一次性推进至 13
    const r11 = tracker.receive(CONV_A, 11);
    expect(r11.evaluation.kind).toBe('CONTIGUOUS');
    expect(r11.localSeq).toBe(13);
    expect(r11.advancedSeqs).toEqual([11, 12, 13]);
    expect(r11.missingRanges).toEqual([]);
    expect(tracker.getBufferedSeqs(CONV_A)).toEqual([]);
  });

  it('computes disjoint missing ranges across multiple gaps and reconciles via applySyncedSeqs', () => {
    const tracker = new SeqGapTracker();
    tracker.hydrateLocalSeq(CONV_A, 10);

    tracker.receive(CONV_A, 13);
    tracker.receive(CONV_A, 16);
    expect(tracker.getMissingRanges(CONV_A)).toEqual([
      { from: 11, to: 12 },
      { from: 14, to: 15 },
    ]);

    // 先补拉第一个区间 [11, 12]（含重复项与乱序）
    const firstSync = tracker.applySyncedSeqs(CONV_A, [12, 11, 10, 13]);
    expect(firstSync.previousLocalSeq).toBe(10);
    expect(firstSync.localSeq).toBe(13);
    expect(firstSync.advancedSeqs).toEqual([11, 12, 13]);
    expect(firstSync.duplicateSeqs).toEqual([10, 13]);
    expect(firstSync.missingRanges).toEqual([{ from: 14, to: 15 }]);

    // 再补拉第二个区间 [14, 15]
    const secondSync = tracker.applySyncedSeqs(CONV_A, [14, 15]);
    expect(secondSync.previousLocalSeq).toBe(13);
    expect(secondSync.localSeq).toBe(16);
    expect(secondSync.advancedSeqs).toEqual([14, 15, 16]);
    expect(secondSync.missingRanges).toEqual([]);
  });

  it('ensures hydrateLocalSeq is strictly monotonic and cleans obsolete buffered seqs', () => {
    const tracker = new SeqGapTracker();
    tracker.hydrateLocalSeq(CONV_A, 10);
    tracker.receive(CONV_A, 12);
    tracker.receive(CONV_A, 15);

    // 尝试回退水位线应被忽略
    expect(tracker.hydrateLocalSeq(CONV_A, 8)).toBe(10);

    // 推进至 14 后，应清理 12 并立即排空 15，最终推进到 15
    expect(tracker.hydrateLocalSeq(CONV_A, 14)).toBe(15);
    expect(tracker.getBufferedSeqs(CONV_A)).toEqual([]);
    expect(tracker.getMissingRanges(CONV_A)).toEqual([]);
  });
});
