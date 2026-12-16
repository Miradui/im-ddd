import { describe, expect, it } from 'vitest';
import type { ChatMessage } from '@/core/im-client';
import {
  buildForwardBundleExt,
  buildReplyExt,
  collectAtMeMessages,
  extractMessagePreview,
  parseForwardBundleExt,
  parseReplyExt,
  resolveQuotedOriginalStatus,
} from '@/features/chat/message-meta';

function makeMsg(overrides: Partial<ChatMessage> = {}): ChatMessage {
  return {
    localKey: 'k1',
    msgId: 'm1',
    conversationId: 'c2c:1_2',
    convType: 'single',
    seq: 10,
    senderId: '1',
    clientMsgId: 'cm1',
    msgType: 'text',
    text: 'hello world',
    createdAtMs: 1_700_000_000_000,
    status: 'sent',
    ...overrides,
  };
}

describe('message-meta (M7 reply, forward bundle, @me)', () => {
  it('round-trips reply metadata via ext and rejects corrupt JSON safely', () => {
    const ext = buildReplyExt({
      msgId: 'm99',
      seq: 42,
      senderId: '100',
      senderName: 'Alice',
      msgType: 'text',
      preview: 'Original text message',
    });
    const parsed = parseReplyExt(ext);
    expect(parsed).toEqual({
      msgId: 'm99',
      seq: 42,
      senderId: '100',
      senderName: 'Alice',
      msgType: 'text',
      preview: 'Original text message',
    });
    expect(parseReplyExt({ reply_to: '{bad-json' })).toBeNull();
    expect(parseReplyExt(undefined)).toBeNull();
  });

  it('resolves quoted original visibility across visible, recalled, cleared, and unloaded states', () => {
    const reply = {
      msgId: 'm5',
      seq: 5,
      senderId: '1',
      senderName: 'Alice',
      msgType: 'text',
      preview: 'hi',
    };

    const visibleMsg = makeMsg({ msgId: 'm5', seq: 5, status: 'sent' });
    expect(
      resolveQuotedOriginalStatus({
        reply,
        messages: [visibleMsg],
        minVisibleSeq: 0,
        isRecalled: () => false,
      }),
    ).toEqual({ status: 'visible', target: visibleMsg });

    const recalledMsg = makeMsg({ msgId: 'm5', seq: 5, status: 'recalled' });
    expect(
      resolveQuotedOriginalStatus({
        reply,
        messages: [recalledMsg],
        minVisibleSeq: 0,
        isRecalled: () => false,
      }).status,
    ).toBe('recalled');

    expect(
      resolveQuotedOriginalStatus({
        reply,
        messages: [],
        minVisibleSeq: 0,
        isRecalled: (seq) => seq === 5,
      }).status,
    ).toBe('recalled');

    expect(
      resolveQuotedOriginalStatus({
        reply,
        messages: [],
        minVisibleSeq: 10,
        isRecalled: () => false,
      }).status,
    ).toBe('cleared');

    expect(
      resolveQuotedOriginalStatus({
        reply,
        messages: [makeMsg({ msgId: 'm20', seq: 20 })],
        minVisibleSeq: 0,
        isRecalled: () => false,
      }).status,
    ).toBe('unloaded');
  });

  it('builds and parses merged forward bundles and extracts readable previews', () => {
    const { summaryText, ext } = buildForwardBundleExt('架构讨论群 的聊天记录', [
      { senderName: 'Alice', text: '先看压测数据', msgType: 'text', createdAtMs: 1000 },
      { senderName: 'Bob', text: '[图片] chart.png', msgType: 'image', createdAtMs: 2000 },
    ]);
    expect(summaryText).toContain('[聊天记录]');
    const bundle = parseForwardBundleExt(ext);
    expect(bundle?.title).toBe('架构讨论群 的聊天记录');
    expect(bundle?.totalCount).toBe(2);
    expect(bundle?.items).toHaveLength(2);

    const bundleMsg = makeMsg({ text: summaryText, ext });
    expect(extractMessagePreview(bundleMsg)).toBe('[聊天记录] 架构讨论群 的聊天记录');
    expect(extractMessagePreview(makeMsg({ status: 'recalled' }))).toBe('[消息已撤回]');
    expect(
      extractMessagePreview(
        makeMsg({
          msgType: 'file',
          text: '',
          file: { mediaId: 'f1', fileName: 'report.pdf', sizeBytes: 123, mimeType: 'application/pdf' },
        }),
      ),
    ).toBe('[文件] report.pdf');
  });

  it('collects only valid @me and @all group messages excluding self and recalled rows', () => {
    const list = [
      makeMsg({ msgId: '1', seq: 1, senderId: '2', mentionedUserIds: ['9'] }),
      makeMsg({ msgId: '2', seq: 2, senderId: '9', mentionedUserIds: ['9'] }), // self
      makeMsg({ msgId: '3', seq: 3, senderId: '3', mentionAll: true }),
      makeMsg({ msgId: '4', seq: 4, senderId: '3', mentionAll: true, status: 'recalled' }),
      makeMsg({ msgId: '5', seq: 5, senderId: '2', mentionedUserIds: ['8'] }),
    ];
    const hits = collectAtMeMessages(list, '9');
    expect(hits.map((m) => m.msgId)).toEqual(['1', '3']);
  });
});
