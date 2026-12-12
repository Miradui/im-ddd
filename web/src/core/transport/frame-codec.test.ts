import { describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import {
  Command,
  SendMsgReqSchema,
} from '@/gen/proto/gateway/v1/frame_pb';
import {
  ConversationType,
  MessagePayloadSchema,
  MessageType,
  TextBodySchema,
} from '@/gen/proto/common/v1/types_pb';
import {
  buildFrame,
  decodeFramePayload,
  PROTOCOL_VERSION,
  ProtobufFrameCodec,
} from '@/core/transport/frame-codec';

describe('ProtobufFrameCodec', () => {
  it('round-trips a binary SendMsgReq Frame without data loss', () => {
    const codec = new ProtobufFrameCodec();
    const req = create(SendMsgReqSchema, {
      clientMsgId: 'cli-01J8X-001',
      conversationId: 'c2c:1001_1002',
      convType: ConversationType.SINGLE,
      targetId: 1002n,
      msgType: MessageType.TEXT,
      payload: create(MessagePayloadSchema, {
        body: {
          case: 'text',
          value: create(TextBodySchema, {
            content: 'Hello Distributed DDD IM!',
            mentionedUserIds: [1002n],
            mentionAll: false,
          }),
        },
        ext: { trace: 'm0-test' },
      }),
    });

    const frame = buildFrame(Command.SEND_MSG_REQ, 'req-42', SendMsgReqSchema, req, 1733900000123);
    const bytes = codec.encode(frame);
    const buf = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    const decoded = codec.decode(buf as ArrayBuffer);

    expect(decoded.version).toBe(PROTOCOL_VERSION);
    expect(decoded.command).toBe(Command.SEND_MSG_REQ);
    expect(decoded.requestId).toBe('req-42');
    expect(decoded.timestamp).toBe(1733900000123n);

    const decodedReq = decodeFramePayload(decoded, SendMsgReqSchema);
    expect(decodedReq.clientMsgId).toBe('cli-01J8X-001');
    expect(decodedReq.conversationId).toBe('c2c:1001_1002');
    expect(decodedReq.targetId).toBe(1002n);
    expect(decodedReq.payload?.body.case).toBe('text');
    if (decodedReq.payload?.body.case === 'text') {
      expect(decodedReq.payload.body.value.content).toBe('Hello Distributed DDD IM!');
      expect(decodedReq.payload.body.value.mentionedUserIds).toEqual([1002n]);
    }
    expect(decodedReq.payload?.ext.trace).toBe('m0-test');
  });
});
