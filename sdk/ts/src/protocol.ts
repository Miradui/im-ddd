import {
  create,
  fromBinary,
  toBinary,
  type DescMessage,
  type MessageInitShape,
  type MessageShape,
} from '@bufbuild/protobuf';
import {
  MAX_COMPATIBLE_PROTOCOL_VERSION,
  MIN_SUPPORTED_PROTOCOL_VERSION,
  PROTOCOL_VERSION,
  type ConvType,
  type IMMessage,
} from './interfaces.js';
import {
  ConversationType,
  MessagePayloadSchema,
  MessageStatus,
  MessageType,
  TextBodySchema,
  type MessageItem,
} from './proto/common/v1/types_pb.js';
import { Command, FrameSchema, type Frame } from './proto/gateway/v1/frame_pb.js';

export function buildFrame<Desc extends DescMessage>(
  command: Command,
  requestId: string,
  payloadSchema?: Desc,
  payloadInit?: MessageInitShape<Desc>,
  version = PROTOCOL_VERSION,
): Uint8Array {
  const payload =
    payloadSchema && payloadInit !== undefined
      ? toBinary(payloadSchema, create(payloadSchema, payloadInit))
      : new Uint8Array(0);
  const frame = create(FrameSchema, {
    version,
    command,
    requestId,
    timestamp: BigInt(Date.now()),
    payload,
  });
  return toBinary(FrameSchema, frame);
}

export interface DecodedFrameResult {
  frame: Frame;
  compatible: boolean;
  forwardCompatNotice?: string;
}

/**
 * Decodes an incoming binary Frame while enforcing cross-version forward compatibility:
 * - v1..v2 frames are accepted; unknown future minor/major versions > MAX emit a non-fatal notice.
 * - Protobuf v3/proto2 unknown fields inside payload/ext are preserved without throwing.
 */
export function decodeFrame(raw: Uint8Array | ArrayBuffer): DecodedFrameResult {
  const bytes = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
  const frame = fromBinary(FrameSchema, bytes);
  if (frame.version < MIN_SUPPORTED_PROTOCOL_VERSION) {
    return {
      frame,
      compatible: false,
      forwardCompatNotice: `Unsupported legacy frame version ${frame.version}`,
    };
  }
  if (frame.version > MAX_COMPATIBLE_PROTOCOL_VERSION) {
    return {
      frame,
      compatible: true,
      forwardCompatNotice: `Forward-compatible decode of newer protocol version v${frame.version}`,
    };
  }
  return { frame, compatible: true };
}

export function decodePayload<Desc extends DescMessage>(
  frame: Frame,
  schema: Desc,
): MessageShape<Desc> {
  return fromBinary(schema, frame.payload);
}

export function makeTextPayload(
  text: string,
  opts?: { ext?: Record<string, string>; mentionedUserIds?: string[]; mentionAll?: boolean },
) {
  const ext = opts?.ext ? { ...opts.ext } : {};
  const mentionedUserIds = (opts?.mentionedUserIds ?? [])
    .filter((id) => /^\d+$/.test(id))
    .map((id) => BigInt(id));
  return create(MessagePayloadSchema, {
    body: {
      case: 'text',
      value: create(TextBodySchema, {
        content: text,
        mentionedUserIds,
        mentionAll: Boolean(opts?.mentionAll),
      }),
    },
    ext,
  });
}

export function protoConvType(convType: ConvType): ConversationType {
  return convType === 'group' ? ConversationType.GROUP : ConversationType.SINGLE;
}

export function fromProtoConvType(ct: ConversationType | number): ConvType {
  return ct === ConversationType.GROUP ? 'group' : 'single';
}

export function protoItemToIMMessage(item: MessageItem): IMMessage {
  const body = item.payload?.body;
  let text = '';
  let msgType: IMMessage['msgType'] = 'text';
  let mentionedUserIds: string[] | undefined;
  let mentionAll = false;

  if (body?.case === 'text') {
    text = body.value.content;
    msgType = 'text';
    if (body.value.mentionedUserIds.length > 0) {
      mentionedUserIds = body.value.mentionedUserIds.map((x) => x.toString());
    }
    mentionAll = body.value.mentionAll;
  } else if (body?.case === 'image') {
    msgType = 'image';
    text = '[图片]';
  } else if (body?.case === 'file') {
    msgType = 'file';
    text = `[文件] ${body.value.fileName || ''}`.trim();
  } else if (body?.case === 'voice') {
    msgType = 'voice';
    text = '[语音]';
  } else if (item.msgType === MessageType.SYSTEM) {
    msgType = 'system';
  }

  const isRecalled = item.status === MessageStatus.RECALLED;
  const rawExt = item.payload?.ext;
  const ext = !isRecalled && rawExt && Object.keys(rawExt).length > 0 ? { ...rawExt } : undefined;

  return {
    clientMsgId: item.clientMsgId || `msg:${item.msgId.toString()}`,
    msgId: item.msgId.toString(),
    conversationId: item.conversationId,
    convType: fromProtoConvType(item.convType),
    seq: Number(item.seq),
    senderId: item.senderId.toString(),
    msgType,
    text: isRecalled ? '' : text,
    ext,
    mentionedUserIds: isRecalled ? undefined : mentionedUserIds,
    mentionAll: isRecalled ? false : mentionAll,
    status: isRecalled ? 'recalled' : 'sent',
    recalledBy: isRecalled && item.recalledBy > 0n ? item.recalledBy.toString() : undefined,
    recalledAtMs: isRecalled && item.recalledAtMs > 0n ? Number(item.recalledAtMs) : undefined,
    createdAtMs: Number(item.createdAtMs) || Date.now(),
  };
}
