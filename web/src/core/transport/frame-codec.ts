import { create, fromBinary, toBinary, type DescMessage, type MessageShape } from '@bufbuild/protobuf';
import { Command, FrameSchema, type Frame } from '@/gen/proto/gateway/v1/frame_pb';
import type { FrameCodec } from '@/core/im-client';

export const PROTOCOL_VERSION = 1;

/**
 * 基于 @bufbuild/protobuf (Protobuf-ES v2) 的真实二进制帧编解码器，
 * 与 Go 后端 api/proto/gateway/v1/frame.proto 强类型对齐。
 */
export class ProtobufFrameCodec implements FrameCodec<Frame> {
  encode(frame: Frame): Uint8Array {
    return toBinary(FrameSchema, frame);
  }

  decode(buffer: ArrayBuffer): Frame {
    return fromBinary(FrameSchema, new Uint8Array(buffer));
  }
}

export function buildFrame<T extends DescMessage>(
  command: Command,
  requestId: string,
  payloadSchema?: T,
  payloadMsg?: MessageShape<T>,
  timestampMs: number = Date.now(),
): Frame {
  const payload =
    payloadSchema && payloadMsg ? toBinary(payloadSchema, payloadMsg) : new Uint8Array();
  return create(FrameSchema, {
    version: PROTOCOL_VERSION,
    command,
    requestId,
    timestamp: BigInt(timestampMs),
    flags: 0,
    payload,
  });
}

export function decodeFramePayload<T extends DescMessage>(
  frame: Frame,
  payloadSchema: T,
): MessageShape<T> {
  return fromBinary(payloadSchema, frame.payload);
}
