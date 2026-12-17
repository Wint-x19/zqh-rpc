package protocol;

import io.vertx.core.buffer.Buffer;
import protocol.protobuf.ProtobufProtocolSupport;

import java.io.IOException;

public class ProtocolMessageEncoder {

    /**
     * 编码完整协议帧（16 字节对齐 Header + Body）。
     */
    public static Buffer encode(ProtocolMessage<?> protocolMessage) throws IOException {
        if (protocolMessage == null || protocolMessage.getHeader() == null) {
            return Buffer.buffer();
        }
        ProtocolMessage.Header header = protocolMessage.getHeader();
        if (!ProtocolConstant.isSupportedVersion(header.getVersion())) {
            throw new IllegalArgumentException("不支持的协议版本: " + header.getVersion());
        }
        if (header.getType() < 0 || header.getType() > 0x0F) {
            throw new IllegalArgumentException("消息类型超出 4 bit 范围: " + header.getType());
        }
        ProtocolMessageTypeEnum messageType = ProtocolMessageTypeEnum.getEnumByKey(header.getType());
        if (messageType == null) {
            throw new IllegalArgumentException("未知的消息类型: " + header.getType());
        }
        if (header.getSerializer() == ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID
                && messageType != ProtocolMessageTypeEnum.REQUEST
                && messageType != ProtocolMessageTypeEnum.RESPONSE) {
            throw new IllegalArgumentException("Protobuf 协议仅支持 REQUEST/RESPONSE 消息类型: " + messageType);
        }

        byte[] bodyBytes;
        switch (messageType) {
            case NEGOTIATE:
                bodyBytes = ProtocolNegotiationCodec.encodeRequest(
                        (ProtocolNegotiationRequest) protocolMessage.getBody());
                break;
            case NEGOTIATE_ACK:
                bodyBytes = ProtocolNegotiationCodec.encodeResponse(
                        (ProtocolNegotiationResponse) protocolMessage.getBody());
                break;
            case HEART_BEAT:
            case OTHERS:
                bodyBytes = protocolMessage.getBody() instanceof byte[]
                        ? (byte[]) protocolMessage.getBody()
                        : new byte[0];
                break;
            default:
                PayloadBodyCodec codec = PayloadBodyCodecRegistry.resolve(header.getSerializer());
                bodyBytes = codec.encode(header, messageType, protocolMessage.getBody());
                break;
        }
        if (bodyBytes.length > ProtocolConstant.MAX_BODY_LENGTH) {
            throw new IllegalArgumentException("消息体超过最大限制: " + bodyBytes.length);
        }
        header.setBodyLength(bodyBytes.length);

        // 16 字节对齐协议头：
        // [0] magic | [1] version(高4位)|type(低4位) | [2] serializer | [3] status
        // [4..7] bodyLength (4B对齐) | [8..15] requestId (8B对齐)
        byte versionAndType = (byte) (((header.getVersion() & 0x0F) << 4) | (header.getType() & 0x0F));
        Buffer buffer = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH + bodyBytes.length);
        buffer.appendByte(header.getMagic());
        buffer.appendByte(versionAndType);
        buffer.appendByte(header.getSerializer());
        buffer.appendByte(header.getStatus());
        buffer.appendInt(bodyBytes.length);
        buffer.appendLong(header.getRequestId());
        buffer.appendBytes(bodyBytes);
        return buffer;
    }
}
