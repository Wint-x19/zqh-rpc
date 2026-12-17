package protocol;

import io.vertx.core.buffer.Buffer;

import java.io.IOException;

/**
 * 协议消息解码器（支持先解 16B Header、按需解 Body 的两阶段解码）。
 */
public class ProtocolMessageDecoder {

    /**
     * 解码完整协议消息（先解 16B Header，再按需解 Body）。
     */
    public static ProtocolMessage<?> decode(Buffer buffer) throws IOException {
        ProtocolMessage.Header header = decodeHeader(buffer);
        return decodeBody(header, buffer);
    }

    /**
     * 仅解析并校验 16 字节协议头及帧长完整性，不拷贝也不反序列化 Body。
     */
    public static ProtocolMessage.Header decodeHeader(Buffer buffer) {
        if (buffer == null || buffer.length() < ProtocolConstant.MESSAGE_HEADER_LENGTH) {
            throw new IllegalArgumentException("协议消息头不完整");
        }
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        byte magic = buffer.getByte(0);
        if (magic != ProtocolConstant.PROTOCOL_MAGIC) {
            throw new RuntimeException("消息 magic 非法");
        }
        header.setMagic(magic);
        byte versionAndType = buffer.getByte(1);
        byte version = (byte) ((versionAndType >>> 4) & 0x0F);
        byte type = (byte) (versionAndType & 0x0F);
        if (!ProtocolConstant.isSupportedVersion(version)) {
            throw new IllegalArgumentException("不支持的协议版本: " + version);
        }
        header.setVersion(version);
        header.setType(type);
        header.setSerializer(buffer.getByte(2));
        header.setStatus(buffer.getByte(3));
        header.setBodyLength(buffer.getInt(ProtocolConstant.BODY_LENGTH_OFFSET));
        header.setRequestId(buffer.getLong(ProtocolConstant.REQUEST_ID_OFFSET));
        if (header.getBodyLength() < 0 || header.getBodyLength() > ProtocolConstant.MAX_BODY_LENGTH) {
            throw new IllegalArgumentException("消息体长度非法: " + header.getBodyLength());
        }
        int expectedLength = ProtocolConstant.MESSAGE_HEADER_LENGTH + header.getBodyLength();
        if (buffer.length() != expectedLength) {
            throw new IllegalArgumentException("协议消息长度不匹配, expected="
                    + expectedLength + ", actual=" + buffer.length());
        }
        return header;
    }

    /**
     * 基于已解析的 16 字节协议头反序列化消息体。
     */
    public static ProtocolMessage<?> decodeBody(ProtocolMessage.Header header, Buffer buffer) throws IOException {
        if (header == null || buffer == null) {
            throw new IllegalArgumentException("协议消息头或缓冲区为空");
        }
        int expectedLength = ProtocolConstant.MESSAGE_HEADER_LENGTH + header.getBodyLength();
        if (buffer.length() != expectedLength) {
            throw new IllegalArgumentException("协议消息长度不匹配, expected="
                    + expectedLength + ", actual=" + buffer.length());
        }
        byte[] bodyBytes = buffer.getBytes(
                ProtocolConstant.MESSAGE_HEADER_LENGTH,
                ProtocolConstant.MESSAGE_HEADER_LENGTH + header.getBodyLength());
        ProtocolMessageTypeEnum messageTypeEnum = ProtocolMessageTypeEnum.getEnumByKey(header.getType());
        if (messageTypeEnum == null) {
            throw new RuntimeException("序列化消息的类型不存在");
        }
        switch (messageTypeEnum) {
            case NEGOTIATE:
                return new ProtocolMessage<>(header, ProtocolNegotiationCodec.decodeRequest(bodyBytes));
            case NEGOTIATE_ACK:
                return new ProtocolMessage<>(header, ProtocolNegotiationCodec.decodeResponse(bodyBytes));
            case HEART_BEAT:
            case OTHERS:
                return new ProtocolMessage<>(header, bodyBytes);
            default:
                PayloadBodyCodec codec = PayloadBodyCodecRegistry.resolve(header.getSerializer());
                Object body = codec.decode(header, messageTypeEnum, bodyBytes);
                return new ProtocolMessage<>(header, body);
        }
    }
}
