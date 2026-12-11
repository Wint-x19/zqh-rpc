package protocol;


import com.google.protobuf.MessageLite;
import io.vertx.core.buffer.Buffer;
import protocol.v2.ProtocolV2Support;
import serializer.Serializer;
import serializer.SerializerFactory;

import java.io.IOException;

public class ProtocolMessageEncoder {

    /**
     * 编码
     *
     * @param protocolMessage
     * @return
     * @throws IOException
     */
    public static Buffer encode(ProtocolMessage<?> protocolMessage) throws IOException {
        if (protocolMessage == null || protocolMessage.getHeader() == null) {
            return Buffer.buffer();
        }
        ProtocolMessage.Header header = protocolMessage.getHeader();
        ProtocolMessageTypeEnum messageType = ProtocolMessageTypeEnum.getEnumByKey(header.getType());
        if (messageType == null) {
            throw new IllegalArgumentException("未知的消息类型: " + header.getType());
        }

        byte[] bodyBytes;
        if (header.getVersion() == ProtocolConstant.PROTOCOL_VERSION_V2) {
            if (header.getSerializer() != ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID) {
                throw new IllegalArgumentException("V2 仅支持 protobuf-binary codec");
            }
            if (messageType != ProtocolMessageTypeEnum.REQUEST
                    && messageType != ProtocolMessageTypeEnum.RESPONSE) {
                throw new IllegalArgumentException("V2 暂不支持消息类型: " + messageType);
            }
            if (!(protocolMessage.getBody() instanceof MessageLite)) {
                throw new IllegalArgumentException("V2 消息体必须是 Protobuf Message");
            }
            bodyBytes = ((MessageLite) protocolMessage.getBody()).toByteArray();
        } else {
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
                    ProtocolMessageSerializerEnum serializerEnum =
                            ProtocolMessageSerializerEnum.getEnumByKey(header.getSerializer());
                    if (serializerEnum == null) {
                        throw new RuntimeException("序列化协议不存在");
                    }
                    Serializer serializer = SerializerFactory.getInstance(serializerEnum.getValue());
                    bodyBytes = protocolMessage.getBody() == null
                            ? new byte[0]
                            : serializer.serialize(protocolMessage.getBody());
                    break;
            }
        }
        if (bodyBytes.length > ProtocolConstant.MAX_BODY_LENGTH) {
            throw new IllegalArgumentException("消息体超过最大限制: " + bodyBytes.length);
        }
        header.setBodyLength(bodyBytes.length);

        // 依次向缓冲区写入字节
        Buffer buffer = Buffer.buffer();
        buffer.appendByte(header.getMagic());
        buffer.appendByte(header.getVersion());
        buffer.appendByte(header.getSerializer());
        buffer.appendByte(header.getType());
        buffer.appendByte(header.getStatus());
        buffer.appendLong(header.getRequestId());
        // 写入 body 长度和数据
        buffer.appendInt(bodyBytes.length);
        buffer.appendBytes(bodyBytes);
        return buffer;
    }
}
