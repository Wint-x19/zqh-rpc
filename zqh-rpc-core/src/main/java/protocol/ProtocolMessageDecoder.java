package protocol;


import io.vertx.core.buffer.Buffer;
import model.RpcRequest;
import model.RpcResponse;
import protocol.v2.ProtocolV2Support;
import protocol.v2.generated.RpcRequestEnvelope;
import protocol.v2.generated.RpcResponseEnvelope;
import serializer.Serializer;
import serializer.SerializerFactory;

import java.io.IOException;

/**
 * 协议消息解码器
 */
public class ProtocolMessageDecoder {

    /**
     * 解码
     *
     * @param buffer
     * @return
     * @throws IOException
     */

    public static ProtocolMessage<?> decode(Buffer buffer) throws IOException {
        if (buffer == null || buffer.length() < ProtocolConstant.MESSAGE_HEADER_LENGTH) {
            throw new IllegalArgumentException("协议消息头不完整");
        }
        // 分别从指定位置读出 Buffer
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        byte magic = buffer.getByte(0);
        // 校验魔数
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
        // 解决粘包问题，只读指定长度的数据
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
                break;
        }

        if (header.getSerializer() == ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID) {
            switch (messageTypeEnum) {
                case REQUEST:
                    return new ProtocolMessage<>(header, RpcRequestEnvelope.parseFrom(bodyBytes));
                case RESPONSE:
                    return new ProtocolMessage<>(header, RpcResponseEnvelope.parseFrom(bodyBytes));
                default:
                    throw new IllegalArgumentException("Protobuf 暂不支持消息类型: " + messageTypeEnum);
            }
        }

        // 普通请求 / 响应根据消息头中的编码类型反序列化。
        ProtocolMessageSerializerEnum serializerEnum = ProtocolMessageSerializerEnum.getEnumByKey(header.getSerializer());
        if (serializerEnum == null) {
            throw new RuntimeException("序列化消息的协议不存在");
        }
        Serializer serializer = SerializerFactory.getInstance(serializerEnum.getValue());
        switch (messageTypeEnum) {
            case REQUEST:
                RpcRequest request = serializer.deserialize(bodyBytes, RpcRequest.class);
                return new ProtocolMessage<>(header, request);
            case RESPONSE:
                RpcResponse response = serializer.deserialize(bodyBytes, RpcResponse.class);
                return new ProtocolMessage<>(header, response);
            default:
                throw new RuntimeException("暂不支持该消息类型");
        }
    }

}
