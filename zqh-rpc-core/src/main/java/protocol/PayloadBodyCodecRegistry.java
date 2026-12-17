package protocol;

import com.google.protobuf.MessageLite;
import model.RpcRequest;
import model.RpcResponse;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.generated.RpcRequestEnvelope;
import protocol.protobuf.generated.RpcResponseEnvelope;
import serializer.Serializer;
import serializer.SerializerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * 按消息头 serializer/codec 字段解析对应的业务消息体编解码策略。
 */
final class PayloadBodyCodecRegistry {

    private static final List<PayloadBodyCodec> CODECS = Collections.unmodifiableList(Arrays.asList(
            new ProtobufEnvelopeBodyCodec(),
            new JavaSerializerBodyCodec()));

    private PayloadBodyCodecRegistry() {
    }

    static PayloadBodyCodec resolve(byte serializerId) {
        for (PayloadBodyCodec codec : CODECS) {
            if (codec.supports(serializerId)) {
                return codec;
            }
        }
        throw new RuntimeException("序列化消息的协议不存在: " + serializerId);
    }

    private static final class ProtobufEnvelopeBodyCodec implements PayloadBodyCodec {

        @Override
        public boolean supports(byte serializerId) {
            return serializerId == ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID;
        }

        @Override
        public byte[] encode(ProtocolMessage.Header header,
                             ProtocolMessageTypeEnum messageType,
                             Object body) {
            if (messageType != ProtocolMessageTypeEnum.REQUEST
                    && messageType != ProtocolMessageTypeEnum.RESPONSE) {
                throw new IllegalArgumentException("Protobuf 协议仅支持 REQUEST/RESPONSE 消息类型: " + messageType);
            }
            if (!(body instanceof MessageLite)) {
                throw new IllegalArgumentException("Protobuf 消息体必须是 MessageLite");
            }
            return ((MessageLite) body).toByteArray();
        }

        @Override
        public Object decode(ProtocolMessage.Header header,
                             ProtocolMessageTypeEnum messageType,
                             byte[] bodyBytes) throws IOException {
            switch (messageType) {
                case REQUEST:
                    return RpcRequestEnvelope.parseFrom(bodyBytes);
                case RESPONSE:
                    return RpcResponseEnvelope.parseFrom(bodyBytes);
                default:
                    throw new IllegalArgumentException("Protobuf 暂不支持消息类型: " + messageType);
            }
        }
    }

    private static final class JavaSerializerBodyCodec implements PayloadBodyCodec {

        @Override
        public boolean supports(byte serializerId) {
            return ProtocolMessageSerializerEnum.getEnumByKey(serializerId) != null;
        }

        @Override
        public byte[] encode(ProtocolMessage.Header header,
                             ProtocolMessageTypeEnum messageType,
                             Object body) throws IOException {
            ProtocolMessageSerializerEnum serializerEnum =
                    ProtocolMessageSerializerEnum.getEnumByKey(header.getSerializer());
            if (serializerEnum == null) {
                throw new RuntimeException("序列化协议不存在");
            }
            Serializer serializer = SerializerFactory.getInstance(serializerEnum.getValue());
            return body == null ? new byte[0] : serializer.serialize(body);
        }

        @Override
        public Object decode(ProtocolMessage.Header header,
                             ProtocolMessageTypeEnum messageType,
                             byte[] bodyBytes) throws IOException {
            ProtocolMessageSerializerEnum serializerEnum =
                    ProtocolMessageSerializerEnum.getEnumByKey(header.getSerializer());
            if (serializerEnum == null) {
                throw new RuntimeException("序列化消息的协议不存在");
            }
            Serializer serializer = SerializerFactory.getInstance(serializerEnum.getValue());
            switch (messageType) {
                case REQUEST:
                    return serializer.deserialize(bodyBytes, RpcRequest.class);
                case RESPONSE:
                    return serializer.deserialize(bodyBytes, RpcResponse.class);
                default:
                    throw new RuntimeException("暂不支持该消息类型");
            }
        }
    }
}
