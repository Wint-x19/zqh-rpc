package protocol;

import java.io.IOException;

/**
 * 业务消息体（REQUEST / RESPONSE）编解码策略，按消息头中的 serializer/codec 字节路由。
 */
public interface PayloadBodyCodec {

    boolean supports(byte serializerId);

    byte[] encode(ProtocolMessage.Header header,
                  ProtocolMessageTypeEnum messageType,
                  Object body) throws IOException;

    Object decode(ProtocolMessage.Header header,
                  ProtocolMessageTypeEnum messageType,
                  byte[] bodyBytes) throws IOException;
}
