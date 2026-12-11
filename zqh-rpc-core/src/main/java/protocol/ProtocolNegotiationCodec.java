package protocol;

import io.vertx.core.buffer.Buffer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 握手消息的跨语言固定二进制编码。
 *
 * <p>Request: versionCount(1) + versions(N) + serializerCount(1) + serializers(N)</p>
 * <p>Response: accepted(1) + version(1) + serializer(1) + messageLength(2) + UTF-8 message</p>
 */
public final class ProtocolNegotiationCodec {

    private ProtocolNegotiationCodec() {
    }

    public static byte[] encodeRequest(ProtocolNegotiationRequest request) {
        List<Byte> versions = safeList(request == null ? null : request.getProtocolVersions());
        List<Byte> serializers = safeList(request == null ? null : request.getSerializers());
        validateByteCount(versions.size(), "protocolVersions");
        validateByteCount(serializers.size(), "serializers");

        Buffer buffer = Buffer.buffer();
        buffer.appendByte((byte) versions.size());
        for (Byte version : versions) {
            buffer.appendByte(version);
        }
        buffer.appendByte((byte) serializers.size());
        for (Byte serializer : serializers) {
            buffer.appendByte(serializer);
        }
        return buffer.getBytes();
    }

    public static ProtocolNegotiationRequest decodeRequest(byte[] bytes) {
        Buffer buffer = Buffer.buffer(bytes);
        int offset = 0;
        ensureReadable(buffer, offset, 1);
        int versionCount = Byte.toUnsignedInt(buffer.getByte(offset++));
        ensureReadable(buffer, offset, versionCount + 1);
        List<Byte> versions = new ArrayList<>(versionCount);
        for (int i = 0; i < versionCount; i++) {
            versions.add(buffer.getByte(offset++));
        }

        int serializerCount = Byte.toUnsignedInt(buffer.getByte(offset++));
        ensureReadable(buffer, offset, serializerCount);
        List<Byte> serializers = new ArrayList<>(serializerCount);
        for (int i = 0; i < serializerCount; i++) {
            serializers.add(buffer.getByte(offset++));
        }
        if (offset != buffer.length()) {
            throw new IllegalArgumentException("协商请求包含多余字节");
        }
        return new ProtocolNegotiationRequest(versions, serializers);
    }

    public static byte[] encodeResponse(ProtocolNegotiationResponse response) {
        if (response == null) {
            throw new IllegalArgumentException("协商响应不能为 null");
        }
        byte[] messageBytes = response.getMessage() == null
                ? new byte[0]
                : response.getMessage().getBytes(StandardCharsets.UTF_8);
        if (messageBytes.length > 0xffff) {
            throw new IllegalArgumentException("协商响应信息过长");
        }
        Buffer buffer = Buffer.buffer();
        buffer.appendByte(response.isAccepted() ? (byte) 1 : (byte) 0);
        buffer.appendByte(response.getProtocolVersion());
        buffer.appendByte(response.getSerializer());
        buffer.appendUnsignedShort(messageBytes.length);
        buffer.appendBytes(messageBytes);
        return buffer.getBytes();
    }

    public static ProtocolNegotiationResponse decodeResponse(byte[] bytes) {
        Buffer buffer = Buffer.buffer(bytes);
        ensureReadable(buffer, 0, 5);
        boolean accepted = buffer.getByte(0) == 1;
        byte version = buffer.getByte(1);
        byte serializer = buffer.getByte(2);
        int messageLength = buffer.getUnsignedShort(3);
        ensureReadable(buffer, 5, messageLength);
        if (5 + messageLength != buffer.length()) {
            throw new IllegalArgumentException("协商响应长度非法");
        }
        String message = new String(buffer.getBytes(5, 5 + messageLength), StandardCharsets.UTF_8);
        return new ProtocolNegotiationResponse(accepted, version, serializer, message);
    }

    private static List<Byte> safeList(List<Byte> values) {
        return values == null ? Collections.<Byte>emptyList() : values;
    }

    private static void validateByteCount(int count, String field) {
        if (count > 0xff) {
            throw new IllegalArgumentException(field + " 数量不能超过 255");
        }
    }

    private static void ensureReadable(Buffer buffer, int offset, int length) {
        if (offset < 0 || length < 0 || offset + length > buffer.length()) {
            throw new IllegalArgumentException("协商消息长度非法");
        }
    }
}
