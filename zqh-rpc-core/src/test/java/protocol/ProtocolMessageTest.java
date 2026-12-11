package protocol;

import constant.RpcConstant;
import junit.framework.TestCase;

import cn.hutool.core.util.IdUtil;

import io.vertx.core.buffer.Buffer;
import model.RpcRequest;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;

public class ProtocolMessageTest {

    @Test
    public void testEncodeAndDecode() throws IOException {
        // 构造消息
        ProtocolMessage<RpcRequest> protocolMessage = new ProtocolMessage<>();
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(ProtocolConstant.PROTOCOL_VERSION);
        header.setSerializer((byte) ProtocolMessageSerializerEnum.JDK.getKey());
        header.setType((byte) ProtocolMessageTypeEnum.REQUEST.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(IdUtil.getSnowflakeNextId());
        header.setBodyLength(0);
        RpcRequest rpcRequest = new RpcRequest();
        rpcRequest.setServiceName("myService");
        rpcRequest.setMethodName("myMethod");
        rpcRequest.setServiceVersion(RpcConstant.DEFAULT_SERVICE_VERSION);
        rpcRequest.setParameterTypes(new Class[]{String.class});
        rpcRequest.setArgs(new Object[]{"aaa", "bbb"});
        protocolMessage.setHeader(header);
        protocolMessage.setBody(rpcRequest);

        Buffer encodeBuffer = ProtocolMessageEncoder.encode(protocolMessage);
        Assert.assertEquals(ProtocolConstant.PROTOCOL_MAGIC, encodeBuffer.getByte(0));
        byte expectedVersionAndType = (byte) ((ProtocolConstant.PROTOCOL_VERSION << 4)
                | ProtocolMessageTypeEnum.REQUEST.getKey());
        Assert.assertEquals(expectedVersionAndType, encodeBuffer.getByte(1));
        Assert.assertEquals((byte) ProtocolMessageSerializerEnum.JDK.getKey(), encodeBuffer.getByte(2));
        Assert.assertEquals((byte) ProtocolMessageStatusEnum.OK.getValue(), encodeBuffer.getByte(3));
        Assert.assertEquals(
                encodeBuffer.length() - ProtocolConstant.MESSAGE_HEADER_LENGTH,
                encodeBuffer.getInt(ProtocolConstant.BODY_LENGTH_OFFSET));
        Assert.assertEquals(
                header.getRequestId(),
                encodeBuffer.getLong(ProtocolConstant.REQUEST_ID_OFFSET));

        ProtocolMessage<?> message = ProtocolMessageDecoder.decode(encodeBuffer);
        Assert.assertNotNull(message);
        Assert.assertEquals(ProtocolConstant.PROTOCOL_VERSION, message.getHeader().getVersion());
        Assert.assertEquals((byte) ProtocolMessageTypeEnum.REQUEST.getKey(), message.getHeader().getType());
        Assert.assertEquals(header.getRequestId(), message.getHeader().getRequestId());
        Assert.assertEquals(
                encodeBuffer.length() - ProtocolConstant.MESSAGE_HEADER_LENGTH,
                protocolMessage.getHeader().getBodyLength());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectUnsupportedProtocolVersionOnEncode() throws IOException {
        ProtocolMessage<RpcRequest> protocolMessage = new ProtocolMessage<>();
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion((byte) 2);
        header.setSerializer((byte) ProtocolMessageSerializerEnum.JDK.getKey());
        header.setType((byte) ProtocolMessageTypeEnum.REQUEST.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(1L);
        protocolMessage.setHeader(header);
        protocolMessage.setBody(new RpcRequest());

        ProtocolMessageEncoder.encode(protocolMessage);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectUnsupportedProtocolVersionOnDecode() throws IOException {
        Buffer buffer = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH);
        buffer.appendByte(ProtocolConstant.PROTOCOL_MAGIC);
        buffer.appendByte((byte) ((2 << 4) | ProtocolMessageTypeEnum.HEART_BEAT.getKey()));
        buffer.appendByte((byte) ProtocolMessageSerializerEnum.JDK.getKey());
        buffer.appendByte((byte) ProtocolMessageStatusEnum.OK.getValue());
        buffer.appendInt(0);
        buffer.appendLong(1L);

        ProtocolMessageDecoder.decode(buffer);
    }

    @Test
    public void testDecodeHeaderSkipsCorruptedBodyDeserialization() {
        byte[] corruptedBody = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x11, 0x22, 0x33};
        Buffer buffer = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH + corruptedBody.length);
        buffer.appendByte(ProtocolConstant.PROTOCOL_MAGIC);
        buffer.appendByte((byte) ((ProtocolConstant.PROTOCOL_VERSION << 4)
                | ProtocolMessageTypeEnum.RESPONSE.getKey()));
        buffer.appendByte((byte) ProtocolMessageSerializerEnum.JDK.getKey());
        buffer.appendByte((byte) ProtocolMessageStatusEnum.OK.getValue());
        buffer.appendInt(corruptedBody.length);
        buffer.appendLong(987654321L);
        buffer.appendBytes(corruptedBody);

        ProtocolMessage.Header header = ProtocolMessageDecoder.decodeHeader(buffer);
        Assert.assertEquals(ProtocolConstant.PROTOCOL_MAGIC, header.getMagic());
        Assert.assertEquals(ProtocolConstant.PROTOCOL_VERSION, header.getVersion());
        Assert.assertEquals((byte) ProtocolMessageTypeEnum.RESPONSE.getKey(), header.getType());
        Assert.assertEquals((byte) ProtocolMessageSerializerEnum.JDK.getKey(), header.getSerializer());
        Assert.assertEquals((byte) ProtocolMessageStatusEnum.OK.getValue(), header.getStatus());
        Assert.assertEquals(corruptedBody.length, header.getBodyLength());
        Assert.assertEquals(987654321L, header.getRequestId());
    }

    @Test
    public void testNegotiationEncodeAndDecodeWithoutBusinessSerializer() throws IOException {
        ProtocolMessage<ProtocolNegotiationRequest> protocolMessage = new ProtocolMessage<>();
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(ProtocolConstant.PROTOCOL_VERSION);
        header.setSerializer((byte) 127);
        header.setType((byte) ProtocolMessageTypeEnum.NEGOTIATE.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(100L);
        protocolMessage.setHeader(header);
        protocolMessage.setBody(new ProtocolNegotiationRequest(
                Arrays.asList((byte) 1, (byte) 2),
                Arrays.asList((byte) 1, (byte) 3)));

        ProtocolMessage<?> decoded = ProtocolMessageDecoder.decode(
                ProtocolMessageEncoder.encode(protocolMessage));

        Assert.assertTrue(decoded.getBody() instanceof ProtocolNegotiationRequest);
        ProtocolNegotiationRequest request = (ProtocolNegotiationRequest) decoded.getBody();
        Assert.assertEquals(Arrays.asList((byte) 1, (byte) 2), request.getProtocolVersions());
        Assert.assertEquals(Arrays.asList((byte) 1, (byte) 3), request.getSerializers());
        Assert.assertEquals(100L, decoded.getHeader().getRequestId());
    }

}
