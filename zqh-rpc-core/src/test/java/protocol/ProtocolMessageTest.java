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
        ProtocolMessage<?> message = ProtocolMessageDecoder.decode(encodeBuffer);
        Assert.assertNotNull(message);
        Assert.assertEquals(
                encodeBuffer.length() - ProtocolConstant.MESSAGE_HEADER_LENGTH,
                protocolMessage.getHeader().getBodyLength());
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
