package server.tcp;

import com.google.protobuf.StringValue;
import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationResponse;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.generated.RpcResponseEnvelope;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 验证客户端在收到已超时/无匹配 requestId 的迟到响应帧时，
 * 仅解析 16B Header 即丢弃该帧，跳过 Body 反序列化，既不浪费 CPU/GC 也不破坏长连接。
 */
public class ClientOrphanResponseDiscardTest {

    private Vertx vertx;
    private NetServer netServer;
    private RpcConfig originalConfig;

    @Before
    public void setUp() {
        originalConfig = RpcApplication.getRpcConfig();
        vertx = Vertx.vertx();
        VertxTcpClient.clearConnections();
        VertxProtobufClient.clearConnections();
    }

    @After
    public void tearDown() throws Exception {
        VertxTcpClient.clearConnections();
        VertxProtobufClient.clearConnections();
        if (netServer != null) {
            netServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (vertx != null) {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (originalConfig != null) {
            RpcApplication.init(originalConfig);
        }
    }

    @Test
    public void tcpClientShouldSkipBodyDeserializationForTimedOutResponse() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setSerializer("jdk");
        config.setSupportedSerializers(Collections.singletonList("jdk"));
        config.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        config.setRequestTimeoutMillis(120L);
        RpcApplication.init(config);

        AtomicInteger requestCount = new AtomicInteger();
        CompletableFuture<Void> lateCorruptedSent = new CompletableFuture<>();
        netServer = vertx.createNetServer().connectHandler(socket ->
                socket.handler(new TcpBufferHandlerWrapper(ProtocolEndpointRole.SERVER, buffer -> {
                    try {
                        ProtocolMessage.Header reqHeader = ProtocolMessageDecoder.decodeHeader(buffer);
                        ProtocolMessageTypeEnum type = ProtocolMessageTypeEnum.getEnumByKey(reqHeader.getType());
                        if (type == ProtocolMessageTypeEnum.NEGOTIATE) {
                            ProtocolNegotiationResponse ack = new ProtocolNegotiationResponse(
                                    true,
                                    ProtocolConstant.PROTOCOL_VERSION,
                                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                                    "ok");
                            ProtocolMessage.Header ackHeader = new ProtocolMessage.Header();
                            ackHeader.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
                            ackHeader.setVersion(ProtocolConstant.PROTOCOL_VERSION);
                            ackHeader.setSerializer((byte) ProtocolMessageSerializerEnum.JDK.getKey());
                            ackHeader.setType((byte) ProtocolMessageTypeEnum.NEGOTIATE_ACK.getKey());
                            ackHeader.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
                            ackHeader.setRequestId(reqHeader.getRequestId());
                            socket.write(ProtocolMessageEncoder.encode(new ProtocolMessage<>(ackHeader, ack)));
                            return;
                        }
                        int seq = requestCount.incrementAndGet();
                        if (seq == 1) {
                            // 模拟下游变慢导致客户端超时后再回包，且 Body 为故意损坏的不可反序列化字节
                            vertx.setTimer(250L, ignored -> {
                                byte[] corruptedBody = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x01, 0x02, 0x03};
                                Buffer frame = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH + corruptedBody.length);
                                frame.appendByte(ProtocolConstant.PROTOCOL_MAGIC);
                                frame.appendByte((byte) ((ProtocolConstant.PROTOCOL_VERSION << 4)
                                        | ProtocolMessageTypeEnum.RESPONSE.getKey()));
                                frame.appendByte((byte) ProtocolMessageSerializerEnum.JDK.getKey());
                                frame.appendByte((byte) ProtocolMessageStatusEnum.OK.getValue());
                                frame.appendInt(corruptedBody.length);
                                frame.appendLong(reqHeader.getRequestId());
                                frame.appendBytes(corruptedBody);
                                socket.write(frame, res -> lateCorruptedSent.complete(null));
                            });
                            return;
                        }
                        RpcResponse response = RpcResponse.builder()
                                .data("ok-after-discard")
                                .dataType(String.class)
                                .message("ok")
                                .build();
                        ProtocolMessage.Header respHeader = new ProtocolMessage.Header();
                        respHeader.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
                        respHeader.setVersion(ProtocolConstant.PROTOCOL_VERSION);
                        respHeader.setSerializer((byte) ProtocolMessageSerializerEnum.JDK.getKey());
                        respHeader.setType((byte) ProtocolMessageTypeEnum.RESPONSE.getKey());
                        respHeader.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
                        respHeader.setRequestId(reqHeader.getRequestId());
                        socket.write(ProtocolMessageEncoder.encode(new ProtocolMessage<>(respHeader, response)));
                    } catch (Exception e) {
                        socket.close();
                    }
                })));
        int port = startServer();

        ServiceMetaInfo meta = new ServiceMetaInfo();
        meta.setServiceHost("127.0.0.1");
        meta.setServicePort(port);
        meta.setSupportedSerializers(Collections.singletonList("jdk"));
        meta.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));

        RpcRequest request = RpcRequest.builder()
                .serviceName("demo")
                .methodName("echo")
                .parameterTypes(new Class[]{String.class})
                .args(new Object[]{"hello"})
                .build();

        // 第 1 次请求超时，pendingRequests 中移除该 requestId
        try {
            VertxTcpClient.doRequest(request, meta);
            Assert.fail("预期第 1 次请求超时");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof TimeoutException);
        }

        // 等待服务端将迟到的损坏 Body 帧发出并被客户端处理
        lateCorruptedSent.get(3, TimeUnit.SECONDS);
        Thread.sleep(100L);

        // 若客户端尝试反序列化损坏 Body 会抛异常并断连；跳过反序列化后长连接依然保持完好并复用
        Assert.assertEquals(1, VertxTcpClient.getConnectionCount());
        RpcResponse secondResponse = VertxTcpClient.doRequest(request, meta);
        Assert.assertEquals("ok-after-discard", secondResponse.getData());
        Assert.assertEquals(1, VertxTcpClient.getConnectionCount());
    }

    @Test
    public void protobufClientShouldSkipBodyDeserializationForTimedOutResponse() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setRequestTimeoutMillis(120L);
        RpcApplication.init(config);

        AtomicInteger requestCount = new AtomicInteger();
        CompletableFuture<Void> lateCorruptedSent = new CompletableFuture<>();
        netServer = vertx.createNetServer().connectHandler(socket ->
                socket.handler(new TcpBufferHandlerWrapper(ProtocolEndpointRole.SERVER, buffer -> {
                    try {
                        ProtocolMessage.Header reqHeader = ProtocolMessageDecoder.decodeHeader(buffer);
                        int seq = requestCount.incrementAndGet();
                        if (seq == 1) {
                            vertx.setTimer(250L, ignored -> {
                                // 非法 Protobuf wire bytes（截断的 varint / 无效 wire type）
                                byte[] corruptedProtobuf = new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
                                Buffer frame = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH + corruptedProtobuf.length);
                                frame.appendByte(ProtocolConstant.PROTOCOL_MAGIC);
                                frame.appendByte((byte) ((ProtocolConstant.PROTOCOL_VERSION << 4)
                                        | ProtocolMessageTypeEnum.RESPONSE.getKey()));
                                frame.appendByte(ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID);
                                frame.appendByte((byte) ProtocolMessageStatusEnum.OK.getValue());
                                frame.appendInt(corruptedProtobuf.length);
                                frame.appendLong(reqHeader.getRequestId());
                                frame.appendBytes(corruptedProtobuf);
                                socket.write(frame, res -> lateCorruptedSent.complete(null));
                            });
                            return;
                        }
                        StringValue payload = StringValue.of("pb-ok-after-discard");
                        RpcResponseEnvelope envelope = RpcResponseEnvelope.newBuilder()
                                .setStatus(RpcResponseEnvelope.Status.OK)
                                .setMessage("ok")
                                .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                                .setResponseType(StringValue.getDescriptor().getFullName())
                                .setPayload(payload.toByteString())
                                .build();
                        ProtocolMessage.Header respHeader = new ProtocolMessage.Header();
                        respHeader.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
                        respHeader.setVersion(ProtocolConstant.PROTOCOL_VERSION);
                        respHeader.setSerializer(ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID);
                        respHeader.setType((byte) ProtocolMessageTypeEnum.RESPONSE.getKey());
                        respHeader.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
                        respHeader.setRequestId(reqHeader.getRequestId());
                        socket.write(ProtocolMessageEncoder.encode(new ProtocolMessage<>(respHeader, envelope)));
                    } catch (Exception e) {
                        socket.close();
                    }
                })));
        int port = startServer();

        ServiceMetaInfo meta = new ServiceMetaInfo();
        meta.setServiceHost("127.0.0.1");
        meta.setServicePort(port);
        ProtobufProtocolSupport.applyProviderCapabilities(meta);

        // 第 1 次 Protobuf 请求超时
        try {
            VertxProtobufClient.doRequest(
                    meta, "demo.Echo", "Echo", StringValue.of("first"), StringValue.getDefaultInstance());
            Assert.fail("预期第 1 次 Protobuf 请求超时");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof TimeoutException);
        }

        // 等待迟到的损坏 Protobuf 帧发出并被客户端忽略
        lateCorruptedSent.get(3, TimeUnit.SECONDS);
        Thread.sleep(100L);

        // 连接应保持复用，第 2 次请求正常成功
        Assert.assertEquals(1, VertxProtobufClient.getConnectionCount());
        StringValue second = VertxProtobufClient.doRequest(
                meta, "demo.Echo", "Echo", StringValue.of("second"), StringValue.getDefaultInstance());
        Assert.assertEquals("pb-ok-after-discard", second.getValue());
        Assert.assertEquals(1, VertxProtobufClient.getConnectionCount());
    }

    private int startServer() throws Exception {
        CompletableFuture<Integer> portFuture = new CompletableFuture<>();
        netServer.listen(0, "127.0.0.1", res -> {
            if (res.succeeded()) {
                portFuture.complete(res.result().actualPort());
            } else {
                portFuture.completeExceptionally(res.cause());
            }
        });
        return portFuture.get(5, TimeUnit.SECONDS);
    }
}
