package server;

import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import model.RpcResponse;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import protocol.ProtocolConstant;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationRequest;
import protocol.ProtocolNegotiationResponse;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.generated.RpcResponseEnvelope;
import server.tcp.TcpBufferHandlerWrapper;

import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * 验证服务端在优雅下线排空期间（SERVER_DRAINING）或能力不匹配时（BAD_REQUEST），
 * 仅解析 16B Header 即零反序列化快速回复（即使 Body 是损坏字节也不会触发反序列化异常）。
 */
public class TcpServerHandlerFastRejectTest {

    private Vertx vertx;
    private NetServer netServer;
    private NetClient netClient;
    private TcpServerHandler serverHandler;
    private RpcConfig originalConfig;
    private int port;

    @Before
    public void setUp() throws Exception {
        originalConfig = RpcApplication.getRpcConfig();
        RpcConfig config = new RpcConfig();
        config.setSerializer("json");
        config.setSupportedSerializers(Collections.singletonList("json"));
        config.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        RpcApplication.init(config);

        vertx = Vertx.vertx();
        netClient = vertx.createNetClient();
        serverHandler = new TcpServerHandler();
        netServer = vertx.createNetServer().connectHandler(serverHandler);

        CompletableFuture<Integer> portFuture = new CompletableFuture<>();
        netServer.listen(0, "127.0.0.1", res -> {
            if (res.succeeded()) {
                portFuture.complete(res.result().actualPort());
            } else {
                portFuture.completeExceptionally(res.cause());
            }
        });
        port = portFuture.get(5, TimeUnit.SECONDS);
    }

    @After
    public void tearDown() throws Exception {
        if (netClient != null) {
            netClient.close();
        }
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
    public void shouldReplyServerDrainingWithoutDeserializingJavaRequestBody() throws Exception {
        serverHandler.beginDraining();

        BlockingQueue<ProtocolMessage<?>> responses = new LinkedBlockingQueue<>();
        NetSocket socket = connectAndListen(responses);
        try {
            byte[] corruptedBody = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x11, 0x22, 0x33};
            Buffer frame = buildRawRequestFrame(
                    (byte) ProtocolMessageSerializerEnum.JSON.getKey(),
                    5001L,
                    corruptedBody);
            socket.write(frame);

            ProtocolMessage<?> response = responses.poll(3, TimeUnit.SECONDS);
            Assert.assertNotNull(response);
            Assert.assertEquals(5001L, response.getHeader().getRequestId());
            Assert.assertEquals(
                    (byte) ProtocolMessageStatusEnum.SERVER_DRAINING.getValue(),
                    response.getHeader().getStatus());
            Assert.assertTrue(response.getBody() instanceof RpcResponse);
            Assert.assertEquals(1L, serverHandler.getRejectedDuringDrainCount());
        } finally {
            socket.close();
        }
    }

    @Test
    public void shouldReplyServerDrainingWithoutDeserializingProtobufRequestBody() throws Exception {
        serverHandler.beginDraining();

        BlockingQueue<ProtocolMessage<?>> responses = new LinkedBlockingQueue<>();
        NetSocket socket = connectAndListen(responses);
        try {
            byte[] corruptedProtobuf = new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
            Buffer frame = buildRawRequestFrame(
                    ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                    5002L,
                    corruptedProtobuf);
            socket.write(frame);

            ProtocolMessage<?> response = responses.poll(3, TimeUnit.SECONDS);
            Assert.assertNotNull(response);
            Assert.assertEquals(5002L, response.getHeader().getRequestId());
            Assert.assertEquals(
                    (byte) ProtocolMessageStatusEnum.SERVER_DRAINING.getValue(),
                    response.getHeader().getStatus());
            Assert.assertTrue(response.getBody() instanceof RpcResponseEnvelope);
            RpcResponseEnvelope envelope = (RpcResponseEnvelope) response.getBody();
            Assert.assertEquals(RpcResponseEnvelope.Status.SERVER_DRAINING, envelope.getStatus());
            Assert.assertEquals(1L, serverHandler.getRejectedDuringDrainCount());
        } finally {
            socket.close();
        }
    }

    @Test
    public void shouldReplyBadRequestWithoutDeserializingBodyWhenCapabilityMismatches() throws Exception {
        BlockingQueue<ProtocolMessage<?>> responses = new LinkedBlockingQueue<>();
        NetSocket socket = connectAndListen(responses);
        try {
            // 1. 未握手时直接发送服务端不支持的 JDK 序列化请求（且 Body 为损坏字节）
            byte[] corruptedBody = new byte[]{(byte) 0xFF, (byte) 0xFE, 0x01, 0x02};
            Buffer unnegotiatedMismatch = buildRawRequestFrame(
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    5003L,
                    corruptedBody);
            socket.write(unnegotiatedMismatch);

            ProtocolMessage<?> firstResp = responses.poll(3, TimeUnit.SECONDS);
            Assert.assertNotNull(firstResp);
            Assert.assertEquals(5003L, firstResp.getHeader().getRequestId());
            Assert.assertEquals(
                    (byte) ProtocolMessageStatusEnum.BAD_REQUEST.getValue(),
                    firstResp.getHeader().getStatus());
            Assert.assertTrue(firstResp.getBody() instanceof RpcResponse);

            // 2. 先正常协商 JSON，再发送 JDK 序列化请求（且 Body 为损坏字节）
            ProtocolMessage.Header negHeader = new ProtocolMessage.Header();
            negHeader.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
            negHeader.setVersion(ProtocolConstant.PROTOCOL_VERSION);
            negHeader.setSerializer((byte) 0);
            negHeader.setType((byte) ProtocolMessageTypeEnum.NEGOTIATE.getKey());
            negHeader.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
            negHeader.setRequestId(5004L);
            ProtocolNegotiationRequest negReq = new ProtocolNegotiationRequest(
                    Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION),
                    Collections.singletonList((byte) ProtocolMessageSerializerEnum.JSON.getKey()));
            socket.write(ProtocolMessageEncoder.encode(new ProtocolMessage<>(negHeader, negReq)));

            ProtocolMessage<?> ack = responses.poll(3, TimeUnit.SECONDS);
            Assert.assertNotNull(ack);
            Assert.assertTrue(ack.getBody() instanceof ProtocolNegotiationResponse);
            Assert.assertTrue(((ProtocolNegotiationResponse) ack.getBody()).isAccepted());

            Buffer negotiatedMismatch = buildRawRequestFrame(
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    5005L,
                    corruptedBody);
            socket.write(negotiatedMismatch);

            ProtocolMessage<?> secondResp = responses.poll(3, TimeUnit.SECONDS);
            Assert.assertNotNull(secondResp);
            Assert.assertEquals(5005L, secondResp.getHeader().getRequestId());
            Assert.assertEquals(
                    (byte) ProtocolMessageSerializerEnum.JSON.getKey(),
                    secondResp.getHeader().getSerializer());
            Assert.assertEquals(
                    (byte) ProtocolMessageStatusEnum.BAD_REQUEST.getValue(),
                    secondResp.getHeader().getStatus());
            Assert.assertTrue(secondResp.getBody() instanceof RpcResponse);
        } finally {
            socket.close();
        }
    }

    private NetSocket connectAndListen(BlockingQueue<ProtocolMessage<?>> responses) throws Exception {
        CompletableFuture<NetSocket> socketFuture = new CompletableFuture<>();
        netClient.connect(port, "127.0.0.1", res -> {
            if (res.succeeded()) {
                NetSocket socket = res.result();
                socket.handler(new TcpBufferHandlerWrapper(buf -> {
                    try {
                        responses.offer(ProtocolMessageDecoder.decode(buf));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
                socketFuture.complete(socket);
            } else {
                socketFuture.completeExceptionally(res.cause());
            }
        });
        return socketFuture.get(5, TimeUnit.SECONDS);
    }

    private static Buffer buildRawRequestFrame(byte serializer, long requestId, byte[] rawBody) {
        Buffer frame = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH + rawBody.length);
        frame.appendByte(ProtocolConstant.PROTOCOL_MAGIC);
        frame.appendByte((byte) ((ProtocolConstant.PROTOCOL_VERSION << 4)
                | ProtocolMessageTypeEnum.REQUEST.getKey()));
        frame.appendByte(serializer);
        frame.appendByte((byte) ProtocolMessageStatusEnum.OK.getValue());
        frame.appendInt(rawBody.length);
        frame.appendLong(requestId);
        frame.appendBytes(rawBody);
        return frame;
    }
}
