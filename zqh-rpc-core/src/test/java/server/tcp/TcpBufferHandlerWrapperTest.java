package server.tcp;

import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import org.junit.Assert;
import org.junit.Test;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.protobuf.ProtobufProtocolSupport;
import server.TcpServerHandler;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class TcpBufferHandlerWrapperTest {

    private static Buffer buildHeader(byte magic,
                                      byte version,
                                      byte type,
                                      byte serializer,
                                      byte status,
                                      int bodyLength,
                                      long requestId) {
        Buffer buffer = Buffer.buffer(ProtocolConstant.MESSAGE_HEADER_LENGTH);
        buffer.appendByte(magic);
        buffer.appendByte((byte) (((version & 0x0F) << 4) | (type & 0x0F)));
        buffer.appendByte(serializer);
        buffer.appendByte(status);
        buffer.appendInt(bodyLength);
        buffer.appendLong(requestId);
        return buffer;
    }

    @Test
    public void shouldRejectInvalidMagicImmediatelyWithoutWaitingForBody() {
        AtomicInteger callbackCount = new AtomicInteger();
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(buf -> callbackCount.incrementAndGet());

        // 即使 bodyLength 声称有 4MB，且尚未发送任何消息体，第 0 字节不是 0x01 就应立刻抛异常
        Buffer badHeader = buildHeader(
                (byte) 0x02,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                1001L);

        try {
            wrapper.handle(badHeader);
            Assert.fail("预期非法 magic 立刻抛出 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("magic"));
        }
        Assert.assertEquals(0, callbackCount.get());
    }

    @Test
    public void shouldRejectInvalidMagicBeforeValidatingBodyLength() {
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(buf -> {
        });

        // magic 非法且 bodyLength 也是非法负数，应先报 magic 非法而非 bodyLength 非法
        Buffer badHeader = buildHeader(
                (byte) 0x7F,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                -1,
                1002L);

        try {
            wrapper.handle(badHeader);
            Assert.fail("预期非法 magic 立刻抛出 IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("magic"));
        }
    }

    @Test
    public void shouldPassValidHeaderAndBody() {
        AtomicInteger callbackCount = new AtomicInteger();
        Buffer[] received = new Buffer[1];
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(buf -> {
            callbackCount.incrementAndGet();
            received[0] = buf;
        });

        byte[] payload = new byte[]{1, 2, 3, 4};
        Buffer frame = buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                payload.length,
                1003L).appendBytes(payload);

        wrapper.handle(frame);
        Assert.assertEquals(1, callbackCount.get());
        Assert.assertEquals(ProtocolConstant.MESSAGE_HEADER_LENGTH + payload.length, received[0].length());
    }

    @Test
    public void serverShouldDisconnectImmediatelyOnInvalidMagicWithoutBody() throws Exception {
        Vertx vertx = Vertx.vertx();
        NetServer server = vertx.createNetServer();
        NetClient client = vertx.createNetClient();
        try {
            TcpServerHandler serverHandler = new TcpServerHandler();
            server.connectHandler(serverHandler);
            CompletableFuture<Integer> portFuture = new CompletableFuture<>();
            server.listen(0, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    portFuture.complete(res.result().actualPort());
                } else {
                    portFuture.completeExceptionally(res.cause());
                }
            });
            int port = portFuture.get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> closedFuture = new CompletableFuture<>();
            CompletableFuture<NetSocket> socketFuture = new CompletableFuture<>();
            client.connect(port, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    NetSocket socket = res.result();
                    socket.closeHandler(v -> closedFuture.complete(null));
                    socketFuture.complete(socket);
                } else {
                    socketFuture.completeExceptionally(res.cause());
                }
            });
            NetSocket socket = socketFuture.get(5, TimeUnit.SECONDS);

            // 仅发送 16 字节非法 magic 头（声称 bodyLength=4MB），不发送消息体
            Buffer badHeader = buildHeader(
                    (byte) 0x55,
                    ProtocolConstant.PROTOCOL_VERSION,
                    (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    (byte) ProtocolMessageStatusEnum.OK.getValue(),
                    4 * 1024 * 1024,
                    2001L);
            socket.write(badHeader);

            // 服务端应立即断连，而不是阻塞等待 4MB 消息体
            closedFuture.get(3, TimeUnit.SECONDS);
        } finally {
            client.close();
            server.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void shouldRejectUnsupportedVersionImmediatelyWithoutWaitingForBody() {
        Assert.assertTrue(ProtocolConstant.SUPPORTED_PROTOCOL_VERSIONS.contains(ProtocolConstant.PROTOCOL_VERSION));
        Assert.assertEquals(1, ProtocolConstant.SUPPORTED_PROTOCOL_VERSIONS.size());

        AtomicInteger callbackCount = new AtomicInteger();
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(buf -> callbackCount.incrementAndGet());

        for (byte invalidVersion : new byte[]{0, 2, 15}) {
            Buffer badVersionHeader = buildHeader(
                    ProtocolConstant.PROTOCOL_MAGIC,
                    invalidVersion,
                    (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    (byte) ProtocolMessageStatusEnum.OK.getValue(),
                    4 * 1024 * 1024,
                    3001L + invalidVersion);
            try {
                wrapper.handle(badVersionHeader);
                Assert.fail("预期非法版本 " + invalidVersion + " 立刻抛出 IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                Assert.assertTrue(expected.getMessage().contains("版本"));
            }
        }
        Assert.assertEquals(0, callbackCount.get());
    }

    @Test
    public void serverShouldDisconnectImmediatelyOnUnsupportedVersionWithoutBody() throws Exception {
        Vertx vertx = Vertx.vertx();
        NetServer server = vertx.createNetServer();
        NetClient client = vertx.createNetClient();
        try {
            TcpServerHandler serverHandler = new TcpServerHandler();
            server.connectHandler(serverHandler);
            CompletableFuture<Integer> portFuture = new CompletableFuture<>();
            server.listen(0, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    portFuture.complete(res.result().actualPort());
                } else {
                    portFuture.completeExceptionally(res.cause());
                }
            });
            int port = portFuture.get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> closedFuture = new CompletableFuture<>();
            CompletableFuture<NetSocket> socketFuture = new CompletableFuture<>();
            client.connect(port, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    NetSocket socket = res.result();
                    socket.closeHandler(v -> closedFuture.complete(null));
                    socketFuture.complete(socket);
                } else {
                    socketFuture.completeExceptionally(res.cause());
                }
            });
            NetSocket socket = socketFuture.get(5, TimeUnit.SECONDS);

            // 仅发送 16 字节非法版本头（version=2, bodyLength=4MB），不发送消息体
            Buffer badVersionHeader = buildHeader(
                    ProtocolConstant.PROTOCOL_MAGIC,
                    (byte) 2,
                    (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    (byte) ProtocolMessageStatusEnum.OK.getValue(),
                    4 * 1024 * 1024,
                    3002L);
            socket.write(badVersionHeader);

            closedFuture.get(3, TimeUnit.SECONDS);
        } finally {
            client.close();
            server.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void shouldRejectInvalidEnumsOnHeaderBeforeBufferingBody() {
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(buf -> {
            Assert.fail("非法枚举头不应进入业务回调");
        });

        // 1. 非法消息类型枚举
        Buffer badType = buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) 15,
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4001L);
        assertHeaderRejected(wrapper, badType, "消息类型");

        // 2. 非法状态枚举
        Buffer badStatus = buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) 99,
                4 * 1024 * 1024,
                4002L);
        assertHeaderRejected(wrapper, badStatus, "消息状态");

        // 3. REQUEST 使用非法序列化器枚举
        Buffer badSerializer = buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) 99,
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4003L);
        assertHeaderRejected(wrapper, badSerializer, "序列化器");
    }

    @Test
    public void shouldEnforceEndpointRoleDirectionAndProtobufCombinationRules() {
        TcpBufferHandlerWrapper serverWrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.SERVER,
                buf -> Assert.fail("服务端非法帧不应进入回调"));

        // 服务端拒绝 RESPONSE 与 NEGOTIATE_ACK
        assertHeaderRejected(serverWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.RESPONSE.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4101L), "服务端拒绝");
        assertHeaderRejected(serverWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.NEGOTIATE_ACK.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4102L), "服务端拒绝");

        // Protobuf 组合规则：Protobuf Codec 不能与 NEGOTIATE / HEART_BEAT 组合
        assertHeaderRejected(serverWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.NEGOTIATE.getKey(),
                ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4103L), "Protobuf");
        assertHeaderRejected(serverWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.HEART_BEAT.getKey(),
                ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                0,
                4104L), "Protobuf");

        TcpBufferHandlerWrapper clientWrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.CLIENT,
                buf -> Assert.fail("客户端非法帧不应进入回调"));

        // 客户端拒绝 REQUEST、NEGOTIATE 以及 Protobuf RESPONSE
        assertHeaderRejected(clientWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4105L), "客户端拒绝");
        assertHeaderRejected(clientWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.RESPONSE.getKey(),
                ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4106L), "Protobuf");

        TcpBufferHandlerWrapper protobufClientWrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.PROTOBUF_CLIENT,
                buf -> Assert.fail("Protobuf 客户端非法帧不应进入回调"));

        // Protobuf 客户端拒绝非 RESPONSE 以及非 Protobuf RESPONSE
        assertHeaderRejected(protobufClientWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.REQUEST.getKey(),
                ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4107L), "Protobuf 客户端");
        assertHeaderRejected(protobufClientWrapper, buildHeader(
                ProtocolConstant.PROTOCOL_MAGIC,
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) ProtocolMessageTypeEnum.RESPONSE.getKey(),
                (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                (byte) ProtocolMessageStatusEnum.OK.getValue(),
                4 * 1024 * 1024,
                4108L), "Protobuf 客户端");
    }

    @Test
    public void serverShouldDisconnectImmediatelyOnResponseDirectionFrameWithoutBody() throws Exception {
        Vertx vertx = Vertx.vertx();
        NetServer server = vertx.createNetServer();
        NetClient client = vertx.createNetClient();
        try {
            TcpServerHandler serverHandler = new TcpServerHandler();
            server.connectHandler(serverHandler);
            CompletableFuture<Integer> portFuture = new CompletableFuture<>();
            server.listen(0, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    portFuture.complete(res.result().actualPort());
                } else {
                    portFuture.completeExceptionally(res.cause());
                }
            });
            int port = portFuture.get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> closedFuture = new CompletableFuture<>();
            CompletableFuture<NetSocket> socketFuture = new CompletableFuture<>();
            client.connect(port, "127.0.0.1", res -> {
                if (res.succeeded()) {
                    NetSocket socket = res.result();
                    socket.closeHandler(v -> closedFuture.complete(null));
                    socketFuture.complete(socket);
                } else {
                    socketFuture.completeExceptionally(res.cause());
                }
            });
            NetSocket socket = socketFuture.get(5, TimeUnit.SECONDS);

            // 客户端向服务端发送 RESPONSE 方向帧（声称 bodyLength=4MB），不发送消息体
            Buffer responseHeader = buildHeader(
                    ProtocolConstant.PROTOCOL_MAGIC,
                    ProtocolConstant.PROTOCOL_VERSION,
                    (byte) ProtocolMessageTypeEnum.RESPONSE.getKey(),
                    (byte) ProtocolMessageSerializerEnum.JDK.getKey(),
                    (byte) ProtocolMessageStatusEnum.OK.getValue(),
                    4 * 1024 * 1024,
                    4201L);
            socket.write(responseHeader);

            closedFuture.get(3, TimeUnit.SECONDS);
        } finally {
            client.close();
            server.close();
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private static void assertHeaderRejected(TcpBufferHandlerWrapper wrapper,
                                             Buffer header,
                                             String expectedMessagePart) {
        try {
            wrapper.handle(header);
            Assert.fail("预期非法协议头抛出 IllegalArgumentException, expected=" + expectedMessagePart);
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(
                    "异常信息不匹配: " + expected.getMessage(),
                    expected.getMessage().contains(expectedMessagePart));
        }
    }
}
