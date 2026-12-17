package server.tcp;

import circuitbreaker.CircuitBreakerManager;
import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetServer;
import lifecycle.ServerDrainingException;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import protocol.ProtocolConstant;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationResponse;
import filter.consumer.ConsumerFilterContext;
import filter.consumer.ConsumerFilterPipeline;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import registry.LocalRegistry;
import retry.NoRetryStrategy;
import server.TcpServerHandler;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

public class VertxTcpClientIntegrationTest {

    private Vertx serverVertx;
    private NetServer netServer;
    private NetServer rejectingNetServer;
    private NetServer silentNetServer;
    private TcpServerHandler tcpServerHandler;

    @Before
    public void setUp() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setSerializer("jdk");
        config.setSupportedSerializers(Arrays.asList("jdk", "json"));
        config.setSupportedProtocolVersions(
                Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        config.setRequestTimeoutMillis(150L);
        Field configField = RpcApplication.class.getDeclaredField("rpcConfig");
        configField.setAccessible(true);
        configField.set(null, config);

        LocalRegistry.register(EchoService.class.getName(), EchoServiceImpl.class);
        serverVertx = Vertx.vertx();
        tcpServerHandler = new TcpServerHandler();
        netServer = serverVertx.createNetServer().connectHandler(tcpServerHandler);
        CompletableFuture<Void> started = new CompletableFuture<>();
        netServer.listen(0, result -> {
            if (result.succeeded()) {
                started.complete(null);
            } else {
                started.completeExceptionally(result.cause());
            }
        });
        started.get(5, TimeUnit.SECONDS);
    }

    @After
    public void tearDown() throws Exception {
        LocalRegistry.remove(EchoService.class.getName());
        RateLimiterManager.clear();
        CircuitBreakerManager.clear();
        VertxTcpClient.shutdown().get(5, TimeUnit.SECONDS);
        if (rejectingNetServer != null) {
            rejectingNetServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (silentNetServer != null) {
            silentNetServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (netServer != null) {
            netServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (serverVertx != null) {
            serverVertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void shouldNegotiateAndReuseConnection() throws Exception {
        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setServiceHost("127.0.0.1");
        provider.setServicePort(netServer.actualPort());
        provider.setSupportedSerializers(Arrays.asList("jdk", "json"));
        provider.setSupportedProtocolVersions(
                Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));

        RpcResponse first = VertxTcpClient.doRequest(request("first"), provider);
        RpcResponse second = VertxTcpClient.doRequest(request("second"), provider);

        Assert.assertEquals("first", first.getData());
        Assert.assertEquals("second", second.getData());
        Assert.assertEquals(1, VertxTcpClient.getConnectionCount());

        ServiceMetaInfo legacyProvider = new ServiceMetaInfo();
        legacyProvider.setServiceHost("127.0.0.1");
        legacyProvider.setServicePort(netServer.actualPort());
        RpcResponse legacy = VertxTcpClient.doRequest(request("legacy"), legacyProvider);

        Assert.assertEquals("legacy", legacy.getData());
        Assert.assertEquals(2, VertxTcpClient.getConnectionCount());

        RpcRequest invalidRequest = request("invalid");
        invalidRequest.setMethodName("missingMethod");
        try {
            VertxTcpClient.doRequest(invalidRequest, provider);
            Assert.fail("服务端错误状态必须传播给调用方");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause().getMessage().contains("RPC 服务端调用失败"));
        }

        AtomicInteger rejectedNegotiations = new AtomicInteger();
        startRejectingServer(rejectedNegotiations);
        ServiceMetaInfo staleProvider = new ServiceMetaInfo();
        staleProvider.setServiceHost("127.0.0.1");
        staleProvider.setServicePort(rejectingNetServer.actualPort());
        staleProvider.setSupportedSerializers(Arrays.asList("jdk", "json"));
        staleProvider.setSupportedProtocolVersions(
                Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));

        RpcConfig activeConfig = RpcApplication.getRpcConfig();
        activeConfig.setClientRateLimitEnabled(false);
        ConsumerFilterContext failoverContext = new ConsumerFilterContext(
                request("failover"),
                activeConfig,
                Arrays.asList(staleProvider, provider),
                (params, candidates) -> candidates.get(0),
                new NoRetryStrategy());
        RpcResponse failoverResponse = ConsumerFilterPipeline.invoke(
                failoverContext,
                invocation -> VertxTcpClient.doRequest(
                        invocation.getRequest(), invocation.getSelectedInstance()));

        Assert.assertEquals("failover", failoverResponse.getData());
        Assert.assertEquals(1, rejectedNegotiations.get());

        activeConfig.setServerRateLimitCapacity(1L);
        activeConfig.setServerRateLimitTokensPerSecond(0.0001D);
        RateLimiterManager.clear();
        Assert.assertEquals("rate-allowed",
                VertxTcpClient.doRequest(request("rate-allowed"), provider).getData());
        try {
            VertxTcpClient.doRequest(request("rate-rejected"), provider);
            Assert.fail("超出服务端令牌数时必须快速拒绝");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof RateLimitExceededException);
        }

        startSilentServer();
        ServiceMetaInfo silentProvider = new ServiceMetaInfo();
        silentProvider.setServiceHost("127.0.0.1");
        silentProvider.setServicePort(silentNetServer.actualPort());
        try {
            VertxTcpClient.doRequest(request("timeout"), silentProvider);
            Assert.fail("无响应的 RPC 请求必须超时");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof TimeoutException);
        }
        Assert.assertEquals(0, VertxTcpClient.getPendingRequestCount());
        awaitPendingTimeoutCount(0L);

        tcpServerHandler.beginDraining();
        try {
            VertxTcpClient.doRequest(request("after-draining"), provider);
            Assert.fail("进入第三阶段后不能执行新的业务请求");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof ServerDrainingException);
        }
        Assert.assertEquals(0L, tcpServerHandler.getInFlightRequestCount());
    }

    private void startSilentServer() throws Exception {
        // 接收数据但故意不返回响应，模拟服务端卡死/网络丢包。
        silentNetServer = serverVertx.createNetServer().connectHandler(socket ->
                socket.handler(ignored -> {
                }));
        CompletableFuture<Void> started = new CompletableFuture<>();
        silentNetServer.listen(0, result -> {
            if (result.succeeded()) {
                started.complete(null);
            } else {
                started.completeExceptionally(result.cause());
            }
        });
        started.get(5, TimeUnit.SECONDS);
    }

    private void awaitPendingTimeoutCount(long expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2L);
        while (VertxTcpClient.getPendingTimeoutCount() != expected
                && System.nanoTime() < deadline) {
            Thread.sleep(10L);
        }
        Assert.assertEquals(expected, VertxTcpClient.getPendingTimeoutCount());
    }

    private void startRejectingServer(AtomicInteger rejectedNegotiations) throws Exception {
        rejectingNetServer = serverVertx.createNetServer().connectHandler(socket ->
                socket.handler(new TcpBufferHandlerWrapper(buffer -> {
                    try {
                        ProtocolMessage<?> requestMessage = protocol.ProtocolMessageDecoder.decode(buffer);
                        rejectedNegotiations.incrementAndGet();
                        ProtocolNegotiationResponse rejection = new ProtocolNegotiationResponse(
                                false,
                                ProtocolConstant.PROTOCOL_VERSION,
                                (byte) 0,
                                "注册中心元数据已过期");
                        ProtocolMessage.Header header = new ProtocolMessage.Header();
                        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
                        header.setVersion(ProtocolConstant.PROTOCOL_VERSION);
                        header.setSerializer((byte) 0);
                        header.setType((byte) ProtocolMessageTypeEnum.NEGOTIATE_ACK.getKey());
                        header.setStatus((byte) ProtocolMessageStatusEnum.BAD_REQUEST.getValue());
                        header.setRequestId(requestMessage.getHeader().getRequestId());
                        Buffer response = ProtocolMessageEncoder.encode(
                                new ProtocolMessage<>(header, rejection));
                        socket.write(response, ignored -> socket.close());
                    } catch (Exception e) {
                        socket.close();
                    }
                })));
        CompletableFuture<Void> started = new CompletableFuture<>();
        rejectingNetServer.listen(0, result -> {
            if (result.succeeded()) {
                started.complete(null);
            } else {
                started.completeExceptionally(result.cause());
            }
        });
        started.get(5, TimeUnit.SECONDS);
    }

    private RpcRequest request(String value) {
        return RpcRequest.builder()
                .serviceName(EchoService.class.getName())
                .methodName("echo")
                .parameterTypes(new Class<?>[]{String.class})
                .args(new Object[]{value})
                .build();
    }

    public interface EchoService {
        String echo(String value);
    }

    public static class EchoServiceImpl implements EchoService {
        @Override
        public String echo(String value) {
            return value;
        }
    }
}
