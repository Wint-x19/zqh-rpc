package server.tcp;

import com.google.protobuf.StringValue;
import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.net.NetServer;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.ProtobufServiceRegistry;
import protocol.protobuf.generated.RpcResponseEnvelope;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import server.TcpServerHandler;

import java.lang.reflect.Field;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class VertxProtobufClientIntegrationTest {

    private static final String SERVICE = "wheel.rpc.test.EchoService";
    private static final String METHOD = "Echo";

    private Vertx serverVertx;
    private NetServer netServer;
    private TcpServerHandler tcpServerHandler;

    @Before
    public void setUp() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setRequestTimeoutMillis(3000L);
        Field configField = RpcApplication.class.getDeclaredField("rpcConfig");
        configField.setAccessible(true);
        configField.set(null, config);

        ProtobufServiceRegistry.register(
                SERVICE,
                METHOD,
                StringValue.getDefaultInstance(),
                StringValue.getDefaultInstance(),
                request -> StringValue.of(request.getValue()));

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
        ProtobufServiceRegistry.clear();
        RateLimiterManager.clear();
        VertxProtobufClient.shutdown().get(5, TimeUnit.SECONDS);
        if (netServer != null) {
            netServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (serverVertx != null) {
            serverVertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void shouldCallProtobufServiceAndReuseConnection() throws Exception {
        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setServiceHost("127.0.0.1");
        provider.setServicePort(netServer.actualPort());
        ProtobufProtocolSupport.applyProviderCapabilities(provider);

        StringValue first = VertxProtobufClient.doRequest(
                provider, SERVICE, METHOD, StringValue.of("first"),
                StringValue.getDefaultInstance());
        StringValue second = VertxProtobufClient.doRequest(
                provider, SERVICE, METHOD, StringValue.of("second"),
                StringValue.getDefaultInstance());

        Assert.assertEquals("first", first.getValue());
        Assert.assertEquals("second", second.getValue());
        Assert.assertEquals(1, VertxProtobufClient.getConnectionCount());
        Assert.assertTrue(ProtobufProtocolSupport.isCompatible(provider));

        RpcConfig activeConfig = RpcApplication.getRpcConfig();
        activeConfig.setServerRateLimitCapacity(1L);
        activeConfig.setServerRateLimitTokensPerSecond(0.0001D);
        RateLimiterManager.clear();
        StringValue allowed = VertxProtobufClient.doRequest(
                provider, SERVICE, METHOD, StringValue.of("allowed"),
                StringValue.getDefaultInstance());
        Assert.assertEquals("allowed", allowed.getValue());
        try {
            VertxProtobufClient.doRequest(
                    provider, SERVICE, METHOD, StringValue.of("rate-limited"),
                    StringValue.getDefaultInstance());
            Assert.fail("Protobuf 限流状态必须传播到客户端");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof RateLimitExceededException);
        }

        try {
            VertxProtobufClient.doRequest(
                    provider, SERVICE, "Missing", StringValue.of("invalid"),
                    StringValue.getDefaultInstance());
            Assert.fail("服务端 Protobuf 错误必须传播给客户端");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof ProtobufRpcException);
            ProtobufRpcException rpcException = (ProtobufRpcException) expected.getCause();
            Assert.assertEquals(RpcResponseEnvelope.Status.NOT_FOUND, rpcException.getStatus());
        }

        tcpServerHandler.beginDraining();
        try {
            VertxProtobufClient.doRequest(
                    provider, SERVICE, METHOD, StringValue.of("after-draining"),
                    StringValue.getDefaultInstance());
            Assert.fail("Protobuf 在第三阶段不能执行新的业务请求");
        } catch (ExecutionException expected) {
            Assert.assertTrue(expected.getCause() instanceof ServerDrainingException);
        }
        Assert.assertEquals(0L, tcpServerHandler.getInFlightRequestCount());
    }
}
