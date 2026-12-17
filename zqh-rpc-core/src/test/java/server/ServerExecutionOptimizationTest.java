package server;

import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.net.NetServer;
import loadbalance.ConsistentHashLoadBalancer;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import protocol.ProtocolConstant;
import registry.LocalRegistry;
import server.tcp.VertxTcpClient;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 验证本地服务单例/Method 缓存、可选服务端业务线程池隔离与一致性哈希拓扑缓存。
 */
public class ServerExecutionOptimizationTest {

    private Vertx serverVertx;
    private NetServer netServer;
    private TcpServerHandler tcpServerHandler;

    @After
    public void tearDown() throws Exception {
        LocalRegistry.remove(ThreadProbeService.class.getName());
        LocalRegistry.remove(StatefulService.class.getName());
        VertxTcpClient.clearConnections();
        if (tcpServerHandler != null) {
            tcpServerHandler.closeConnections().get(5, TimeUnit.SECONDS);
        }
        if (netServer != null) {
            netServer.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        if (serverVertx != null) {
            serverVertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void localRegistryShouldCacheSingletonAndMethodMetadata() throws Exception {
        AtomicInteger constructorCalls = new AtomicInteger();
        StatefulService injectedBean = new StatefulService("spring-injected");
        LocalRegistry.register(StatefulService.class.getName(), injectedBean);

        Assert.assertSame(injectedBean, LocalRegistry.getServiceInstance(StatefulService.class.getName()));
        Method firstMethod = LocalRegistry.getMethod(
                StatefulService.class.getName(), "dependency", new Class<?>[0]);
        Method secondMethod = LocalRegistry.getMethod(
                StatefulService.class.getName(), "dependency", new Class<?>[0]);
        Assert.assertSame(firstMethod, secondMethod);

        // 通过 Class 注册也应懒创建并复用单例实例
        CountingService.CONSTRUCT_COUNT.set(0);
        LocalRegistry.register(CountingService.class.getName(), CountingService.class);
        Object first = LocalRegistry.getServiceInstance(CountingService.class.getName());
        Object second = LocalRegistry.getServiceInstance(CountingService.class.getName());
        Assert.assertSame(first, second);
        Assert.assertEquals(1, CountingService.CONSTRUCT_COUNT.get());
        Assert.assertEquals(0, constructorCalls.get());
        LocalRegistry.remove(CountingService.class.getName());
    }

    @Test
    public void serverWorkerPoolShouldIsolateBusinessExecutionWhenEnabled() throws Exception {
        RpcConfig config = new RpcConfig();
        config.setSerializer("jdk");
        config.setSupportedSerializers(Collections.singletonList("jdk"));
        config.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        config.setServerWorkerThreads(2);
        config.setServerWorkerQueueCapacity(16);
        Field configField = RpcApplication.class.getDeclaredField("rpcConfig");
        configField.setAccessible(true);
        configField.set(null, config);

        AtomicReference<String> executionThread = new AtomicReference<>();
        LocalRegistry.register(ThreadProbeService.class.getName(),
                (ThreadProbeService) value -> {
                    executionThread.set(Thread.currentThread().getName());
                    return "handled:" + value;
                });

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

        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setServiceHost("127.0.0.1");
        provider.setServicePort(netServer.actualPort());
        provider.setSupportedSerializers(Collections.singletonList("jdk"));
        provider.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));

        RpcRequest request = RpcRequest.builder()
                .serviceName(ThreadProbeService.class.getName())
                .methodName("probe")
                .parameterTypes(new Class<?>[]{String.class})
                .args(new Object[]{"ping"})
                .build();

        RpcResponse response = VertxTcpClient.doRequest(request, provider);
        Assert.assertEquals("handled:ping", response.getData());
        Assert.assertNotNull(executionThread.get());
        Assert.assertTrue("启用业务线程池后应在 rpc-server-worker 线程执行，实际线程: " + executionThread.get(),
                executionThread.get().startsWith("rpc-server-worker-"));
        Assert.assertEquals(0L, tcpServerHandler.getInFlightRequestCount());
    }

    @Test
    public void consistentHashLoadBalancerShouldRespectCandidateRemovals() {
        ConsistentHashLoadBalancer lb = new ConsistentHashLoadBalancer();
        ServiceMetaInfo node1 = meta("127.0.0.1", 8001);
        ServiceMetaInfo node2 = meta("127.0.0.1", 8002);
        Map<String, Object> params = new HashMap<>();
        params.put("serviceName", "demo.Service");
        params.put("methodName", "echo");

        ServiceMetaInfo first = lb.select(params, Arrays.asList(node1, node2));
        ServiceMetaInfo second = lb.select(params, Arrays.asList(node1, node2));
        Assert.assertEquals(first.getServiceNodeKey(), second.getServiceNodeKey());

        ServiceMetaInfo remaining = first.getServicePort() == 8001 ? node2 : node1;
        ServiceMetaInfo afterRemoval = lb.select(params, Collections.singletonList(remaining));
        Assert.assertEquals(remaining.getServiceNodeKey(), afterRemoval.getServiceNodeKey());
    }

    private static ServiceMetaInfo meta(String host, int port) {
        ServiceMetaInfo meta = new ServiceMetaInfo();
        meta.setServiceName("demo.Service");
        meta.setServiceHost(host);
        meta.setServicePort(port);
        return meta;
    }

    public interface ThreadProbeService {
        String probe(String value);
    }

    public static class StatefulService {
        private final String dep;

        public StatefulService(String dep) {
            this.dep = dep;
        }

        public String dependency() {
            return dep;
        }
    }

    public static class CountingService {
        static final AtomicInteger CONSTRUCT_COUNT = new AtomicInteger();

        public CountingService() {
            CONSTRUCT_COUNT.incrementAndGet();
        }
    }
}
