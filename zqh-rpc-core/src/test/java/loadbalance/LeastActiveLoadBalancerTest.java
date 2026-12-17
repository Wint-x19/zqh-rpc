package loadbalance;

import circuitbreaker.CircuitBreakerManager;
import config.RpcConfig;
import filter.consumer.ConsumerFilterContext;
import filter.consumer.ConsumerFilterPipeline;
import lifecycle.ServerDrainingException;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import protocol.ProtocolConstant;
import protocol.ProtocolNegotiator;
import protocol.RpcCallMode;
import protocol.protobuf.ProtobufProtocolSupport;
import ratelimit.RateLimiterManager;
import retry.NoRetryStrategy;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class LeastActiveLoadBalancerTest {

    private final LeastActiveLoadBalancer loadBalancer = new LeastActiveLoadBalancer();

    @Before
    public void setUp() {
        ActiveRequestCounter.clear();
        CircuitBreakerManager.clear();
        RateLimiterManager.clear();
    }

    @After
    public void tearDown() {
        ActiveRequestCounter.clear();
        CircuitBreakerManager.clear();
        RateLimiterManager.clear();
    }

    @Test
    public void shouldLoadViaSpiFactory() {
        LoadBalancer instance = LoadBalancerFactory.getInstance(LoadBalancerKeys.LEAST_ACTIVE);
        Assert.assertNotNull(instance);
        Assert.assertTrue(instance instanceof LeastActiveLoadBalancer);
    }

    @Test
    public void shouldHandleEmptyAndSingleCandidateAndNonNegativeCounter() {
        Assert.assertNull(loadBalancer.select(Collections.emptyMap(), null));
        Assert.assertNull(loadBalancer.select(Collections.emptyMap(), Collections.emptyList()));

        ServiceMetaInfo only = provider("127.0.0.1", 8001);
        Assert.assertSame(only, loadBalancer.select(null, Collections.singletonList(only)));

        // decrement 不应出现负数
        Assert.assertEquals(0, ActiveRequestCounter.decrement(only));
        Assert.assertEquals(1, ActiveRequestCounter.increment(only));
        Assert.assertEquals(0, ActiveRequestCounter.decrement(only));
        Assert.assertEquals(0, ActiveRequestCounter.decrement(only));
        Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(only));
    }

    @Test
    public void shouldAlwaysSelectLeastActiveInstance() {
        ServiceMetaInfo n1 = provider("127.0.0.1", 8001);
        ServiceMetaInfo n2 = provider("127.0.0.1", 8002);
        ServiceMetaInfo n3 = provider("127.0.0.1", 8003);
        List<ServiceMetaInfo> candidates = Arrays.asList(n1, n2, n3);

        // 活跃数分别为 n1=5, n2=1, n3=3
        addActive(n1, 5);
        addActive(n2, 1);
        addActive(n3, 3);

        for (int i = 0; i < 20; i++) {
            Assert.assertSame(n2, loadBalancer.select(Collections.emptyMap(), candidates));
        }

        // n2 活跃数升高到 4 后，应切换到 n3(3)
        addActive(n2, 3);
        for (int i = 0; i < 20; i++) {
            Assert.assertSame(n3, loadBalancer.select(Collections.emptyMap(), candidates));
        }
    }

    @Test
    public void shouldBreakTiesRandomlyAmongLeastActiveInstances() {
        ServiceMetaInfo busy = provider("127.0.0.1", 8001);
        ServiceMetaInfo idleA = provider("127.0.0.1", 8002);
        ServiceMetaInfo idleB = provider("127.0.0.1", 8003);
        List<ServiceMetaInfo> candidates = Arrays.asList(busy, idleA, idleB);

        addActive(busy, 4);
        addActive(idleA, 1);
        addActive(idleB, 1);

        int countBusy = 0;
        int countA = 0;
        int countB = 0;
        for (int i = 0; i < 200; i++) {
            ServiceMetaInfo selected = loadBalancer.select(Collections.emptyMap(), candidates);
            if (selected == busy) {
                countBusy++;
            } else if (selected == idleA) {
                countA++;
            } else if (selected == idleB) {
                countB++;
            }
        }

        Assert.assertEquals("不应选中活跃数更高的节点", 0, countBusy);
        Assert.assertTrue("并列最少活跃节点 idleA 应被选中", countA > 0);
        Assert.assertTrue("并列最少活跃节点 idleB 应被选中", countB > 0);
        Assert.assertEquals(200, countA + countB);
    }

    @Test
    public void shouldRouteConcurrentPipelineCallsAwayFromSlowInstanceAndReleaseCounts() throws Exception {
        RpcConfig config = baseConfig();
        ServiceMetaInfo slowNode = provider("127.0.0.1", 8011);
        ServiceMetaInfo fastNode = provider("127.0.0.1", 8012);
        List<ServiceMetaInfo> candidates = Arrays.asList(slowNode, fastNode);

        // 先人为让 fastNode 有 1 个虚拟在途请求，确保第 1 个慢请求必定落到 slowNode
        ActiveRequestCounter.increment(fastNode);

        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<RpcResponse> slowFuture = executor.submit(() -> {
                ConsumerFilterContext ctx = new ConsumerFilterContext(
                        newRequest(), config, candidates, loadBalancer, new NoRetryStrategy());
                return ConsumerFilterPipeline.invoke(ctx, invocation -> {
                    Assert.assertEquals(8011, invocation.getSelectedInstance().getServicePort().intValue());
                    slowEntered.countDown();
                    Assert.assertTrue(releaseSlow.await(5, TimeUnit.SECONDS));
                    return RpcResponse.builder().data("from-slow").build();
                });
            });

            Assert.assertTrue(slowEntered.await(5, TimeUnit.SECONDS));
            // 此时 slowNode 正在处理 1 个请求，撤掉 fastNode 的占位计数使 fastNode 变为 0
            ActiveRequestCounter.decrement(fastNode);
            Assert.assertEquals(1, ActiveRequestCounter.getActiveCount(slowNode));
            Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(fastNode));

            // 连续发起多次调用（含 Java 模式与 Protobuf 模式），均应路由到活跃数为 0 的 fastNode
            for (int i = 0; i < 5; i++) {
                ConsumerFilterContext fastCtx = new ConsumerFilterContext(
                        newRequest(), config, candidates, loadBalancer, new NoRetryStrategy());
                RpcResponse resp = ConsumerFilterPipeline.invoke(fastCtx, invocation -> {
                    Assert.assertEquals(8012, invocation.getSelectedInstance().getServicePort().intValue());
                    Assert.assertEquals(1, ActiveRequestCounter.getActiveCount(fastNode));
                    return RpcResponse.builder().data("from-fast").build();
                });
                Assert.assertEquals("from-fast", resp.getData());
                Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(fastNode));
            }

            ConsumerFilterContext pbCtx = new ConsumerFilterContext(
                    RpcCallMode.PROTOBUF,
                    "demo.EchoService",
                    "Echo",
                    0L,
                    false,
                    config,
                    candidates,
                    loadBalancer,
                    new NoRetryStrategy());
            String pbResult = ConsumerFilterPipeline.invoke(pbCtx, invocation -> {
                Assert.assertEquals(8012, invocation.getSelectedInstance().getServicePort().intValue());
                return "pb-fast";
            });
            Assert.assertEquals("pb-fast", pbResult);

            // 放行慢请求，验证结束后双方活跃计数均归零
            releaseSlow.countDown();
            Assert.assertEquals("from-slow", slowFuture.get(5, TimeUnit.SECONDS).getData());
            Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(slowNode));
            Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(fastNode));
        } finally {
            releaseSlow.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void shouldDecrementActiveCountOnExceptionAndDrainingReselect() throws Exception {
        RpcConfig config = baseConfig();
        ServiceMetaInfo drainingNode = provider("127.0.0.1", 8021);
        ServiceMetaInfo healthyNode = provider("127.0.0.1", 8022);
        List<ServiceMetaInfo> candidates = Arrays.asList(drainingNode, healthyNode);

        // 让 healthyNode 初始活跃数为 1，确保先选到 drainingNode，再触发排空重选到 healthyNode
        ActiveRequestCounter.increment(healthyNode);
        AtomicInteger attempts = new AtomicInteger();
        try {
            ConsumerFilterContext ctx = new ConsumerFilterContext(
                    newRequest(), config, candidates, loadBalancer, new NoRetryStrategy());
            RpcResponse response = ConsumerFilterPipeline.invoke(ctx, invocation -> {
                attempts.incrementAndGet();
                if (invocation.getSelectedInstance().getServicePort() == 8021) {
                    throw new ServerDrainingException("draining");
                }
                return RpcResponse.builder().data("reselected-healthy").build();
            });
            Assert.assertEquals("reselected-healthy", response.getData());
            Assert.assertEquals(2, attempts.get());
            Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(drainingNode));
            Assert.assertEquals(1, ActiveRequestCounter.getActiveCount(healthyNode));
        } finally {
            ActiveRequestCounter.decrement(healthyNode);
        }

        // 普通异常也必须在 finally 中正确释放活跃计数
        ConsumerFilterContext failCtx = new ConsumerFilterContext(
                newRequest(), config, Collections.singletonList(healthyNode), loadBalancer, new NoRetryStrategy());
        try {
            ConsumerFilterPipeline.invoke(failCtx, invocation -> {
                Assert.assertEquals(1, ActiveRequestCounter.getActiveCount(healthyNode));
                throw new IllegalStateException("boom");
            });
            Assert.fail("预期抛出异常");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("boom", expected.getMessage());
        }
        Assert.assertEquals(0, ActiveRequestCounter.getActiveCount(healthyNode));
    }

    private static void addActive(ServiceMetaInfo instance, int times) {
        for (int i = 0; i < times; i++) {
            ActiveRequestCounter.increment(instance);
        }
    }

    private static RpcConfig baseConfig() {
        RpcConfig config = new RpcConfig();
        config.setSerializer("jdk");
        config.setSupportedSerializers(Collections.singletonList("jdk"));
        config.setSupportedProtocolVersions(Collections.singletonList(ProtocolConstant.PROTOCOL_VERSION));
        config.setClientRateLimitEnabled(false);
        config.setCircuitBreakerEnabled(false);
        config.setLoadBalancer(LoadBalancerKeys.LEAST_ACTIVE);
        return config;
    }

    private static ServiceMetaInfo provider(String host, int port) {
        ServiceMetaInfo metaInfo = new ServiceMetaInfo();
        metaInfo.setServiceName("demo.EchoService");
        metaInfo.setServiceVersion("1.0");
        metaInfo.setServiceHost(host);
        metaInfo.setServicePort(port);
        ProtocolNegotiator.applyProviderCapabilities(metaInfo, baseConfig());
        ProtobufProtocolSupport.applyProviderCapabilities(metaInfo);
        return metaInfo;
    }

    private static RpcRequest newRequest() {
        return RpcRequest.builder()
                .serviceName("demo.EchoService")
                .methodName("echo")
                .parameterTypes(new Class[]{String.class})
                .args(new Object[]{"ping"})
                .build();
    }
}
