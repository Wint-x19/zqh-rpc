package filter.consumer;

import backpressure.IoBackpressureException;
import lifecycle.ServerDrainingException;
import circuitbreaker.CircuitBreakerManager;
import com.google.protobuf.StringValue;
import config.RpcConfig;
import loadbalance.ActiveRequestCounter;
import loadbalance.LoadBalancer;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import protocol.RpcCallMode;
import protocol.protobuf.ProtobufProtocolSupport;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import retry.NoRetryStrategy;
import retry.RetryStrategy;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class ConsumerFilterPipelineTest {

    @After
    public void tearDown() {
        RateLimiterManager.clear();
        CircuitBreakerManager.clear();
        ActiveRequestCounter.clear();
    }

    @Test
    public void clientRateLimitShouldRejectBeforeTransport() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitCapacity(1L);
        config.setClientRateLimitTokensPerSecond(0.0001D);
        ServiceMetaInfo provider = provider("127.0.0.1", 8001);
        AtomicInteger transports = new AtomicInteger();

        invoke(config, Arrays.asList(provider), transports);
        try {
            invoke(config, Arrays.asList(provider), transports);
            Assert.fail("第二个请求应在消费端被限流");
        } catch (RateLimitExceededException expected) {
            Assert.assertEquals(1, transports.get());
        }
    }

    @Test
    public void openCircuitShouldBeSkippedBeforeTransport() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        config.setCircuitBreakerWindowSize(1);
        config.setCircuitBreakerMinimumCalls(1);
        config.setCircuitBreakerFailureRateThreshold(100D);
        ServiceMetaInfo broken = provider("127.0.0.1", 8001);
        ServiceMetaInfo healthy = provider("127.0.0.1", 8002);
        List<ServiceMetaInfo> candidates = Arrays.asList(broken, healthy);
        LoadBalancer first = (params, instances) -> instances.get(0);

        ConsumerFilterContext firstCall = context(config, candidates, first);
        try {
            ConsumerFilterPipeline.invoke(firstCall, invocation -> {
                throw new IllegalStateException("down");
            });
            Assert.fail("失败实例应触发熔断统计");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("down", expected.getMessage());
        }

        ConsumerFilterContext secondCall = context(config, candidates, first);
        RpcResponse response = ConsumerFilterPipeline.invoke(secondCall, invocation -> {
            Assert.assertEquals(8002, invocation.getSelectedInstance().getServicePort().intValue());
            return RpcResponse.builder().data("ok").build();
        });
        Assert.assertEquals("ok", response.getData());
    }

    @Test
    public void onlyIdempotentRequestShouldEnterRetryStrategy() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        config.setCircuitBreakerEnabled(false);
        ServiceMetaInfo provider = provider("127.0.0.1", 8001);
        AtomicInteger attempts = new AtomicInteger();
        RetryStrategy retryOnce = callable -> {
            try {
                return callable.call();
            } catch (Exception firstFailure) {
                return callable.call();
            }
        };
        RpcRequest request = request();
        request.setIdempotent(true);
        ConsumerFilterContext context = new ConsumerFilterContext(
                request, config, Arrays.asList(provider),
                (params, instances) -> instances.get(0), retryOnce);

        RpcResponse response = ConsumerFilterPipeline.invoke(context, invocation -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("first failure");
            }
            return RpcResponse.builder().data("retried").build();
        });

        Assert.assertEquals("retried", response.getData());
        Assert.assertEquals(2, attempts.get());
    }

    @Test
    public void expiredDeadlineShouldRejectBeforeLoadBalanceAndTransport() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        RpcRequest request = request();
        request.setDeadlineEpochMillis(System.currentTimeMillis() - 1L);
        AtomicInteger loadBalances = new AtomicInteger();
        AtomicInteger transports = new AtomicInteger();
        ConsumerFilterContext context = new ConsumerFilterContext(
                request, config,
                Arrays.asList(provider("127.0.0.1", 8001)),
                (params, instances) -> {
                    loadBalances.incrementAndGet();
                    return instances.get(0);
                },
                new NoRetryStrategy());
        try {
            ConsumerFilterPipeline.invoke(context, invocation -> {
                transports.incrementAndGet();
                return RpcResponse.builder().data("unexpected").build();
            });
            Assert.fail("过期请求应在选址前失败");
        } catch (filter.RpcDeadlineExceededException expected) {
            Assert.assertEquals(0, loadBalances.get());
            Assert.assertEquals(0, transports.get());
        }
    }

    @Test
    public void ioBackpressureShouldSwitchInstanceWithoutOpeningCircuit() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        config.setCircuitBreakerWindowSize(1);
        config.setCircuitBreakerMinimumCalls(1);
        config.setCircuitBreakerFailureRateThreshold(100D);
        ServiceMetaInfo overloaded = provider("127.0.0.1", 8001);
        ServiceMetaInfo healthy = provider("127.0.0.1", 8002);
        List<ServiceMetaInfo> candidates = Arrays.asList(overloaded, healthy);
        AtomicInteger overloadedAttempts = new AtomicInteger();

        for (int call = 0; call < 2; call++) {
            RpcResponse response = ConsumerFilterPipeline.invoke(
                    context(config, candidates, (params, instances) -> instances.get(0)),
                    invocation -> {
                        if (invocation.getSelectedInstance().getServicePort() == 8001) {
                            overloadedAttempts.incrementAndGet();
                            throw new IoBackpressureException("连接写队列已满");
                        }
                        return RpcResponse.builder().data("healthy").build();
                    });
            Assert.assertEquals("healthy", response.getData());
        }

        // 第二次调用仍会探测第一个节点，证明本地 IO 过载没有把服务实例熔断。
        Assert.assertEquals(2, overloadedAttempts.get());
    }

    @Test
    public void drainingInstanceShouldBeRemovedAndRequestShouldFailOver() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        ServiceMetaInfo draining = provider("127.0.0.1", 8001);
        ServiceMetaInfo healthy = provider("127.0.0.1", 8002);

        RpcResponse response = ConsumerFilterPipeline.invoke(
                context(config, Arrays.asList(draining, healthy),
                        (params, instances) -> instances.get(0)),
                invocation -> {
                    if (invocation.getSelectedInstance().getServicePort() == 8001) {
                        throw new ServerDrainingException("实例正在下线");
                    }
                    return RpcResponse.builder().data("failover-ok").build();
                });

        Assert.assertEquals("failover-ok", response.getData());
    }

    @Test
    public void protobufCallModeShouldReuseUnifiedPipelineForCompatibilityAndFailover() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);

        ServiceMetaInfo javaOnly = provider("127.0.0.1", 8001);
        ServiceMetaInfo drainingProtobuf = new ServiceMetaInfo();
        drainingProtobuf.setServiceHost("127.0.0.1");
        drainingProtobuf.setServicePort(8002);
        ProtobufProtocolSupport.applyProviderCapabilities(drainingProtobuf);

        ServiceMetaInfo healthyProtobuf = new ServiceMetaInfo();
        healthyProtobuf.setServiceHost("127.0.0.1");
        healthyProtobuf.setServicePort(8003);
        ProtobufProtocolSupport.applyProviderCapabilities(healthyProtobuf);

        ConsumerFilterContext context = new ConsumerFilterContext(
                RpcCallMode.PROTOBUF,
                "wheel.rpc.EchoService",
                "Echo",
                0L,
                false,
                config,
                Arrays.asList(javaOnly, drainingProtobuf, healthyProtobuf),
                (params, instances) -> instances.get(0),
                new NoRetryStrategy());

        StringValue result = ConsumerFilterPipeline.invoke(context, invocation -> {
            int port = invocation.getSelectedInstance().getServicePort();
            Assert.assertNotEquals("非 Protobuf 实例应在兼容性过滤阶段被剔除", 8001, port);
            if (port == 8002) {
                throw new ServerDrainingException("draining");
            }
            return StringValue.of("pb-failover-ok");
        });

        Assert.assertEquals("pb-failover-ok", result.getValue());
    }

    @Test
    public void slowCallRateCircuitOpenShouldFailoverToHealthyInstance() throws Exception {
        RpcConfig config = baseConfig();
        config.setClientRateLimitEnabled(false);
        config.setCircuitBreakerWindowSize(2);
        config.setCircuitBreakerMinimumCalls(2);
        config.setCircuitBreakerFailureRateThreshold(100D);
        config.setCircuitBreakerSlowCallDurationThresholdMillis(30L);
        config.setCircuitBreakerSlowCallRateThreshold(50D);

        ServiceMetaInfo slowInstance = provider("127.0.0.1", 8011);
        ServiceMetaInfo healthyInstance = provider("127.0.0.1", 8012);
        List<ServiceMetaInfo> candidates = Arrays.asList(slowInstance, healthyInstance);
        LoadBalancer alwaysFirst = (params, instances) -> instances.get(0);

        // 前 2 次调用落到 slowInstance，均正常返回但耗时超过 30ms，触发慢调用熔断
        for (int i = 0; i < 2; i++) {
            ConsumerFilterContext slowCall = context(config, candidates, alwaysFirst);
            RpcResponse resp = ConsumerFilterPipeline.invoke(slowCall, invocation -> {
                Assert.assertEquals(8011, invocation.getSelectedInstance().getServicePort().intValue());
                Thread.sleep(45L);
                return RpcResponse.builder().data("slow-ok").build();
            });
            Assert.assertEquals("slow-ok", resp.getData());
        }

        // 第 3 次调用时 slowInstance 已被慢调用熔断，应自动摘除并切流到 healthyInstance
        ConsumerFilterContext failoverCall = context(config, candidates, alwaysFirst);
        RpcResponse resp = ConsumerFilterPipeline.invoke(failoverCall, invocation -> {
            Assert.assertEquals(8012, invocation.getSelectedInstance().getServicePort().intValue());
            return RpcResponse.builder().data("healthy-ok").build();
        });
        Assert.assertEquals("healthy-ok", resp.getData());
    }

    private RpcResponse invoke(RpcConfig config,
                               List<ServiceMetaInfo> candidates,
                               AtomicInteger transports) throws Exception {
        return ConsumerFilterPipeline.invoke(
                context(config, candidates, (params, instances) -> instances.get(0)),
                invocation -> {
                    transports.incrementAndGet();
                    return RpcResponse.builder().data("ok").build();
                });
    }

    private ConsumerFilterContext context(RpcConfig config,
                                          List<ServiceMetaInfo> candidates,
                                          LoadBalancer loadBalancer) {
        return new ConsumerFilterContext(
                request(), config, candidates, loadBalancer, new NoRetryStrategy());
    }

    private RpcRequest request() {
        return RpcRequest.builder()
                .serviceName("test.EchoService")
                .methodName("echo")
                .parameterTypes(new Class<?>[]{String.class})
                .args(new Object[]{"value"})
                .build();
    }

    private RpcConfig baseConfig() {
        RpcConfig config = new RpcConfig();
        config.setSupportedSerializers(Arrays.asList("jdk", "json"));
        config.setSupportedProtocolVersions(Arrays.asList((byte) 1));
        return config;
    }

    private ServiceMetaInfo provider(String host, int port) {
        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setServiceHost(host);
        provider.setServicePort(port);
        provider.setSupportedSerializers(Arrays.asList("jdk"));
        provider.setSupportedProtocolVersions(Arrays.asList((byte) 1));
        return provider;
    }
}
