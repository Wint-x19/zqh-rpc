package proxy;

import backpressure.IoBackpressureException;
import cn.hutool.core.collection.CollUtil;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import circuitbreaker.CircuitBreaker;
import circuitbreaker.CircuitBreakerManager;
import circuitbreaker.CircuitBreakerOpenException;
import config.RpcApplication;
import config.RpcConfig;
import constant.RpcConstant;
import loadbalance.LoadBalancer;
import loadbalance.LoadBalancerFactory;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import protocol.v2.ProtocolV2Support;
import registry.Registry;
import registry.RegistryFactory;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import ratelimit.TokenBucketRateLimiter;
import server.tcp.VertxProtobufClient;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * V2 高层客户端：服务发现 -> V2 能力过滤 -> 负载均衡 -> Protobuf TCP 请求。
 */
public final class ProtobufRpcClient {

    private ProtobufRpcClient() {
    }

    public static <Resp extends Message> Resp call(
            Descriptors.MethodDescriptor methodDescriptor,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        if (methodDescriptor == null || request == null || responsePrototype == null) {
            throw new IllegalArgumentException("方法描述、请求和响应原型不能为空");
        }
        String requestType = request.getDescriptorForType().getFullName();
        String responseType = responsePrototype.getDescriptorForType().getFullName();
        if (!methodDescriptor.getInputType().getFullName().equals(requestType)
                || !methodDescriptor.getOutputType().getFullName().equals(responseType)) {
            throw new IllegalArgumentException("请求/响应类型与 Protobuf 方法描述不一致");
        }
        return call(
                methodDescriptor.getService().getFullName(),
                methodDescriptor.getName(),
                request,
                responsePrototype);
    }

    public static <Resp extends Message> Resp call(
            String service,
            String method,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        RpcConfig config = RpcApplication.getRpcConfig();
        if (config.isClientRateLimitEnabled()) {
            TokenBucketRateLimiter limiter = RateLimiterManager.getOrCreate(
                    "consumer:" + service + "#" + method,
                    config.getClientRateLimitCapacity(),
                    config.getClientRateLimitTokensPerSecond());
            if (!limiter.tryAcquire()) {
                throw new RateLimitExceededException(
                        "消费端限流: " + service + "#" + method);
            }
        }
        Registry registry = RegistryFactory.getInstance(config.getRegistryConfig().getRegistry());

        ServiceMetaInfo query = new ServiceMetaInfo();
        query.setServiceName(service);
        query.setServiceVersion(RpcConstant.DEFAULT_SERVICE_VERSION);
        List<ServiceMetaInfo> discovered = registry.serviceDiscovery(query.getServiceKey());
        if (CollUtil.isEmpty(discovered)) {
            throw new IllegalStateException("没有可用的 V2 服务: " + service);
        }

        List<ServiceMetaInfo> compatible = discovered.stream()
                .filter(ProtocolV2Support::isCompatible)
                .collect(Collectors.toList());
        if (compatible.isEmpty()) {
            throw new IllegalStateException("没有支持 wheel-rpc-v2/protobuf 的服务实例: " + service);
        }

        LoadBalancer loadBalancer = LoadBalancerFactory.getInstance(config.getLoadBalancer());
        Map<String, Object> requestParams = new HashMap<>();
        requestParams.put("service", service);
        requestParams.put("method", method);
        List<ServiceMetaInfo> remaining = new ArrayList<>(compatible);
        CircuitBreakerOpenException lastOpen = null;
        ExecutionException lastBackpressure = null;
        ExecutionException lastDraining = null;
        while (!remaining.isEmpty()) {
            ServiceMetaInfo selected = loadBalancer.select(requestParams, remaining);
            if (selected == null || !remaining.contains(selected)) {
                throw new IllegalStateException("V2 负载均衡未选出服务实例");
            }
            CircuitBreaker breaker = null;
            if (config.isCircuitBreakerEnabled()) {
                String instanceKey = selected.getServiceHost() + ":" + selected.getServicePort();
                breaker = CircuitBreakerManager.getOrCreate(instanceKey, config);
                if (!breaker.tryAcquirePermission()) {
                    lastOpen = new CircuitBreakerOpenException(
                            "V2 服务实例已熔断: " + instanceKey);
                    remaining.remove(selected);
                    continue;
                }
            }
            try {
                Resp response = VertxProtobufClient.doRequest(
                        selected, service, method, request, responsePrototype);
                if (breaker != null) {
                    breaker.onSuccess();
                }
                return response;
            } catch (InterruptedException exception) {
                if (breaker != null) {
                    breaker.onIgnored();
                }
                throw exception;
            } catch (ExecutionException exception) {
                boolean ioBackpressure = filter.ExceptionClassifier.hasCause(
                        exception, IoBackpressureException.class);
                boolean serverDraining = filter.ExceptionClassifier.hasCause(
                        exception, ServerDrainingException.class);
                if (breaker != null) {
                    if (filter.ExceptionClassifier.hasCause(
                            exception, RateLimitExceededException.class)
                            || ioBackpressure || serverDraining) {
                        breaker.onIgnored();
                    } else {
                        breaker.onFailure();
                    }
                }
                if (ioBackpressure) {
                    lastBackpressure = exception;
                    remaining.remove(selected);
                    continue;
                }
                if (serverDraining) {
                    lastDraining = exception;
                    remaining.remove(selected);
                    continue;
                }
                throw exception;
            }
        }
        if (lastBackpressure != null) {
            throw lastBackpressure;
        }
        if (lastDraining != null) {
            throw lastDraining;
        }
        throw new CircuitBreakerOpenException("所有 V2 服务实例均已熔断", lastOpen);
    }
}
