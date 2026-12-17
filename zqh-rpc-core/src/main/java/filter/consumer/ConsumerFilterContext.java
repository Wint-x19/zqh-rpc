package filter.consumer;

import config.RpcConfig;
import loadbalance.LoadBalancer;
import model.RpcRequest;
import model.ServiceMetaInfo;
import protocol.RpcCallMode;
import retry.RetryStrategy;

import java.util.ArrayList;
import java.util.List;

/**
 * 消费端过滤器统一上下文，同时承载 Java 动态代理模式与 Protobuf 跨语言调用模式。
 */
public final class ConsumerFilterContext {

    private final RpcCallMode callMode;
    private final String serviceName;
    private final String methodName;
    private final long deadlineEpochMillis;
    private final boolean idempotent;
    private final RpcRequest request;
    private final RpcConfig config;
    private final LoadBalancer loadBalancer;
    private final RetryStrategy retryStrategy;
    private List<ServiceMetaInfo> candidates;
    private ServiceMetaInfo selectedInstance;

    public ConsumerFilterContext(RpcRequest request,
                                 RpcConfig config,
                                 List<ServiceMetaInfo> candidates,
                                 LoadBalancer loadBalancer,
                                 RetryStrategy retryStrategy) {
        if (request == null || config == null || candidates == null
                || loadBalancer == null || retryStrategy == null) {
            throw new IllegalArgumentException("消费端过滤器上下文不完整");
        }
        long effectiveDeadline = resolveDeadline(request.getDeadlineEpochMillis(), config);
        if (request.getDeadlineEpochMillis() <= 0L) {
            request.setDeadlineEpochMillis(effectiveDeadline);
        }
        this.callMode = RpcCallMode.JAVA_PROXY;
        this.serviceName = request.getServiceName();
        this.methodName = request.getMethodName();
        this.deadlineEpochMillis = effectiveDeadline;
        this.idempotent = request.isIdempotent();
        this.request = request;
        this.config = config;
        this.candidates = new ArrayList<>(candidates);
        this.loadBalancer = loadBalancer;
        this.retryStrategy = retryStrategy;
    }

    public ConsumerFilterContext(RpcCallMode callMode,
                                 String serviceName,
                                 String methodName,
                                 long deadlineEpochMillis,
                                 boolean idempotent,
                                 RpcConfig config,
                                 List<ServiceMetaInfo> candidates,
                                 LoadBalancer loadBalancer,
                                 RetryStrategy retryStrategy) {
        if (callMode == null || serviceName == null || methodName == null
                || config == null || candidates == null
                || loadBalancer == null || retryStrategy == null) {
            throw new IllegalArgumentException("消费端过滤器上下文不完整");
        }
        this.callMode = callMode;
        this.serviceName = serviceName;
        this.methodName = methodName;
        this.deadlineEpochMillis = resolveDeadline(deadlineEpochMillis, config);
        this.idempotent = idempotent;
        this.request = null;
        this.config = config;
        this.candidates = new ArrayList<>(candidates);
        this.loadBalancer = loadBalancer;
        this.retryStrategy = retryStrategy;
    }

    private static long resolveDeadline(long providedDeadline, RpcConfig config) {
        if (providedDeadline > 0L) {
            return providedDeadline;
        }
        long timeout = config.getRequestTimeoutMillis() > 0L
                ? config.getRequestTimeoutMillis() : 5000L;
        long now = System.currentTimeMillis();
        return now > Long.MAX_VALUE - timeout ? Long.MAX_VALUE : now + timeout;
    }

    public RpcCallMode getCallMode() {
        return callMode;
    }

    public String getServiceName() {
        return serviceName;
    }

    public String getMethodName() {
        return methodName;
    }

    public long getDeadlineEpochMillis() {
        return deadlineEpochMillis;
    }

    public boolean isIdempotent() {
        return idempotent;
    }

    public RpcRequest getRequest() {
        return request;
    }

    public RpcConfig getConfig() {
        return config;
    }

    public LoadBalancer getLoadBalancer() {
        return loadBalancer;
    }

    public RetryStrategy getRetryStrategy() {
        return retryStrategy;
    }

    public List<ServiceMetaInfo> getCandidates() {
        return candidates;
    }

    public void setCandidates(List<ServiceMetaInfo> candidates) {
        this.candidates = new ArrayList<>(candidates);
    }

    public ServiceMetaInfo getSelectedInstance() {
        return selectedInstance;
    }

    public void setSelectedInstance(ServiceMetaInfo selectedInstance) {
        this.selectedInstance = selectedInstance;
    }

    public long remainingDeadlineMillis() {
        return deadlineEpochMillis - System.currentTimeMillis();
    }
}
