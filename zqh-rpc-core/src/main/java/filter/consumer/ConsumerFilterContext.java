package filter.consumer;

import config.RpcConfig;
import loadbalance.LoadBalancer;
import model.RpcRequest;
import model.ServiceMetaInfo;
import retry.RetryStrategy;

import java.util.ArrayList;
import java.util.List;

public final class ConsumerFilterContext {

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
        this.request = request;
        this.config = config;
        this.candidates = new ArrayList<>(candidates);
        this.loadBalancer = loadBalancer;
        this.retryStrategy = retryStrategy;
        if (request.getDeadlineEpochMillis() <= 0L) {
            long timeout = config.getRequestTimeoutMillis() > 0L
                    ? config.getRequestTimeoutMillis() : 5000L;
            long now = System.currentTimeMillis();
            request.setDeadlineEpochMillis(now > Long.MAX_VALUE - timeout
                    ? Long.MAX_VALUE : now + timeout);
        }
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
        return request.getDeadlineEpochMillis() - System.currentTimeMillis();
    }
}
