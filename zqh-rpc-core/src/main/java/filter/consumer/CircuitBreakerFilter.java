package filter.consumer;

import backpressure.IoBackpressureException;
import circuitbreaker.CircuitBreaker;
import circuitbreaker.CircuitBreakerManager;
import circuitbreaker.CircuitBreakerOpenException;
import filter.ExceptionClassifier;
import filter.RpcFilter;
import filter.RpcFilterChain;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiationException;
import ratelimit.RateLimitExceededException;

public final class CircuitBreakerFilter
        implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        if (!context.getConfig().isCircuitBreakerEnabled()) {
            return chain.proceed(context);
        }
        ServiceMetaInfo selected = context.getSelectedInstance();
        if (selected == null) {
            throw new IllegalStateException("熔断器必须在负载均衡之后执行");
        }
        String instanceKey = selected.getServiceHost() + ":" + selected.getServicePort();
        CircuitBreaker breaker = CircuitBreakerManager.getOrCreate(instanceKey, context.getConfig());
        if (!breaker.tryAcquirePermission()) {
            throw new CircuitBreakerOpenException("服务实例已熔断: " + instanceKey);
        }
        long startNanos = System.nanoTime();
        try {
            Object response = chain.proceed(context);
            breaker.onSuccess(System.nanoTime() - startNanos);
            return response;
        } catch (Exception exception) {
            long durationNanos = System.nanoTime() - startNanos;
            if (ExceptionClassifier.hasCause(exception, ProtocolNegotiationException.class)
                    || ExceptionClassifier.hasCause(exception, RateLimitExceededException.class)
                    || ExceptionClassifier.hasCause(exception, IoBackpressureException.class)
                    || ExceptionClassifier.hasCause(exception, ServerDrainingException.class)
                    || ExceptionClassifier.hasCause(exception, InterruptedException.class)) {
                breaker.onIgnored();
            } else {
                breaker.onFailure(durationNanos);
            }
            throw exception;
        }
    }
}
