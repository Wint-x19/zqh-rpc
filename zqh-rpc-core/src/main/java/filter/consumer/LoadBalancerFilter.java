package filter.consumer;

import backpressure.IoBackpressureException;
import circuitbreaker.CircuitBreakerOpenException;
import filter.ExceptionClassifier;
import filter.RpcFilter;
import filter.RpcFilterChain;
import lifecycle.ServerDrainingException;
import loadbalance.ActiveRequestCounter;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiationException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** 负载均衡后遇到熔断、握手失败、写队列过载或服务端排空时，剔除当前节点并重新选址。 */
public final class LoadBalancerFilter
        implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        List<ServiceMetaInfo> remaining = new ArrayList<>(context.getCandidates());
        Exception lastUnavailable = null;
        ProtocolNegotiationException lastNegotiationFailure = null;
        IoBackpressureException lastBackpressureFailure = null;
        ServerDrainingException lastDrainingFailure = null;
        boolean circuitRejected = false;
        Map<String, Object> requestParams = new HashMap<>();
        requestParams.put("serviceName", context.getServiceName());
        requestParams.put("methodName", context.getMethodName());

        while (!remaining.isEmpty()) {
            ServiceMetaInfo selected = context.getLoadBalancer().select(requestParams, remaining);
            if (selected == null || !remaining.contains(selected)) {
                throw new IllegalStateException("负载均衡器未从候选集合中选出有效实例");
            }
            context.setSelectedInstance(selected);
            ActiveRequestCounter.increment(selected);
            try {
                return chain.proceed(context);
            } catch (Exception exception) {
                boolean negotiationFailed = ExceptionClassifier.hasCause(
                        exception, ProtocolNegotiationException.class);
                boolean circuitOpen = ExceptionClassifier.hasCause(
                        exception, CircuitBreakerOpenException.class);
                boolean ioBackpressure = ExceptionClassifier.hasCause(
                        exception, IoBackpressureException.class);
                boolean serverDraining = ExceptionClassifier.hasCause(
                        exception, ServerDrainingException.class);
                if (!negotiationFailed && !circuitOpen && !ioBackpressure
                        && !serverDraining) {
                    throw exception;
                }
                if (negotiationFailed) {
                    lastNegotiationFailure = ProtocolNegotiationException.find(exception);
                }
                if (ioBackpressure) {
                    lastBackpressureFailure = findCause(
                            exception, IoBackpressureException.class);
                }
                if (serverDraining) {
                    lastDrainingFailure = findCause(
                            exception, ServerDrainingException.class);
                }
                circuitRejected |= circuitOpen;
                lastUnavailable = exception;
                remaining.remove(selected);
            } finally {
                ActiveRequestCounter.decrement(selected);
            }
        }
        if (!circuitRejected && lastBackpressureFailure == null
                && lastDrainingFailure == null
                && lastNegotiationFailure != null) {
            throw new ProtocolNegotiationException(
                    "所有候选实例的连接能力协商均失败",
                    lastNegotiationFailure);
        }
        if (lastBackpressureFailure != null) {
            throw new IoBackpressureException(
                    "所有候选实例的客户端写队列均已达到高水位",
                    lastBackpressureFailure);
        }
        if (lastDrainingFailure != null) {
            throw new ServerDrainingException(
                    "所有候选服务实例都在优雅下线",
                    lastDrainingFailure);
        }
        throw new CircuitBreakerOpenException(
                "所有兼容服务实例均已熔断或握手失败",
                lastUnavailable);
    }

    private static <T extends Throwable> T findCause(Throwable throwable, Class<T> type) {
        Throwable current = throwable;
        while (current != null) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            current = current.getCause();
        }
        return null;
    }
}
