package proxy;

import backpressure.IoBackpressureException;
import filter.ExceptionClassifier;
import lifecycle.ServerDrainingException;
import loadbalance.LoadBalancer;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiationException;
import retry.RetryStrategy;
import server.tcp.VertxTcpClient;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 遇到能力协商失败时剔除当前节点，对剩余节点重新负载均衡。
 */
public final class NegotiationFailoverInvoker {

    private NegotiationFailoverInvoker() {
    }

    public static RpcResponse invoke(RpcRequest request,
                                     List<ServiceMetaInfo> candidates,
                                     LoadBalancer loadBalancer,
                                     RetryStrategy retryStrategy) throws Exception {
        if (candidates == null || candidates.isEmpty()) {
            throw new IllegalArgumentException("候选服务实例不能为空");
        }
        if (loadBalancer == null || retryStrategy == null) {
            throw new IllegalArgumentException("负载均衡器和重试策略不能为空");
        }

        List<ServiceMetaInfo> remaining = new ArrayList<>(candidates);
        ProtocolNegotiationException lastNegotiationFailure = null;
        Exception lastBackpressureFailure = null;
        Exception lastDrainingFailure = null;
        Map<String, Object> requestParams = new HashMap<>();
        requestParams.put("methodName", request.getMethodName());

        while (!remaining.isEmpty()) {
            ServiceMetaInfo selected = loadBalancer.select(requestParams, remaining);
            if (selected == null || !remaining.contains(selected)) {
                throw new IllegalStateException("负载均衡器未从候选集合中选出有效实例");
            }
            try {
                java.util.concurrent.Callable<RpcResponse> invocation =
                        () -> VertxTcpClient.doRequest(request, selected);
                RpcResponse response = request.isIdempotent()
                        ? retryStrategy.doRetry(invocation, request.getDeadlineEpochMillis() > 0L
                        ? request.getDeadlineEpochMillis() : Long.MAX_VALUE)
                        : invocation.call();
                System.out.println("服务地址：" + selected.getServiceAddress());
                return response;
            } catch (Exception exception) {
                ProtocolNegotiationException negotiationFailure =
                        ProtocolNegotiationException.find(exception);
                boolean ioBackpressure = ExceptionClassifier.hasCause(
                        exception, IoBackpressureException.class);
                boolean serverDraining = ExceptionClassifier.hasCause(
                        exception, ServerDrainingException.class);
                if (negotiationFailure == null && !ioBackpressure && !serverDraining) {
                    throw exception;
                }
                if (negotiationFailure != null) {
                    lastNegotiationFailure = negotiationFailure;
                }
                if (ioBackpressure) {
                    lastBackpressureFailure = exception;
                }
                if (serverDraining) {
                    lastDrainingFailure = exception;
                }
                remaining.remove(selected);
            }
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
        throw new ProtocolNegotiationException(
                "所有候选实例的连接能力协商均失败",
                lastNegotiationFailure);
    }
}
