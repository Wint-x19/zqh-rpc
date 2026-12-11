package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import model.RpcResponse;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiator;

import java.util.List;
import java.util.stream.Collectors;

/** 位于负载均衡之前，先剔除不兼容的服务实例。 */
public final class ProtocolCompatibilityFilter
        implements RpcFilter<ConsumerFilterContext, RpcResponse> {

    @Override
    public RpcResponse filter(ConsumerFilterContext context,
                              RpcFilterChain<ConsumerFilterContext, RpcResponse> chain)
            throws Exception {
        List<ServiceMetaInfo> compatible = context.getCandidates().stream()
                .filter(item -> ProtocolNegotiator.isCompatible(context.getConfig(), item))
                .collect(Collectors.toList());
        if (compatible.isEmpty()) {
            throw new IllegalStateException("没有与消费者协议能力兼容的服务实例");
        }
        context.setCandidates(compatible);
        return chain.proceed(context);
    }
}
