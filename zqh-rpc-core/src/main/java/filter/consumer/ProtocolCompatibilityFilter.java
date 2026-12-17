package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiator;
import protocol.RpcCallMode;
import protocol.protobuf.ProtobufProtocolSupport;

import java.util.List;
import java.util.stream.Collectors;

/** 位于负载均衡之前，按当前调用模式先剔除不兼容的服务实例。 */
public final class ProtocolCompatibilityFilter
        implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        List<ServiceMetaInfo> compatible = context.getCandidates().stream()
                .filter(item -> isCompatible(context, item))
                .collect(Collectors.toList());
        if (compatible.isEmpty()) {
            if (context.getCallMode() == RpcCallMode.PROTOBUF) {
                throw new IllegalStateException(
                        "没有支持 wheel-rpc-protobuf/protobuf 的服务实例: " + context.getServiceName());
            }
            throw new IllegalStateException("没有与消费者协议能力兼容的服务实例");
        }
        context.setCandidates(compatible);
        return chain.proceed(context);
    }

    private static boolean isCompatible(ConsumerFilterContext context, ServiceMetaInfo candidate) {
        if (context.getCallMode() == RpcCallMode.PROTOBUF) {
            return ProtobufProtocolSupport.isCompatible(candidate);
        }
        return ProtocolNegotiator.isCompatible(context.getConfig(), candidate);
    }
}
