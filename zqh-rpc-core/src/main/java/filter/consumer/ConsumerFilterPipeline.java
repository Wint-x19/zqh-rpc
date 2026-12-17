package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import filter.RpcInvocation;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** 消费端统一责任链及其固定执行顺序，同时服务于 Java 代理模式与 Protobuf 模式。 */
public final class ConsumerFilterPipeline {

    private static final List<RpcFilter<ConsumerFilterContext, Object>> FILTERS =
            Collections.unmodifiableList(Arrays.asList(
                    new ConsumerLoggingFilter(),
                    new ClientRateLimitFilter(),
                    new ConsumerDeadlineFilter(),
                    new ProtocolCompatibilityFilter(),
                    new LoadBalancerFilter(),
                    new CircuitBreakerFilter(),
                    new RetryFilter()));

    private ConsumerFilterPipeline() {
    }

    @SuppressWarnings("unchecked")
    public static <R> R invoke(ConsumerFilterContext context,
                               RpcInvocation<ConsumerFilterContext, R> terminal)
            throws Exception {
        return (R) RpcFilterChain.<ConsumerFilterContext, Object>of(
                FILTERS,
                terminal::invoke).proceed(context);
    }

    public static List<RpcFilter<ConsumerFilterContext, Object>> filters() {
        return FILTERS;
    }
}
