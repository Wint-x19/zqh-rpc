package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import filter.RpcInvocation;
import model.RpcResponse;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** 消费端默认责任链及其固定执行顺序。 */
public final class ConsumerFilterPipeline {

    private static final List<RpcFilter<ConsumerFilterContext, RpcResponse>> FILTERS =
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

    public static RpcResponse invoke(ConsumerFilterContext context,
                                     RpcInvocation<ConsumerFilterContext, RpcResponse> terminal)
            throws Exception {
        return RpcFilterChain.of(FILTERS, terminal).proceed(context);
    }

    public static List<RpcFilter<ConsumerFilterContext, RpcResponse>> filters() {
        return FILTERS;
    }
}
