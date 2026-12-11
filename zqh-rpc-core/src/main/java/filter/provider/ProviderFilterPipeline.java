package filter.provider;

import filter.RpcFilter;
import filter.RpcFilterChain;
import filter.RpcInvocation;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** 提供端默认责任链：日志 -> Deadline -> 限流 -> 业务方法。 */
public final class ProviderFilterPipeline {

    private static final List<RpcFilter<ProviderFilterContext, Object>> FILTERS =
            Collections.unmodifiableList(Arrays.asList(
                    new ProviderLoggingFilter(),
                    new ProviderDeadlineFilter(),
                    new ServerRateLimitFilter()));

    private ProviderFilterPipeline() {
    }

    public static Object invoke(ProviderFilterContext context,
                                RpcInvocation<ProviderFilterContext, Object> terminal)
            throws Exception {
        return RpcFilterChain.of(FILTERS, terminal).proceed(context);
    }

    public static List<RpcFilter<ProviderFilterContext, Object>> filters() {
        return FILTERS;
    }
}
