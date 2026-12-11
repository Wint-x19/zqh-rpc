package filter.provider;

import filter.RpcDeadlineExceededException;
import filter.RpcFilter;
import filter.RpcFilterChain;

public final class ProviderDeadlineFilter implements RpcFilter<ProviderFilterContext, Object> {

    @Override
    public Object filter(ProviderFilterContext context,
                         RpcFilterChain<ProviderFilterContext, Object> chain)
            throws Exception {
        long deadline = context.getDeadlineEpochMillis();
        if (deadline > 0L && System.currentTimeMillis() >= deadline) {
            throw new RpcDeadlineExceededException("请求到达服务端时 Deadline 已过期");
        }
        return chain.proceed(context);
    }
}
