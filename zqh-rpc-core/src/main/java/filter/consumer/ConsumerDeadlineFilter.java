package filter.consumer;

import filter.RpcDeadlineExceededException;
import filter.RpcFilter;
import filter.RpcFilterChain;
import model.RpcResponse;

/** 在选址和获取熔断探测许可之前拒绝已过期的请求。 */
public final class ConsumerDeadlineFilter
        implements RpcFilter<ConsumerFilterContext, RpcResponse> {

    @Override
    public RpcResponse filter(ConsumerFilterContext context,
                              RpcFilterChain<ConsumerFilterContext, RpcResponse> chain)
            throws Exception {
        if (context.remainingDeadlineMillis() <= 0L) {
            throw new RpcDeadlineExceededException("RPC Deadline 已到期");
        }
        return chain.proceed(context);
    }
}
