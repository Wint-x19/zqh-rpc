package filter.consumer;

import filter.RpcDeadlineExceededException;
import filter.RpcFilter;
import filter.RpcFilterChain;
import model.RpcResponse;

import java.util.concurrent.Callable;

/** 非幂等请求只调用一次；每次重试前都重新检查绝对 Deadline。 */
public final class RetryFilter implements RpcFilter<ConsumerFilterContext, RpcResponse> {

    @Override
    public RpcResponse filter(ConsumerFilterContext context,
                              RpcFilterChain<ConsumerFilterContext, RpcResponse> chain)
            throws Exception {
        Callable<RpcResponse> attempt = () -> {
            if (context.remainingDeadlineMillis() <= 0L) {
                throw new RpcDeadlineExceededException("RPC Deadline 已到期");
            }
            return chain.proceed(context);
        };
        if (!context.getRequest().isIdempotent()) {
            return attempt.call();
        }
        return context.getRetryStrategy().doRetry(
                attempt, context.getRequest().getDeadlineEpochMillis());
    }
}
