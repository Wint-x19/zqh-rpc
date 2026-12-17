package filter.consumer;

import filter.RpcDeadlineExceededException;
import filter.RpcFilter;
import filter.RpcFilterChain;

import java.util.concurrent.Callable;

/** 非幂等请求只调用一次；每次重试前都重新检查绝对 Deadline。 */
public final class RetryFilter implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        Callable<Object> attempt = () -> {
            if (context.remainingDeadlineMillis() <= 0L) {
                throw new RpcDeadlineExceededException("RPC Deadline 已到期");
            }
            return chain.proceed(context);
        };
        if (!context.isIdempotent()) {
            return attempt.call();
        }
        return context.getRetryStrategy().doRetry(
                attempt, context.getDeadlineEpochMillis());
    }
}
