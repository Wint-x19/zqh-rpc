package filter.consumer;

import config.RpcConfig;
import filter.RpcFilter;
import filter.RpcFilterChain;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import ratelimit.TokenBucketRateLimiter;

public final class ClientRateLimitFilter implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        RpcConfig config = context.getConfig();
        if (!config.isClientRateLimitEnabled()) {
            return chain.proceed(context);
        }
        String method = context.getServiceName() + "#" + context.getMethodName();
        String key = "consumer:" + method;
        TokenBucketRateLimiter limiter = RateLimiterManager.getOrCreate(
                key,
                config.getClientRateLimitCapacity(),
                config.getClientRateLimitTokensPerSecond());
        if (!limiter.tryAcquire()) {
            throw new RateLimitExceededException("消费端限流: " + method);
        }
        return chain.proceed(context);
    }
}
