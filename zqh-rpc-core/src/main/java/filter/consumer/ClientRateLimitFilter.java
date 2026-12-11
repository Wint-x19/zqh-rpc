package filter.consumer;

import config.RpcConfig;
import filter.RpcFilter;
import filter.RpcFilterChain;
import model.RpcRequest;
import model.RpcResponse;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import ratelimit.TokenBucketRateLimiter;

public final class ClientRateLimitFilter implements RpcFilter<ConsumerFilterContext, RpcResponse> {

    @Override
    public RpcResponse filter(ConsumerFilterContext context,
                              RpcFilterChain<ConsumerFilterContext, RpcResponse> chain)
            throws Exception {
        RpcConfig config = context.getConfig();
        if (!config.isClientRateLimitEnabled()) {
            return chain.proceed(context);
        }
        RpcRequest request = context.getRequest();
        String key = "consumer:" + request.getServiceName() + "#" + request.getMethodName();
        TokenBucketRateLimiter limiter = RateLimiterManager.getOrCreate(
                key,
                config.getClientRateLimitCapacity(),
                config.getClientRateLimitTokensPerSecond());
        if (!limiter.tryAcquire()) {
            throw new RateLimitExceededException("消费端限流: "
                    + request.getServiceName() + "#" + request.getMethodName());
        }
        return chain.proceed(context);
    }
}
