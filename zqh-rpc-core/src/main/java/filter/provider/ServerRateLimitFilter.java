package filter.provider;

import config.RpcApplication;
import config.RpcConfig;
import filter.RpcFilter;
import filter.RpcFilterChain;
import ratelimit.RateLimitExceededException;
import ratelimit.RateLimiterManager;
import ratelimit.TokenBucketRateLimiter;

/** 在参数解析和业务方法执行前完成服务端限流。 */
public final class ServerRateLimitFilter implements RpcFilter<ProviderFilterContext, Object> {

    @Override
    public Object filter(ProviderFilterContext context,
                         RpcFilterChain<ProviderFilterContext, Object> chain)
            throws Exception {
        RpcConfig config = RpcApplication.getRpcConfig();
        if (!config.isServerRateLimitEnabled()) {
            return chain.proceed(context);
        }
        String key = "provider:" + context.methodKey();
        TokenBucketRateLimiter limiter = RateLimiterManager.getOrCreate(
                key,
                config.getServerRateLimitCapacity(),
                config.getServerRateLimitTokensPerSecond());
        if (!limiter.tryAcquire()) {
            throw new RateLimitExceededException("服务端限流: " + context.methodKey());
        }
        return chain.proceed(context);
    }
}
