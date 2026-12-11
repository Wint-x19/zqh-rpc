package filter.provider;

import filter.RpcFilter;
import filter.RpcFilterChain;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;

/** 最外层过滤器，包围整个服务端调用。 */
@Slf4j
public final class ProviderLoggingFilter implements RpcFilter<ProviderFilterContext, Object> {

    @Override
    public Object filter(ProviderFilterContext context,
                         RpcFilterChain<ProviderFilterContext, Object> chain)
            throws Exception {
        long started = System.nanoTime();
        try {
            Object result = chain.proceed(context);
            log.info("RPC provider requestId={} method={} status=success durationMs={}",
                    context.getRequestId(), context.methodKey(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            return result;
        } catch (Exception exception) {
            log.warn("RPC provider requestId={} method={} status=failed durationMs={} cause={}",
                    context.getRequestId(), context.methodKey(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    exception.getClass().getSimpleName());
            throw exception;
        }
    }
}
