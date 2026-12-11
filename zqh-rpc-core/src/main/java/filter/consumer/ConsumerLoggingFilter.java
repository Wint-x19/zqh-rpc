package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import lombok.extern.slf4j.Slf4j;
import model.RpcResponse;

import java.util.concurrent.TimeUnit;

@Slf4j
public final class ConsumerLoggingFilter implements RpcFilter<ConsumerFilterContext, RpcResponse> {

    @Override
    public RpcResponse filter(ConsumerFilterContext context,
                              RpcFilterChain<ConsumerFilterContext, RpcResponse> chain)
            throws Exception {
        long started = System.nanoTime();
        String method = context.getRequest().getServiceName()
                + "#" + context.getRequest().getMethodName();
        try {
            RpcResponse response = chain.proceed(context);
            log.info("RPC consumer method={} status=success durationMs={}", method,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            return response;
        } catch (Exception exception) {
            log.warn("RPC consumer method={} status=failed durationMs={} cause={}", method,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    exception.getClass().getSimpleName());
            throw exception;
        }
    }
}
