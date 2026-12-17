package filter.consumer;

import filter.RpcFilter;
import filter.RpcFilterChain;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;

@Slf4j
public final class ConsumerLoggingFilter implements RpcFilter<ConsumerFilterContext, Object> {

    @Override
    public Object filter(ConsumerFilterContext context,
                         RpcFilterChain<ConsumerFilterContext, Object> chain)
            throws Exception {
        long started = System.nanoTime();
        String method = context.getServiceName() + "#" + context.getMethodName();
        try {
            Object response = chain.proceed(context);
            log.info("RPC consumer mode={} method={} status=success durationMs={}",
                    context.getCallMode(), method,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            return response;
        } catch (Exception exception) {
            log.warn("RPC consumer mode={} method={} status=failed durationMs={} cause={}",
                    context.getCallMode(), method,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    exception.getClass().getSimpleName());
            throw exception;
        }
    }
}
