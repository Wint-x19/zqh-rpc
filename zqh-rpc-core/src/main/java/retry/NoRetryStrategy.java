package retry;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.Callable;

/**
 * 不重试 - 重试策略
 */
@Slf4j
public class NoRetryStrategy implements RetryStrategy {

    @Override
    public Object doRetry(Callable<?> callable) throws Exception {
        return callable.call();
    }
}
