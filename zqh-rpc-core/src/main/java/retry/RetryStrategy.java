package retry;

import java.util.concurrent.Callable;

public interface RetryStrategy {
    Object doRetry(Callable<?> callable) throws Exception;

    /**
     * 带绝对 Deadline 的重试入口。旧 SPI 实现仍可只实现原方法。
     */
    default Object doRetry(Callable<?> callable,
                           long deadlineEpochMillis) throws Exception {
        return doRetry(callable);
    }
}
