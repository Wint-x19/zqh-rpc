package retry;

import backpressure.IoBackpressureException;
import circuitbreaker.CircuitBreakerOpenException;
import com.github.rholder.retry.Attempt;
import com.github.rholder.retry.RetryException;
import com.github.rholder.retry.RetryListener;
import com.github.rholder.retry.Retryer;
import com.github.rholder.retry.RetryerBuilder;
import filter.ExceptionClassifier;
import filter.RpcDeadlineExceededException;
import lifecycle.ServerDrainingException;
import lombok.extern.slf4j.Slf4j;
import protocol.ProtocolNegotiationException;
import ratelimit.RateLimitExceededException;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * 固定时间间隔 - 重试策略
 */
@Slf4j
public class FixedIntervalRetryStrategy implements RetryStrategy {

    @Override
    public Object doRetry(Callable<?> callable) throws ExecutionException, RetryException {
        return doRetry(callable, Long.MAX_VALUE);
    }

    @Override
    public Object doRetry(Callable<?> callable,
                          long deadlineEpochMillis)
            throws ExecutionException, RetryException {
        Retryer<Object> retryer = RetryerBuilder.<Object>newBuilder()
                // 握手失败、熔断、限流、背压、draining 或 Deadline 超时不应在同一实例上原地重试。
                .retryIfException(throwable ->
                        !ProtocolNegotiationException.isCausedBy(throwable)
                                && !ExceptionClassifier.hasCause(
                                throwable, CircuitBreakerOpenException.class)
                                && !ExceptionClassifier.hasCause(
                                throwable, RpcDeadlineExceededException.class)
                                && !ExceptionClassifier.hasCause(
                                throwable, RateLimitExceededException.class)
                                && !ExceptionClassifier.hasCause(
                                throwable, IoBackpressureException.class)
                                && !ExceptionClassifier.hasCause(
                                throwable, ServerDrainingException.class)
                                && !ExceptionClassifier.hasCause(
                                throwable, InterruptedException.class))
                // 等待时间不允许跨过整个 RPC 的绝对 Deadline。
                .withWaitStrategy(attempt -> {
                    long remaining = deadlineEpochMillis - System.currentTimeMillis();
                    return Math.max(0L, Math.min(TimeUnit.SECONDS.toMillis(3L), remaining));
                })
                .withStopStrategy(attempt -> attempt.getAttemptNumber() >= 3L
                        || System.currentTimeMillis() >= deadlineEpochMillis)
                .withRetryListener(new RetryListener() {
                    @Override
                    public <V> void onRetry(Attempt<V> attempt) {
                        log.info("重试次数 {}", attempt.getAttemptNumber());
                    }
                })
                .build();
        return retryer.call(callable::call);
    }
}
