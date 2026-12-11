package retry;

import backpressure.IoBackpressureException;
import com.github.rholder.retry.*;

import lombok.extern.slf4j.Slf4j;
import model.RpcResponse;
import circuitbreaker.CircuitBreakerOpenException;
import filter.ExceptionClassifier;
import filter.RpcDeadlineExceededException;
import lifecycle.ServerDrainingException;
import protocol.ProtocolNegotiationException;
import ratelimit.RateLimitExceededException;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * 固定时间间隔 - 重试策略
 *
 * @author <a href="https://github.com/liyupi">程序员鱼皮</a>
 * @learn <a href="https://codefather.cn">鱼皮的编程宝典</a>
 * @from <a href="https://yupi.icu">编程导航学习圈</a>
 */
@Slf4j
public class FixedIntervalRetryStrategy implements RetryStrategy {

    /**
     * 重试
     *
     * @param callable
     * @return
     * @throws ExecutionException
     * @throws RetryException
     */
    public RpcResponse doRetry(Callable<RpcResponse> callable) throws ExecutionException, RetryException {
        return doRetry(callable, Long.MAX_VALUE);
    }

    @Override
    public RpcResponse doRetry(Callable<RpcResponse> callable,
                               long deadlineEpochMillis)
            throws ExecutionException, RetryException {
        Retryer<RpcResponse> retryer = RetryerBuilder.<RpcResponse>newBuilder()
                // 握手失败应立即换节点，不在同一实例上原地重试。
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
                                throwable, ServerDrainingException.class))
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
        return retryer.call(callable);
    }

}
