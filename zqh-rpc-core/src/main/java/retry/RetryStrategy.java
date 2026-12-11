package retry;

import model.RpcResponse;

import java.util.concurrent.Callable;

public interface RetryStrategy {
    RpcResponse doRetry(Callable<RpcResponse> callable) throws Exception;

    /**
     * 带绝对 Deadline 的重试入口。旧 SPI 实现仍可只实现原方法。
     */
    default RpcResponse doRetry(Callable<RpcResponse> callable,
                                long deadlineEpochMillis) throws Exception {
        return doRetry(callable);
    }
}
