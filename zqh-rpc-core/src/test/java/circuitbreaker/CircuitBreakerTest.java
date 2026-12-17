package circuitbreaker;

import config.RpcConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

public class CircuitBreakerTest {

    @After
    public void tearDown() {
        CircuitBreakerManager.clear();
    }

    @Test
    public void shouldOpenAndRecoverThroughHalfOpen() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                4, 4, 50D, 1000L, 2, now::get);

        invokeSuccess(breaker);
        invokeSuccess(breaker);
        invokeFailure(breaker);
        invokeFailure(breaker);

        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
        Assert.assertFalse(breaker.tryAcquirePermission());

        now.addAndGet(1_000_000_000L);
        Assert.assertEquals(CircuitBreaker.State.HALF_OPEN, breaker.state());
        Assert.assertTrue(breaker.tryAcquirePermission());
        Assert.assertTrue(breaker.tryAcquirePermission());
        Assert.assertFalse(breaker.tryAcquirePermission());
        breaker.onSuccess();
        breaker.onSuccess();

        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
        Assert.assertTrue(breaker.tryAcquirePermission());
    }

    @Test
    public void halfOpenFailureShouldReopenCircuit() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                1, 1, 100D, 1000L, 1, now::get);
        invokeFailure(breaker);

        now.addAndGet(1_000_000_000L);
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onFailure();

        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
        Assert.assertFalse(breaker.tryAcquirePermission());
    }

    @Test
    public void shouldOpenWhenSlowCallRateReachesThreshold() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                4, 4, 50D, 100L, 50D, 1000L, 1, now::get);

        // 前 3 次未达到 minimumCalls=4，即便 2 次慢调用也不触发熔断
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(20L));
        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());

        // 第 4 次快速成功：失败率 0%，慢调用比例 50% >= 50%，触发 OPEN
        invokeSuccess(breaker, millisToNanos(20L));
        Assert.assertEquals(0D, breaker.failureRate(), 0.001D);
        Assert.assertEquals(50D, breaker.slowCallRate(), 0.001D);
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
        Assert.assertFalse(breaker.tryAcquirePermission());
    }

    @Test
    public void shouldEvictOldSlowCallsInSlidingWindow() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                4, 4, 80D, 100L, 75D, 1000L, 1, now::get);

        // 窗口：[慢, 慢, 快, 快] -> 慢调用率 50% < 75%
        invokeSuccess(breaker, millisToNanos(120L));
        invokeSuccess(breaker, millisToNanos(120L));
        invokeSuccess(breaker, millisToNanos(10L));
        invokeSuccess(breaker, millisToNanos(10L));
        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
        Assert.assertEquals(50D, breaker.slowCallRate(), 0.001D);

        // 再来 2 次快调用淘汰最老的 2 次慢调用，窗口变为 [快, 快, 快, 快] -> 0%
        invokeSuccess(breaker, millisToNanos(10L));
        invokeSuccess(breaker, millisToNanos(10L));
        Assert.assertEquals(0D, breaker.slowCallRate(), 0.001D);

        // 再来 3 次慢调用：窗口变为 [快, 慢, 慢, 慢] -> 75% >= 75%，触发 OPEN
        invokeSuccess(breaker, millisToNanos(100L));
        invokeSuccess(breaker, millisToNanos(100L));
        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
        invokeSuccess(breaker, millisToNanos(100L));
        Assert.assertEquals(75D, breaker.slowCallRate(), 0.001D);
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
    }

    @Test
    public void shouldCountSlowFailedCallInBothFailureAndSlowRates() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                4, 4, 80D, 100L, 50D, 1000L, 1, now::get);

        // 1 次慢失败 + 1 次慢成功 + 2 次快成功：失败率 25% (<80%)，慢调用率 50% (>=50%)
        invokeFailure(breaker, millisToNanos(200L));
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(10L));
        invokeSuccess(breaker, millisToNanos(10L));

        Assert.assertEquals(25D, breaker.failureRate(), 0.001D);
        Assert.assertEquals(50D, breaker.slowCallRate(), 0.001D);
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
    }

    @Test
    public void halfOpenShouldEvaluateSlowCallRateAndShortCircuitWhenGuaranteedToOpen() {
        AtomicLong now = new AtomicLong();
        // 半开允许 4 次探测，慢调用比例阈值 50%
        CircuitBreaker breaker = new CircuitBreaker(
                2, 2, 50D, 100L, 50D, 1000L, 4, now::get);

        // 触发 OPEN
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(150L));
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());

        // 第一次半开：1 慢 + 3 快（25% < 50%），应恢复 CLOSED 并清空窗口
        now.addAndGet(1_000_000_000L);
        Assert.assertEquals(CircuitBreaker.State.HALF_OPEN, breaker.state());
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(10L));
        invokeSuccess(breaker, millisToNanos(10L));
        invokeSuccess(breaker, millisToNanos(10L));
        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
        Assert.assertEquals(0D, breaker.slowCallRate(), 0.001D);

        // 再次触发 OPEN
        invokeSuccess(breaker, millisToNanos(150L));
        invokeSuccess(breaker, millisToNanos(150L));
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());

        // 第二次半开：前 2 次均为慢调用（2/4 = 50% >= 50%），应立即短路重回 OPEN
        now.addAndGet(1_000_000_000L);
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onSuccess(millisToNanos(150L));
        Assert.assertEquals(CircuitBreaker.State.HALF_OPEN, breaker.state());

        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onSuccess(millisToNanos(150L));
        Assert.assertEquals(CircuitBreaker.State.OPEN, breaker.state());
        Assert.assertFalse(breaker.tryAcquirePermission());
    }

    @Test
    public void shouldDisableSlowCallDetectionWhenDurationThresholdIsZero() {
        AtomicLong now = new AtomicLong();
        CircuitBreaker breaker = new CircuitBreaker(
                2, 2, 50D, 0L, 50D, 1000L, 1, now::get);

        invokeSuccess(breaker, millisToNanos(10_000L));
        invokeSuccess(breaker, millisToNanos(10_000L));

        Assert.assertEquals(0D, breaker.slowCallRate(), 0.001D);
        Assert.assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
    }

    @Test
    public void managerShouldRebuildBreakerWhenSlowCallConfigChanges() {
        RpcConfig config = new RpcConfig();
        config.setCircuitBreakerSlowCallDurationThresholdMillis(1000L);
        config.setCircuitBreakerSlowCallRateThreshold(50D);

        CircuitBreaker first = CircuitBreakerManager.getOrCreate("127.0.0.1:8080", config);
        Assert.assertSame(first, CircuitBreakerManager.getOrCreate("127.0.0.1:8080", config));

        config.setCircuitBreakerSlowCallDurationThresholdMillis(500L);
        CircuitBreaker second = CircuitBreakerManager.getOrCreate("127.0.0.1:8080", config);
        Assert.assertNotSame(first, second);

        config.setCircuitBreakerSlowCallRateThreshold(30D);
        CircuitBreaker third = CircuitBreakerManager.getOrCreate("127.0.0.1:8080", config);
        Assert.assertNotSame(second, third);
    }

    private void invokeSuccess(CircuitBreaker breaker) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onSuccess();
    }

    private void invokeSuccess(CircuitBreaker breaker, long durationNanos) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onSuccess(durationNanos);
    }

    private void invokeFailure(CircuitBreaker breaker) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onFailure();
    }

    private void invokeFailure(CircuitBreaker breaker, long durationNanos) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onFailure(durationNanos);
    }

    private static long millisToNanos(long millis) {
        return millis * 1_000_000L;
    }
}
