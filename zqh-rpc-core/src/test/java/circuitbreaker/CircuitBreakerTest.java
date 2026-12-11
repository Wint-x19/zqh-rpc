package circuitbreaker;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

public class CircuitBreakerTest {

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

    private void invokeSuccess(CircuitBreaker breaker) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onSuccess();
    }

    private void invokeFailure(CircuitBreaker breaker) {
        Assert.assertTrue(breaker.tryAcquirePermission());
        breaker.onFailure();
    }
}
