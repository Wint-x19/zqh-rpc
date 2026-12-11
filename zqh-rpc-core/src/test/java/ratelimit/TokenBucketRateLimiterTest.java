package ratelimit;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

public class TokenBucketRateLimiterTest {

    @Test
    public void shouldLimitBurstAndRefillLazily() {
        AtomicLong now = new AtomicLong();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(
                2L, 2D, now::get);

        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertFalse(limiter.tryAcquire());

        now.addAndGet(500_000_000L);
        Assert.assertTrue(limiter.tryAcquire());
        Assert.assertFalse(limiter.tryAcquire());

        now.addAndGet(1_000_000_000L);
        Assert.assertEquals(2D, limiter.availableTokens(), 0.0001D);
    }
}
