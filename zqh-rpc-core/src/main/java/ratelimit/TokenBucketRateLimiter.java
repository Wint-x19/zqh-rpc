package ratelimit;

import java.util.function.LongSupplier;

/**
 * 无后台补充线程的令牌桶：每次获取令牌时按时间差惰性补充。
 */
public final class TokenBucketRateLimiter {

    private static final double NANOS_PER_SECOND = 1_000_000_000D;

    private final long capacity;
    private final double refillTokensPerSecond;
    private final LongSupplier nanoTime;

    private double availableTokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(long capacity, double refillTokensPerSecond) {
        this(capacity, refillTokensPerSecond, System::nanoTime);
    }

    TokenBucketRateLimiter(long capacity,
                           double refillTokensPerSecond,
                           LongSupplier nanoTime) {
        if (capacity <= 0L) {
            throw new IllegalArgumentException("capacity 必须大于 0");
        }
        if (refillTokensPerSecond <= 0D
                || Double.isInfinite(refillTokensPerSecond)
                || Double.isNaN(refillTokensPerSecond)) {
            throw new IllegalArgumentException("refillTokensPerSecond 必须是有限正数");
        }
        if (nanoTime == null) {
            throw new IllegalArgumentException("nanoTime 不能为空");
        }
        this.capacity = capacity;
        this.refillTokensPerSecond = refillTokensPerSecond;
        this.nanoTime = nanoTime;
        this.availableTokens = capacity;
        this.lastRefillNanos = nanoTime.getAsLong();
    }

    public boolean tryAcquire() {
        return tryAcquire(1L);
    }

    public synchronized boolean tryAcquire(long permits) {
        if (permits <= 0L || permits > capacity) {
            throw new IllegalArgumentException("permits 必须介于 1 和 capacity 之间");
        }
        refill();
        if (availableTokens < permits) {
            return false;
        }
        availableTokens -= permits;
        return true;
    }

    public synchronized double availableTokens() {
        refill();
        return availableTokens;
    }

    public long capacity() {
        return capacity;
    }

    public double refillTokensPerSecond() {
        return refillTokensPerSecond;
    }

    boolean matches(long expectedCapacity, double expectedRefillTokensPerSecond) {
        return capacity == expectedCapacity
                && Double.compare(refillTokensPerSecond, expectedRefillTokensPerSecond) == 0;
    }

    private void refill() {
        long now = nanoTime.getAsLong();
        long elapsed = now - lastRefillNanos;
        if (elapsed <= 0L) {
            return;
        }
        double refill = elapsed * refillTokensPerSecond / NANOS_PER_SECOND;
        availableTokens = Math.min(capacity, availableTokens + refill);
        lastRefillNanos = now;
    }
}
