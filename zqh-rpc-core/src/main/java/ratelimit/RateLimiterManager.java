package ratelimit;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** 按服务/方法维度复用令牌桶。 */
public final class RateLimiterManager {

    private static final int MAX_BUCKETS = 10_000;
    private static final Map<String, TokenBucketRateLimiter> LIMITERS =
            new ConcurrentHashMap<>();

    private RateLimiterManager() {
    }

    public static TokenBucketRateLimiter getOrCreate(
            String key,
            long capacity,
            double refillTokensPerSecond) {
        if (key == null || key.trim().isEmpty()) {
            throw new IllegalArgumentException("限流 key 不能为空");
        }
        TokenBucketRateLimiter existing = LIMITERS.get(key);
        if (existing != null && existing.matches(capacity, refillTokensPerSecond)) {
            return existing;
        }
        synchronized (LIMITERS) {
            String actualKey = key;
            if (!LIMITERS.containsKey(actualKey) && LIMITERS.size() >= MAX_BUCKETS) {
                // 防止攻击者通过随机 service/method 制造无界的限流桶。
                int separator = key.indexOf(':');
                String namespace = separator > 0 ? key.substring(0, separator) : "rpc";
                actualKey = namespace + ":__overflow__";
            }
            return LIMITERS.compute(actualKey, (ignored, current) -> {
                if (current != null && current.matches(capacity, refillTokensPerSecond)) {
                    return current;
                }
                return new TokenBucketRateLimiter(capacity, refillTokensPerSecond);
            });
        }
    }

    public static void clear() {
        LIMITERS.clear();
    }

    static int size() {
        return LIMITERS.size();
    }
}
