package circuitbreaker;

import config.RpcConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** 每个服务实例地址维护独立熔断状态。 */
public final class CircuitBreakerManager {

    private static final Map<String, CircuitBreaker> BREAKERS = new ConcurrentHashMap<>();

    private CircuitBreakerManager() {
    }

    public static CircuitBreaker getOrCreate(String instanceKey, RpcConfig config) {
        if (instanceKey == null || instanceKey.trim().isEmpty() || config == null) {
            throw new IllegalArgumentException("instanceKey 和 config 不能为空");
        }
        CircuitBreaker existing = BREAKERS.get(instanceKey);
        if (matches(existing, config)) {
            return existing;
        }
        return BREAKERS.compute(instanceKey, (ignored, current) -> {
            if (matches(current, config)) {
                return current;
            }
            return new CircuitBreaker(
                    config.getCircuitBreakerWindowSize(),
                    config.getCircuitBreakerMinimumCalls(),
                    config.getCircuitBreakerFailureRateThreshold(),
                    config.getCircuitBreakerSlowCallDurationThresholdMillis(),
                    config.getCircuitBreakerSlowCallRateThreshold(),
                    config.getCircuitBreakerOpenDurationMillis(),
                    config.getCircuitBreakerHalfOpenPermittedCalls());
        });
    }

    private static boolean matches(CircuitBreaker breaker, RpcConfig config) {
        return breaker != null && breaker.matches(
                config.getCircuitBreakerWindowSize(),
                config.getCircuitBreakerMinimumCalls(),
                config.getCircuitBreakerFailureRateThreshold(),
                config.getCircuitBreakerSlowCallDurationThresholdMillis(),
                config.getCircuitBreakerSlowCallRateThreshold(),
                config.getCircuitBreakerOpenDurationMillis(),
                config.getCircuitBreakerHalfOpenPermittedCalls());
    }

    public static void clear() {
        BREAKERS.clear();
    }

    static int size() {
        return BREAKERS.size();
    }
}
