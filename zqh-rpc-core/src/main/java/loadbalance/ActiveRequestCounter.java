package loadbalance;

import model.ServiceMetaInfo;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 服务实例在途活跃请求计数器（消费端视角），供最少活跃数优先（LeastActive）负载均衡使用。
 * 按实例地址（host:port）维护无锁原子计数，与熔断器粒度保持一致。
 */
public final class ActiveRequestCounter {

    private static final Map<String, AtomicInteger> ACTIVE_COUNTS = new ConcurrentHashMap<>();

    private ActiveRequestCounter() {
    }

    public static String instanceKey(ServiceMetaInfo instance) {
        if (instance == null) {
            return null;
        }
        if (instance.getServiceHost() != null && instance.getServicePort() != null) {
            return instance.getServiceHost() + ":" + instance.getServicePort();
        }
        return instance.getServiceNodeKey();
    }

    public static int getActiveCount(ServiceMetaInfo instance) {
        return getActiveCount(instanceKey(instance));
    }

    public static int getActiveCount(String instanceKey) {
        if (instanceKey == null || instanceKey.trim().isEmpty()) {
            return 0;
        }
        AtomicInteger counter = ACTIVE_COUNTS.get(instanceKey);
        return counter == null ? 0 : Math.max(0, counter.get());
    }

    public static int increment(ServiceMetaInfo instance) {
        return increment(instanceKey(instance));
    }

    public static int increment(String instanceKey) {
        if (instanceKey == null || instanceKey.trim().isEmpty()) {
            return 0;
        }
        AtomicInteger counter = ACTIVE_COUNTS.computeIfAbsent(
                instanceKey, ignored -> new AtomicInteger(0));
        return counter.incrementAndGet();
    }

    public static int decrement(ServiceMetaInfo instance) {
        return decrement(instanceKey(instance));
    }

    public static int decrement(String instanceKey) {
        if (instanceKey == null || instanceKey.trim().isEmpty()) {
            return 0;
        }
        AtomicInteger counter = ACTIVE_COUNTS.get(instanceKey);
        if (counter == null) {
            return 0;
        }
        while (true) {
            int current = counter.get();
            if (current <= 0) {
                return 0;
            }
            int next = current - 1;
            if (counter.compareAndSet(current, next)) {
                return next;
            }
        }
    }

    public static void clear() {
        ACTIVE_COUNTS.clear();
    }
}
