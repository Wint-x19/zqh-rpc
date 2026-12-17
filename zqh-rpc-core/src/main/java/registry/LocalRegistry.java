package registry;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本地服务注册表：支持注册实现类或现成单例（如 Spring Bean），并缓存服务实例与反射 Method 元数据。
 */
public class LocalRegistry {

    private static final Map<String, Class<?>> CLASS_MAP = new ConcurrentHashMap<>();
    private static final Map<String, Object> INSTANCE_MAP = new ConcurrentHashMap<>();
    private static final Map<MethodCacheKey, Method> METHOD_CACHE = new ConcurrentHashMap<>();

    /**
     * 按实现类注册服务（首次调用时懒创建并缓存单例实例）。
     */
    public static void register(String serviceName, Class<?> implClass) {
        if (serviceName == null || implClass == null) {
            throw new IllegalArgumentException("serviceName 和 implClass 不能为空");
        }
        CLASS_MAP.put(serviceName, implClass);
        INSTANCE_MAP.remove(serviceName);
        evictMethodCache(serviceName);
    }

    /**
     * 直接注册已管理的服务实例（例如 Spring 容器管理的 Bean），避免每次调用反射 newInstance。
     */
    public static void register(String serviceName, Object serviceInstance) {
        if (serviceName == null || serviceInstance == null) {
            throw new IllegalArgumentException("serviceName 和 serviceInstance 不能为空");
        }
        CLASS_MAP.put(serviceName, serviceInstance.getClass());
        INSTANCE_MAP.put(serviceName, serviceInstance);
        evictMethodCache(serviceName);
    }

    /**
     * 获取服务实现类。
     */
    public static Class<?> get(String serviceName) {
        return CLASS_MAP.get(serviceName);
    }

    /**
     * 获取缓存的服务单例实例。
     */
    public static Object getServiceInstance(String serviceName) {
        Object existing = INSTANCE_MAP.get(serviceName);
        if (existing != null) {
            return existing;
        }
        Class<?> implClass = CLASS_MAP.get(serviceName);
        if (implClass == null) {
            return null;
        }
        return INSTANCE_MAP.computeIfAbsent(serviceName, key -> instantiate(implClass));
    }

    /**
     * 获取并缓存服务方法元数据，避免热路径反复反射扫描类方法表。
     */
    public static Method getMethod(String serviceName,
                                   String methodName,
                                   Class<?>[] parameterTypes) throws NoSuchMethodException {
        Class<?> implClass = CLASS_MAP.get(serviceName);
        if (implClass == null) {
            throw new IllegalStateException("未找到本地服务: " + serviceName);
        }
        Class<?>[] normalizedParams = parameterTypes == null ? new Class<?>[0] : parameterTypes;
        MethodCacheKey cacheKey = new MethodCacheKey(serviceName, methodName, normalizedParams);
        Method cached = METHOD_CACHE.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        Method resolved = implClass.getMethod(methodName, normalizedParams);
        METHOD_CACHE.putIfAbsent(cacheKey, resolved);
        return resolved;
    }

    /**
     * 删除服务及其缓存的实例和方法元数据。
     */
    public static void remove(String serviceName) {
        CLASS_MAP.remove(serviceName);
        INSTANCE_MAP.remove(serviceName);
        evictMethodCache(serviceName);
    }

    /**
     * 获取所有已注册的服务名（用于热应用时重新注册）。
     */
    public static Set<String> keys() {
        return new HashSet<>(CLASS_MAP.keySet());
    }

    private static Object instantiate(Class<?> implClass) {
        try {
            Constructor<?> constructor = implClass.getDeclaredConstructor();
            constructor.setAccessible(true);
            return constructor.newInstance();
        } catch (Exception exception) {
            throw new IllegalStateException(
                    "实例化本地服务失败: " + implClass.getName(), exception);
        }
    }

    private static void evictMethodCache(String serviceName) {
        METHOD_CACHE.keySet().removeIf(key -> key.serviceName.equals(serviceName));
    }

    private static final class MethodCacheKey {
        private final String serviceName;
        private final String methodName;
        private final Class<?>[] parameterTypes;
        private final int hashCode;

        private MethodCacheKey(String serviceName, String methodName, Class<?>[] parameterTypes) {
            this.serviceName = serviceName;
            this.methodName = methodName;
            this.parameterTypes = parameterTypes.clone();
            this.hashCode = 31 * Objects.hash(serviceName, methodName)
                    + Arrays.hashCode(this.parameterTypes);
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof MethodCacheKey)) {
                return false;
            }
            MethodCacheKey that = (MethodCacheKey) other;
            return serviceName.equals(that.serviceName)
                    && methodName.equals(that.methodName)
                    && Arrays.equals(parameterTypes, that.parameterTypes);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
