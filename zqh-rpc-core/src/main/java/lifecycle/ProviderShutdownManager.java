package lifecycle;

import config.ConfigChangeWatcher;
import config.RpcApplication;
import config.RpcConfig;
import model.ServiceMetaInfo;
import registry.Registry;
import server.VertxTcpServer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/** 提供者四阶段优雅下线协调器，同时作为普通应用和 Spring 容器的统一关闭入口。 */
public class ProviderShutdownManager {

    private static final ProviderShutdownManager INSTANCE = new ProviderShutdownManager();
    private static final AtomicBoolean HOOK_INSTALLED = new AtomicBoolean(false);

    private final Map<String, ServiceMetaInfo> registeredServices = new ConcurrentHashMap<>();
    private final AtomicBoolean shutdownStarted = new AtomicBoolean(false);
    private final CountDownLatch shutdownFinished = new CountDownLatch(1);
    private volatile Registry registry;
    private volatile VertxTcpServer server;
    private volatile Phase phase = Phase.RUNNING;
    private volatile ShutdownReport shutdownReport;

    public static ProviderShutdownManager getInstance() {
        return INSTANCE;
    }

    public void setRegistry(Registry registry) {
        this.registry = registry;
    }

    public void setServer(VertxTcpServer server) {
        this.server = server;
    }

    /** 成功写入注册中心后调用，用于第一阶段精确摘除本进程发布的实例。 */
    public void trackRegisteredService(ServiceMetaInfo serviceMetaInfo) {
        if (serviceMetaInfo == null) {
            return;
        }
        registeredServices.put(serviceIdentity(serviceMetaInfo), serviceMetaInfo);
    }

    public void untrackRegisteredService(ServiceMetaInfo serviceMetaInfo) {
        if (serviceMetaInfo != null) {
            registeredServices.remove(serviceIdentity(serviceMetaInfo));
        }
    }

    /** 安装一次 JVM Hook；真正的资源销毁全部委托给四阶段流程。 */
    public void installShutdownHook() {
        if (HOOK_INSTALLED.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    shutdown();
                } catch (Throwable throwable) {
                    System.err.println("RPC 优雅下线失败: " + throwable.getMessage());
                }
            }, "rpc-provider-graceful-shutdown"));
        }
    }

    public ShutdownReport shutdown() {
        RpcConfig config = RpcApplication.getRpcConfig();
        boolean hasProviderResources = server != null || !registeredServices.isEmpty();
        boolean graceful = config.isGracefulShutdownEnabled() && hasProviderResources;
        return shutdown(
                graceful ? config.getGracefulShutdownQuietPeriodMillis() : 0L,
                graceful ? config.getGracefulShutdownDrainTimeoutMillis() : 0L,
                config.getGracefulShutdownResourceTimeoutMillis());
    }

    public ShutdownReport shutdown(long quietPeriodMillis,
                                   long drainTimeoutMillis,
                                   long resourceTimeoutMillis) {
        if (!shutdownStarted.compareAndSet(false, true)) {
            awaitExistingShutdown();
            return shutdownReport;
        }

        long startedAt = System.nanoTime();
        List<String> errors = new ArrayList<>();
        boolean drained = true;
        boolean resourcesClosed = true;
        boolean interrupted = false;
        try {
            // 第一阶段：先摘除注册信息，阻止消费者发现并路由新的流量。
            phase = Phase.DEREGISTERING;
            System.out.println("RPC graceful shutdown phase 1/4: deregister instances");
            try {
                ConfigChangeWatcher.stop();
            } catch (RuntimeException exception) {
                errors.add("停止配置监听失败: " + safeMessage(exception));
            }
            Registry activeRegistry = registry;
            if (activeRegistry != null) {
                for (ServiceMetaInfo service : new ArrayList<>(registeredServices.values())) {
                    try {
                        activeRegistry.unRegister(service);
                        registeredServices.remove(serviceIdentity(service));
                    } catch (RuntimeException exception) {
                        errors.add("注销服务失败 " + serviceIdentity(service) + ": "
                                + safeMessage(exception));
                    }
                }
            }

            // 第二阶段：服务仍正常处理请求，等待注册中心通知和消费者缓存收敛。
            phase = Phase.QUIET_PERIOD;
            System.out.println("RPC graceful shutdown phase 2/4: quiet period");
            try {
                sleep(Math.max(0L, quietPeriodMillis));
            } catch (InterruptedException exception) {
                interrupted = true;
                errors.add("冷静期被中断");
            } catch (RuntimeException exception) {
                errors.add("冷静期执行失败: " + safeMessage(exception));
            }

            // 第三阶段：长连接仍保留，但新业务请求收到 SERVER_DRAINING 并自动换址。
            phase = Phase.DRAINING;
            System.out.println("RPC graceful shutdown phase 3/4: drain in-flight requests");
            VertxTcpServer activeServer = server;
            if (activeServer != null) {
                try {
                    activeServer.beginDraining();
                    drained = activeServer.awaitInFlightRequests(
                            Math.max(0L, drainTimeoutMillis));
                    if (!drained) {
                        errors.add("等待在途请求超时，remaining="
                                + activeServer.getInFlightRequestCount());
                    }
                } catch (InterruptedException exception) {
                    interrupted = true;
                    drained = false;
                    errors.add("等待在途请求被中断");
                } catch (RuntimeException exception) {
                    drained = false;
                    errors.add("排空在途请求失败: " + safeMessage(exception));
                }
            }

            // 第四阶段：关闭监听、长连接和 EventLoop，再停止心跳并关闭注册中心客户端。
            phase = Phase.STOPPING_RESOURCES;
            System.out.println("RPC graceful shutdown phase 4/4: close resources");
            if (activeServer != null) {
                try {
                    resourcesClosed = activeServer.stop(
                            Math.max(1L, resourceTimeoutMillis));
                    if (!resourcesClosed) {
                        errors.add("关闭 TCP 连接或 EventLoop 超时");
                    }
                } catch (InterruptedException exception) {
                    interrupted = true;
                    resourcesClosed = false;
                    errors.add("关闭 TCP 资源被中断");
                } catch (RuntimeException exception) {
                    resourcesClosed = false;
                    errors.add("关闭 TCP 资源失败: " + safeMessage(exception));
                }
            }
            if (activeRegistry != null) {
                try {
                    activeRegistry.destroy();
                } catch (RuntimeException exception) {
                    resourcesClosed = false;
                    errors.add("关闭注册中心资源失败: " + safeMessage(exception));
                }
            }
        } finally {
            phase = Phase.TERMINATED;
            shutdownReport = new ShutdownReport(
                    drained,
                    resourcesClosed,
                    (System.nanoTime() - startedAt) / 1_000_000L,
                    errors);
            shutdownFinished.countDown();
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        return shutdownReport;
    }

    public Phase getPhase() {
        return phase;
    }

    public int getTrackedServiceCount() {
        return registeredServices.size();
    }

    protected void sleep(long millis) throws InterruptedException {
        if (millis > 0L) {
            Thread.sleep(millis);
        }
    }

    private void awaitExistingShutdown() {
        boolean interrupted = false;
        while (true) {
            try {
                shutdownFinished.await();
                break;
            } catch (InterruptedException exception) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private String serviceIdentity(ServiceMetaInfo serviceMetaInfo) {
        return serviceMetaInfo.getServiceNodeKey();
    }

    private String safeMessage(Throwable throwable) {
        return throwable.getMessage() == null
                ? throwable.getClass().getSimpleName() : throwable.getMessage();
    }

    public enum Phase {
        RUNNING,
        DEREGISTERING,
        QUIET_PERIOD,
        DRAINING,
        STOPPING_RESOURCES,
        TERMINATED
    }

    public static final class ShutdownReport {
        private final boolean drained;
        private final boolean resourcesClosed;
        private final long durationMillis;
        private final List<String> errors;

        private ShutdownReport(boolean drained,
                               boolean resourcesClosed,
                               long durationMillis,
                               List<String> errors) {
            this.drained = drained;
            this.resourcesClosed = resourcesClosed;
            this.durationMillis = durationMillis;
            this.errors = Collections.unmodifiableList(new ArrayList<>(errors));
        }

        public boolean isDrained() {
            return drained;
        }

        public boolean isResourcesClosed() {
            return resourcesClosed;
        }

        public long getDurationMillis() {
            return durationMillis;
        }

        public List<String> getErrors() {
            return errors;
        }

        public boolean isSuccessful() {
            return drained && resourcesClosed && errors.isEmpty();
        }
    }
}
