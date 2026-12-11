package config;

import constant.RpcConstant;
import lombok.extern.slf4j.Slf4j;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiator;
import protocol.v2.ProtobufServiceRegistry;
import protocol.v2.ProtocolV2Support;
import registry.LocalRegistry;
import registry.Registry;
import registry.RegistryFactory;
import utils.ConfigUtils;

/**
 * 监听配置变更并进行热应用（端口、主机、注册中心地址）
 */
@Slf4j
public class ConfigChangeWatcher {

    private static volatile Registry currentRegistry;
    private static volatile server.VertxTcpServer currentServer;
    private static volatile boolean started = false;
    private static volatile Thread watcherThread;

    public static void setRegistry(Registry registry) {
        currentRegistry = registry;
        lifecycle.ProviderShutdownManager.getInstance().setRegistry(registry);
    }

    public static void setServer(server.VertxTcpServer server) {
        currentServer = server;
        lifecycle.ProviderShutdownManager.getInstance().setServer(server);
    }

    public static void start() {
        if (started) return;
        synchronized (ConfigChangeWatcher.class) {
            if (started) return;
            started = true;
            Thread t = new Thread(() -> {
                RpcConfig last = RpcApplication.getRpcConfig();
                RegistryConfig lastReg = last.getRegistryConfig();
                while (true) {
                    try {
                        Thread.sleep(1000);
                        RpcConfig latest = ConfigUtils.loadConfig(RpcConfig.class, RpcConstant.DEFAULT_CONFIG_PREFIX);
                        RegistryConfig latestReg = latest.getRegistryConfig();

                        boolean hostChanged = !safeEquals(latest.getServerHost(), last.getServerHost());
                        boolean portChanged = !safeEquals(latest.getServerPort(), last.getServerPort());
                        boolean registryAddrChanged = !safeEquals(latestReg.getAddress(), lastReg.getAddress());
                        boolean capabilityChanged = !safeEquals(latest.getSupportedSerializers(), last.getSupportedSerializers())
                                || !safeEquals(latest.getSupportedProtocolVersions(), last.getSupportedProtocolVersions());
                        boolean serializerPreferenceChanged = !safeEquals(latest.getSerializer(), last.getSerializer());
                        boolean ioBackpressureChanged = ioBackpressureChanged(last, latest);
                        boolean resilienceChanged = resilienceChanged(last, latest);

                        if (portChanged) {
                            try {
                                if (currentServer != null) {
                                    currentServer.stop();
                                    currentServer.doStart(latest.getServerPort());
                                    log.info("serverPort 变更，已热重启到端口 {}", latest.getServerPort());
                                    System.out.println("端口变更"+latest.getServerPort());
                                } else {
                                    log.warn("检测到 serverPort 变更，但当前服务器实例为 null，无法热重启");
                                    System.out.println("检测到 serverPort 变更，但当前服务器实例为 null，无法热重启");
                                }
                            } catch (Exception e) {
                                log.error("热重启服务器失败", e);
                                System.out.println("error");
                            }
                        }

                        if (registryAddrChanged) {
                            try {
                                if (currentRegistry != null) {
                                    currentRegistry.destroy();
                                }
                                RegistryConfig newRegCfg = latest.getRegistryConfig();
                                Registry newRegistry = RegistryFactory.getInstance(newRegCfg.getRegistry());
                                newRegistry.init(newRegCfg);
                                currentRegistry = newRegistry;
                                lifecycle.ProviderShutdownManager.getInstance().setRegistry(newRegistry);
                                log.info("注册中心地址变更，已重新初始化: {}", newRegCfg.getAddress());
                            } catch (Exception e) {
                                log.error("重新初始化注册中心失败", e);
                            }
                        }

                        if (hostChanged || portChanged || registryAddrChanged || capabilityChanged) {
                            try {
                                // 需要 重新注册所有服务
                                reRegisterAllServices(last, latest);
                            } catch (Exception e) {
                                log.error("重新注册服务失败", e);
                            }
                        }

                        if (hostChanged || portChanged || registryAddrChanged
                                || capabilityChanged || serializerPreferenceChanged
                                || ioBackpressureChanged) {
                            server.tcp.VertxTcpClient.clearConnections();
                            server.tcp.VertxProtobufClient.clearConnections();
                        }

                        if (resilienceChanged) {
                            ratelimit.RateLimiterManager.clear();
                            circuitbreaker.CircuitBreakerManager.clear();
                        }

                        // 热路径不重新解析文件，由监听线程一次性发布不可变式配置快照。
                        RpcApplication.replaceConfig(latest);
                        last = latest;
                        lastReg = latest.getRegistryConfig();
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    } catch (Exception e) {
                        log.error("配置监听线程异常", e);
                    }
                }
            }, "rpc-config-watcher");
            t.setDaemon(true);
            watcherThread = t;
            t.start();
        }
    }

    /** 优雅下线时停止配置监听线程，避免摘除实例后又被热更新流程重新注册。 */
    public static void stop() {
        Thread thread;
        synchronized (ConfigChangeWatcher.class) {
            thread = watcherThread;
            watcherThread = null;
            started = false;
        }
        if (thread == null || thread == Thread.currentThread()) {
            return;
        }
        thread.interrupt();
        try {
            thread.join(1000L);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean safeEquals(Object a, Object b) {
        if (a == b) return true;
        if (a == null || b == null) return false;
        return a.equals(b);
    }

    private static boolean resilienceChanged(RpcConfig oldConfig, RpcConfig newConfig) {
        return oldConfig.isClientRateLimitEnabled() != newConfig.isClientRateLimitEnabled()
                || oldConfig.getClientRateLimitCapacity() != newConfig.getClientRateLimitCapacity()
                || Double.compare(oldConfig.getClientRateLimitTokensPerSecond(),
                newConfig.getClientRateLimitTokensPerSecond()) != 0
                || oldConfig.isServerRateLimitEnabled() != newConfig.isServerRateLimitEnabled()
                || oldConfig.getServerRateLimitCapacity() != newConfig.getServerRateLimitCapacity()
                || Double.compare(oldConfig.getServerRateLimitTokensPerSecond(),
                newConfig.getServerRateLimitTokensPerSecond()) != 0
                || oldConfig.isCircuitBreakerEnabled() != newConfig.isCircuitBreakerEnabled()
                || oldConfig.getCircuitBreakerWindowSize() != newConfig.getCircuitBreakerWindowSize()
                || oldConfig.getCircuitBreakerMinimumCalls() != newConfig.getCircuitBreakerMinimumCalls()
                || Double.compare(oldConfig.getCircuitBreakerFailureRateThreshold(),
                newConfig.getCircuitBreakerFailureRateThreshold()) != 0
                || oldConfig.getCircuitBreakerOpenDurationMillis()
                != newConfig.getCircuitBreakerOpenDurationMillis()
                || oldConfig.getCircuitBreakerHalfOpenPermittedCalls()
                != newConfig.getCircuitBreakerHalfOpenPermittedCalls();
    }

    private static boolean ioBackpressureChanged(RpcConfig oldConfig, RpcConfig newConfig) {
        return oldConfig.isIoBackpressureEnabled() != newConfig.isIoBackpressureEnabled()
                || oldConfig.getClientWriteQueueHighWaterMarkBytes()
                != newConfig.getClientWriteQueueHighWaterMarkBytes()
                || oldConfig.getServerWriteQueueHighWaterMarkBytes()
                != newConfig.getServerWriteQueueHighWaterMarkBytes();
    }

    private static void reRegisterAllServices(RpcConfig oldCfg, RpcConfig newCfg) {
        java.util.Set<String> serviceNames = LocalRegistry.keys();
        java.util.Set<String> protobufServices = ProtobufServiceRegistry.services();
        if ((serviceNames == null || serviceNames.isEmpty()) && protobufServices.isEmpty()) {
            log.info("本地无已注册服务，跳过重新注册");
            return;
        }
        for (String serviceName : serviceNames == null
                ? java.util.Collections.<String>emptySet() : serviceNames) {
            try {
                ServiceMetaInfo oldMeta = new ServiceMetaInfo();
                oldMeta.setServiceName(serviceName);
                oldMeta.setServiceHost(oldCfg.getServerHost());
                oldMeta.setServicePort(oldCfg.getServerPort());
                if (currentRegistry != null) {
                    currentRegistry.unRegister(oldMeta);
                    lifecycle.ProviderShutdownManager.getInstance()
                            .untrackRegisteredService(oldMeta);
                    System.out.println("服务移除注册中心成功");
                }


                ServiceMetaInfo newMeta = new ServiceMetaInfo();
                newMeta.setServiceName(serviceName);
                newMeta.setServiceHost(newCfg.getServerHost());
                newMeta.setServicePort(newCfg.getServerPort());
                ProtocolNegotiator.applyProviderCapabilities(newMeta, newCfg);
                if (currentRegistry != null) {
                    currentRegistry.register(newMeta);
                    lifecycle.ProviderShutdownManager.getInstance()
                            .trackRegisteredService(newMeta);
                    System.out.println("服务重新注册成功");
                }
            } catch (Exception e) {
                log.error("服务 {} 重新注册失败", serviceName, e);
            }
        }

        for (String serviceName : protobufServices) {
            try {
                ServiceMetaInfo oldMeta = new ServiceMetaInfo();
                oldMeta.setServiceName(serviceName);
                oldMeta.setServiceHost(oldCfg.getServerHost());
                oldMeta.setServicePort(oldCfg.getServerPort());
                if (currentRegistry != null) {
                    currentRegistry.unRegister(oldMeta);
                    lifecycle.ProviderShutdownManager.getInstance()
                            .untrackRegisteredService(oldMeta);
                }

                ServiceMetaInfo newMeta = new ServiceMetaInfo();
                newMeta.setServiceName(serviceName);
                newMeta.setServiceHost(newCfg.getServerHost());
                newMeta.setServicePort(newCfg.getServerPort());
                ProtocolV2Support.applyProviderCapabilities(newMeta);
                if (currentRegistry != null) {
                    currentRegistry.register(newMeta);
                    lifecycle.ProviderShutdownManager.getInstance()
                            .trackRegisteredService(newMeta);
                }
            } catch (Exception e) {
                log.error("V2 服务 {} 重新注册失败", serviceName, e);
            }
        }
    }
}
