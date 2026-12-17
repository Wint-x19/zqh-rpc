package registry;

import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.naming.NamingFactory;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.Event;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.pojo.Instance;
import config.RegistryConfig;
import lombok.extern.slf4j.Slf4j;
import model.ServiceMetaInfo;
import protocol.ProtocolNegotiator;
import protocol.protobuf.ProtobufProtocolSupport;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;

/**
 * 基于 Nacos 的注册中心实现
 */
@Slf4j
public class NacosRegistry implements Registry {

    private NamingService namingService;
    private final RegistryServiceCache registryServiceCache = new RegistryServiceCache();
    private final Set<String> subscribedServiceSet = new ConcurrentSkipListSet<>();
    /**
     * 本机已注册到 Nacos 的实例集合（用于销毁时批量注销）
     * 格式：serviceName#ip:port
     */
    private final Set<String> localRegisteredInstanceSet = new ConcurrentSkipListSet<>();

    @Override
    public void init(RegistryConfig registryConfig) {
        try {
            Properties properties = new Properties();
            // Nacos SERVER_ADDR 不需要协议前缀，做一次规整
            String addr = normalizeServerAddr(registryConfig.getAddress());
            properties.put(PropertyKeyConst.SERVER_ADDR, addr);
            if (registryConfig.getUsername() != null) {
                properties.put(PropertyKeyConst.USERNAME, registryConfig.getUsername());
            }
            if (registryConfig.getPassword() != null) {
                properties.put(PropertyKeyConst.PASSWORD, registryConfig.getPassword());
            }
            namingService = NamingFactory.createNamingService(properties);
            log.info("Nacos 注册中心初始化成功，addr={}", addr);
        } catch (Exception e) {
            throw new RuntimeException("初始化 Nacos 注册中心失败", e);
        }
    }

    private String normalizeServerAddr(String raw) {
        if (raw == null) return "localhost:8848";
        String val = raw.trim();
        if (val.startsWith("http://")) {
            val = val.substring("http://".length());
        } else if (val.startsWith("https://")) {
            val = val.substring("https://".length());
        }
        return val;
    }

    @Override
    public void register(ServiceMetaInfo serviceMetaInfo) throws Exception {
        ensureReady();
        // 使用 serviceKey 作为 Nacos 的服务名，区分不同版本
        String serviceName = serviceMetaInfo.getServiceKey();

        Instance instance = new Instance();
        instance.setIp(serviceMetaInfo.getServiceHost());
        instance.setPort(serviceMetaInfo.getServicePort());
        instance.setHealthy(true);
        instance.setEnabled(true);
        // 临时实例，服务端会根据心跳检测是否过期
        instance.setEphemeral(true);
        java.util.Map<String, String> metadata = new java.util.HashMap<>();
        metadata.put("serviceHost", serviceMetaInfo.getServiceHost());
        metadata.put("servicePort", String.valueOf(serviceMetaInfo.getServicePort()));
        metadata.put("serviceVersion", serviceMetaInfo.getServiceVersion());
        metadata.put("serviceName", serviceMetaInfo.getServiceName());
        metadata.put("supportedSerializers",
                ProtocolNegotiator.joinSerializers(serviceMetaInfo.getSupportedSerializers()));
        metadata.put("supportedProtocolVersions",
                ProtocolNegotiator.joinProtocolVersions(serviceMetaInfo.getSupportedProtocolVersions()));
        metadata.put("supportedWireProtocols",
                ProtobufProtocolSupport.join(serviceMetaInfo.getSupportedWireProtocols()));
        metadata.put("supportedSchemas",
                ProtobufProtocolSupport.join(serviceMetaInfo.getSupportedSchemas()));
        metadata.put("supportedSchemaVersions",
                ProtobufProtocolSupport.join(serviceMetaInfo.getSupportedSchemaVersions()));
        metadata.put("supportedPayloadCodecs",
                ProtobufProtocolSupport.join(serviceMetaInfo.getSupportedPayloadCodecs()));
        // 默认心跳参数（5s 心跳、15s 超时、30s 删除）
        metadata.put("preserved.heart.beat.interval", "5000");
        metadata.put("preserved.heart.beat.timeout", "15000");
        metadata.put("preserved.ip.delete.timeout", "30000");
        instance.setMetadata(metadata);

        namingService.registerInstance(serviceName, instance);
        // 记录本机注册的实例，便于销毁时批量注销
        localRegisteredInstanceSet.add(serviceName + "#" + serviceMetaInfo.getServiceHost() + ":" + serviceMetaInfo.getServicePort());
        log.info("Nacos 注册实例成功: {} -> {}:{}", serviceName,
                serviceMetaInfo.getServiceHost(), serviceMetaInfo.getServicePort());
    }

    @Override
    public void unRegister(ServiceMetaInfo serviceMetaInfo) {
        try {
            ensureReady();
            String serviceName = serviceMetaInfo.getServiceKey();
            namingService.deregisterInstance(serviceName,
                    serviceMetaInfo.getServiceHost(), serviceMetaInfo.getServicePort());
            localRegisteredInstanceSet.remove(serviceName + "#" + serviceMetaInfo.getServiceHost() + ":" + serviceMetaInfo.getServicePort());
            log.info("Nacos 注销实例成功: {} -> {}:{}", serviceName,
                    serviceMetaInfo.getServiceHost(), serviceMetaInfo.getServicePort());
        } catch (Exception e) {
            log.error("Nacos 注销实例失败", e);
        }
    }

    @Override
    public List<ServiceMetaInfo> serviceDiscovery(String serviceKey) {
        // 本地缓存命中
        List<ServiceMetaInfo> cached = registryServiceCache.readCache();
        if (cached != null) {
            return cached;
        }
        try {
            ensureReady();
            // 拉取所有实例（只要健康实例）
            List<com.alibaba.nacos.api.naming.pojo.Instance> instances = namingService.selectInstances(serviceKey, true);
            List<ServiceMetaInfo> list = new ArrayList<>();
            for (com.alibaba.nacos.api.naming.pojo.Instance inst : instances) {
                ServiceMetaInfo meta = new ServiceMetaInfo();
                meta.setServiceHost(inst.getIp());
                meta.setServicePort(inst.getPort());
                // 从 serviceKey 回填服务名和版本
                String[] parts = serviceKey.split(":");
                if (parts.length > 0) meta.setServiceName(parts[0]);
                if (parts.length > 1) meta.setServiceVersion(parts[1]);
                java.util.Map<String, String> metadata = inst.getMetadata();
                if (metadata != null) {
                    meta.setSupportedSerializers(ProtocolNegotiator.parseSerializers(
                            metadata.get("supportedSerializers")));
                    meta.setSupportedProtocolVersions(ProtocolNegotiator.parseProtocolVersions(
                            metadata.get("supportedProtocolVersions")));
                    meta.setSupportedWireProtocols(ProtobufProtocolSupport.parse(
                            metadata.get("supportedWireProtocols")));
                    meta.setSupportedSchemas(ProtobufProtocolSupport.parse(
                            metadata.get("supportedSchemas")));
                    meta.setSupportedSchemaVersions(ProtobufProtocolSupport.parse(
                            metadata.get("supportedSchemaVersions")));
                    meta.setSupportedPayloadCodecs(ProtobufProtocolSupport.parse(
                            metadata.get("supportedPayloadCodecs")));
                }
                list.add(meta);
            }
            // 订阅变更，变更时清理缓存
            watch(serviceKey + "/subscribe");
            registryServiceCache.writeCache(list);
            return list;
        } catch (Exception e) {
            throw new RuntimeException("Nacos 获取服务列表失败", e);
        }
    }

    @Override
    public void destroy() {
        NamingService activeNamingService = namingService;
        if (activeNamingService == null) {
            return;
        }
        // 先注销实例停止 Nacos 心跳，再关闭订阅线程和注册中心客户端。
        try {
            for (String key : localRegisteredInstanceSet) {
                try {
                    int sep = key.indexOf('#');
                    String serviceName = sep > 0 ? key.substring(0, sep) : key;
                    String addr = sep > 0 ? key.substring(sep + 1) : "";
                    int colon = addr.lastIndexOf(':');
                    String ip = colon > 0 ? addr.substring(0, colon) : addr;
                    int port = colon > 0 ? Integer.parseInt(addr.substring(colon + 1)) : 0;
                    if (ip != null && port > 0) {
                        activeNamingService.deregisterInstance(serviceName, ip, port);
                        log.info("Nacos 销毁时注销实例: {} -> {}:{}", serviceName, ip, port);
                    }
                } catch (Exception ex) {
                    log.warn("销毁时注销实例失败: {}", key, ex);
                }
            }
        } catch (Exception e) {
            log.error("销毁 Nacos 注册中心时发生错误", e);
        } finally {
            try {
                activeNamingService.shutDown();
            } catch (Exception exception) {
                log.warn("关闭 Nacos 客户端失败", exception);
            }
            namingService = null;
            registryServiceCache.clearCache();
            subscribedServiceSet.clear();
            localRegisteredInstanceSet.clear();
        }
    }

    @Override
    public void heartBeat() {
        // Nacos 客户端会自动维护临时实例的心跳，无需手动续约
    }

    @Override
    public void watch(String serviceNodeKey) {
        // Etcd 的 watch 传的是完整节点 key，这里按约定从前半段提取 serviceKey
        String serviceKey = serviceNodeKey;
        int idx = serviceNodeKey.indexOf('/');
        if (idx > 0) {
            serviceKey = serviceNodeKey.substring(0, idx);
        }
        if (subscribedServiceSet.contains(serviceKey)) {
            return;
        }
        try {
            ensureReady();
            namingService.subscribe(serviceKey, new EventListener() {
                @Override
                public void onEvent(Event event) {
                    // 任何变更都清空本地缓存，触发下次拉取
                    registryServiceCache.clearCache();
//                    log.info("Nacos 订阅事件触发，清理本地服务缓存，service={}", serviceKey);
                }
            });
            subscribedServiceSet.add(serviceKey);
        } catch (Exception e) {
            log.error("订阅 Nacos 服务变更失败, serviceKey=" + serviceKey, e);
        }
    }

    private void ensureReady() {
        if (namingService == null) {
            throw new IllegalStateException("Nacos 未初始化");
        }
    }
}
