package registry;


import cn.hutool.core.collection.CollUtil;
import cn.hutool.json.JSONUtil;
import config.RegistryConfig;
import io.etcd.jetcd.*;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.vertx.core.impl.ConcurrentHashSet;
import model.ServiceMetaInfo;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class EtcdRegistry implements Registry {

    private Client client;

    private KV kvClient;

    /**
     * 根节点
     */
    private static final String ETCD_ROOT_PATH = "/rpc/";

    /**
     * 本机注册的节点 key 集合（用于维护续期）
     */
    private final Set<String> localRegisterNodeKeySet = ConcurrentHashMap.newKeySet();
    private final Set<String> pendingRemovalNodeKeySet = ConcurrentHashMap.newKeySet();
    private final Object registrationLock = new Object();

    /**
     * 节点信息缓存
     */
    private final RegistryServiceCache registryServiceCache = new RegistryServiceCache();

    /**
     * 正在监听的 key 集合
     */
    private final Set<String> watchingKeySet = new ConcurrentHashSet<>();
    private final Set<Watch.Watcher> watchers = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean destroyed = new AtomicBoolean(false);
    private ScheduledExecutorService heartbeatExecutor;
    private ScheduledFuture<?> heartbeatTask;


    @Override
    public void init(RegistryConfig registryConfig) {
        destroyed.set(false);
        client = Client.builder()
                .endpoints(registryConfig.getAddress())
                .connectTimeout(Duration.ofMillis(registryConfig.getTimeout()))
                .build();
        kvClient = client.getKVClient();
        heartBeat();
    }

    @Override
    public void register(ServiceMetaInfo serviceMetaInfo) throws Exception {
        if (destroyed.get()) {
            throw new IllegalStateException("Etcd 注册中心已销毁");
        }
        synchronized (registrationLock) {
            Lease leaseClient = client.getLeaseClient();
            long leaseId = leaseClient.grant(30).get().getID();
            String registerKey = ETCD_ROOT_PATH + serviceMetaInfo.getServiceNodeKey();
            ByteSequence key = ByteSequence.from(registerKey, StandardCharsets.UTF_8);
            ByteSequence value = ByteSequence.from(
                    JSONUtil.toJsonStr(serviceMetaInfo), StandardCharsets.UTF_8);
            PutOption putOption = PutOption.builder().withLeaseId(leaseId).build();
            kvClient.put(key, value, putOption).get();
            localRegisterNodeKeySet.add(registerKey);
            pendingRemovalNodeKeySet.remove(registerKey);
        }
    }

    @Override
    public void unRegister(ServiceMetaInfo serviceMetaInfo) {
        String registerKey = ETCD_ROOT_PATH + serviceMetaInfo.getServiceNodeKey();
        synchronized (registrationLock) {
            // 先移出续期集合，再等待删除完成，避免冷静期内被心跳重新注册。
            localRegisterNodeKeySet.remove(registerKey);
            try {
                if (kvClient != null) {
                    kvClient.delete(ByteSequence.from(registerKey, StandardCharsets.UTF_8)).get();
                }
                pendingRemovalNodeKeySet.remove(registerKey);
            } catch (Exception exception) {
                // 不恢复心跳资格，但在第四阶段关闭客户端前再次尝试删除。
                pendingRemovalNodeKeySet.add(registerKey);
                throw new IllegalStateException(registerKey + " 节点删除失败", exception);
            }
        }
    }

    @Override
    public List<ServiceMetaInfo> serviceDiscovery(String serviceKey) {
        // 先从本地缓存中取服务
        List<ServiceMetaInfo> serviceMetaInfoList = registryServiceCache.readCache();
        if(serviceMetaInfoList != null){
            return serviceMetaInfoList;
        }

        // 前缀搜索，结尾一定要加 '/'
        String searchPrefix = ETCD_ROOT_PATH + serviceKey + "/";

        try {
            // 前缀查询
            GetOption getOption = GetOption.builder().isPrefix(true).build();
            List<KeyValue> keyValues = kvClient.get(
                            ByteSequence.from(searchPrefix, StandardCharsets.UTF_8),
                            getOption)
                    .get()
                    .getKvs();
            // 解析服务信息
            List<ServiceMetaInfo> nowServiceMetaInfoList = keyValues.stream()
                    .map(keyValue -> {
                        String key = keyValue.getKey().toString(StandardCharsets.UTF_8);
                        watch(key);
                        String value = keyValue.getValue().toString(StandardCharsets.UTF_8);
                        return JSONUtil.toBean(value, ServiceMetaInfo.class);
                    })
                    .collect(Collectors.toList());

            registryServiceCache.writeCache(nowServiceMetaInfoList);
            return nowServiceMetaInfoList;

        } catch (Exception e) {
            throw new RuntimeException("获取服务列表失败", e);
        }
    }

    @Override
    public void destroy() {
        if (!destroyed.compareAndSet(false, true)) {
            return;
        }
        if (heartbeatTask != null) {
            heartbeatTask.cancel(false);
            heartbeatTask = null;
        }
        if (heartbeatExecutor != null) {
            heartbeatExecutor.shutdownNow();
            heartbeatExecutor = null;
        }
        synchronized (registrationLock) {
            Set<String> keysToDelete = ConcurrentHashMap.newKeySet();
            keysToDelete.addAll(localRegisterNodeKeySet);
            keysToDelete.addAll(pendingRemovalNodeKeySet);
            for (String key : keysToDelete) {
                try {
                    if (kvClient != null) {
                        kvClient.delete(ByteSequence.from(key, StandardCharsets.UTF_8)).get();
                    }
                } catch (Exception exception) {
                    System.err.println(key + " 节点删除失败: " + exception.getMessage());
                }
            }
            localRegisterNodeKeySet.clear();
            pendingRemovalNodeKeySet.clear();
        }
        for (Watch.Watcher watcher : watchers) {
            try {
                watcher.close();
            } catch (Exception ignored) {
                // 继续释放其余资源。
            }
        }
        watchers.clear();
        watchingKeySet.clear();
        registryServiceCache.clearCache();

        if (kvClient != null) {
            kvClient.close();
            kvClient = null;
        }
        if (client != null) {
            client.close();
            client = null;
        }
    }

    /**
     * 维护注册的key集合
     */

    @Override
    public void heartBeat() {
        if (heartbeatTask != null && !heartbeatTask.isDone()) {
            return;
        }
        heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "rpc-etcd-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        heartbeatTask = heartbeatExecutor.scheduleWithFixedDelay(() -> {
            if (destroyed.get()) {
                return;
            }
            for (String key : localRegisterNodeKeySet) {
                synchronized (registrationLock) {
                    if (!localRegisterNodeKeySet.contains(key) || destroyed.get()) {
                        continue;
                    }
                    try {
                        List<KeyValue> keyValues = kvClient.get(ByteSequence.from(key, StandardCharsets.UTF_8))
                                .get()
                                .getKvs();
                        if(CollUtil.isEmpty(keyValues)){
                            continue;
                        }
                        KeyValue keyValue = keyValues.get(0);
                        String value = keyValue.getValue().toString(StandardCharsets.UTF_8);
                        ServiceMetaInfo serviceMetaInfo = JSONUtil.toBean(value, ServiceMetaInfo.class);
                        register(serviceMetaInfo);
                    } catch (Exception exception) {
                        System.err.println("Etcd 心跳续期失败: " + exception.getMessage());
                    }
                }
            }
        }, 10L, 10L, TimeUnit.SECONDS);
    }

    /**
     * 监听（消费端）
     *
     * @param serviceNodeKey
     */
    @Override
    public void watch(String serviceNodeKey) {
        Watch watchClient = client.getWatchClient();
        // 之前未被监听，开启监听
        boolean newWatch = watchingKeySet.add(serviceNodeKey);
        if (newWatch) {
            Watch.Watcher watcher = watchClient.watch(
                    ByteSequence.from(serviceNodeKey, StandardCharsets.UTF_8), response -> {
                for (WatchEvent event : response.getEvents()) {
                    switch (event.getEventType()) {
                        // key 删除时触发
                        case DELETE:
                            // 清理注册服务缓存
                            registryServiceCache.clearCache();
                            break;
                        case PUT:
                            // 包括序列化器和协议版本在内的服务元数据可能发生变化。
                            registryServiceCache.clearCache();
                            break;
                        default:
                            break;
                    }
                }
            });
            watchers.add(watcher);
        }
    }

}
