package loadbalance;

import model.ServiceMetaInfo;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 一致性哈希负载均衡器：使用 FNV-1a 散列、160 个虚拟节点，并按当前候选节点拓扑签名缓存哈希环，
 * 既避免热路径重复构建 TreeMap，又保证已熔断/下线节点不会残留在环上。
 */
public class ConsistentHashLoadBalancer implements LoadBalancer {

    private static final int VIRTUAL_NODE_NUM = 160;
    private static final int MAX_CACHED_RINGS = 128;

    private final Map<String, TreeMap<Integer, ServiceMetaInfo>> ringCache =
            new ConcurrentHashMap<>();

    @Override
    public ServiceMetaInfo select(Map<String, Object> requestParams,
                                  List<ServiceMetaInfo> serviceMetaInfoList) {
        if (serviceMetaInfoList == null || serviceMetaInfoList.isEmpty()) {
            return null;
        }
        String topologyKey = buildTopologyKey(serviceMetaInfoList);
        TreeMap<Integer, ServiceMetaInfo> virtualNodes = ringCache.get(topologyKey);
        if (virtualNodes == null) {
            virtualNodes = buildRing(serviceMetaInfoList);
            if (ringCache.size() >= MAX_CACHED_RINGS) {
                ringCache.clear();
            }
            ringCache.putIfAbsent(topologyKey, virtualNodes);
        }
        int hash = fnv1a32(String.valueOf(requestParams));
        Map.Entry<Integer, ServiceMetaInfo> entry = virtualNodes.ceilingEntry(hash);
        if (entry == null) {
            entry = virtualNodes.firstEntry();
        }
        return entry.getValue();
    }

    private static String buildTopologyKey(List<ServiceMetaInfo> instances) {
        StringBuilder builder = new StringBuilder(instances.size() * 32);
        for (int i = 0; i < instances.size(); i++) {
            if (i > 0) {
                builder.append('|');
            }
            builder.append(instances.get(i).getServiceNodeKey());
        }
        return builder.toString();
    }

    private static TreeMap<Integer, ServiceMetaInfo> buildRing(List<ServiceMetaInfo> instances) {
        TreeMap<Integer, ServiceMetaInfo> ring = new TreeMap<>();
        for (ServiceMetaInfo serviceMetaInfo : instances) {
            String nodeKey = serviceMetaInfo.getServiceNodeKey();
            for (int i = 0; i < VIRTUAL_NODE_NUM; i++) {
                int hash = fnv1a32(nodeKey + "#" + i);
                ring.put(hash, serviceMetaInfo);
            }
        }
        return ring;
    }

    private static int fnv1a32(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        int hash = 0x811c9dc5;
        for (byte b : bytes) {
            hash ^= (b & 0xff);
            hash *= 0x01000193;
        }
        return hash;
    }
}
