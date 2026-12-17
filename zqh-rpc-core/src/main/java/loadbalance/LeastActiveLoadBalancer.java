package loadbalance;

import model.ServiceMetaInfo;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 最少活跃数优先负载均衡器：优先将请求路由到当前在途并发数（活跃数）最少的服务实例；
 * 当多个实例活跃数相同时，在其中随机选取一个，避免高并发下流量集中打到同一节点。
 */
public class LeastActiveLoadBalancer implements LoadBalancer {

    @Override
    public ServiceMetaInfo select(Map<String, Object> requestParams,
                                  List<ServiceMetaInfo> serviceMetaInfoList) {
        if (serviceMetaInfoList == null || serviceMetaInfoList.isEmpty()) {
            return null;
        }
        int size = serviceMetaInfoList.size();
        if (size == 1) {
            return serviceMetaInfoList.get(0);
        }

        int minActive = Integer.MAX_VALUE;
        int leastCount = 0;
        int[] leastIndexes = new int[size];

        for (int i = 0; i < size; i++) {
            ServiceMetaInfo candidate = serviceMetaInfoList.get(i);
            int active = ActiveRequestCounter.getActiveCount(candidate);
            if (active < minActive) {
                minActive = active;
                leastCount = 1;
                leastIndexes[0] = i;
            } else if (active == minActive) {
                leastIndexes[leastCount++] = i;
            }
        }

        if (leastCount == 1) {
            return serviceMetaInfoList.get(leastIndexes[0]);
        }
        int chosen = ThreadLocalRandom.current().nextInt(leastCount);
        return serviceMetaInfoList.get(leastIndexes[chosen]);
    }
}
