package loadbalance;


public interface LoadBalancerKeys {

    /**
     * 轮询
     */
    String ROUND_ROBIN = "roundRobin";

    String RANDOM = "random";

    String CONSISTENT_HASH = "consistentHash";

    /**
     * 最少活跃数优先
     */
    String LEAST_ACTIVE = "leastActive";

}
