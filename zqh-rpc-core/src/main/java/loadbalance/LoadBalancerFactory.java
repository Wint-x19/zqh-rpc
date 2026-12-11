package loadbalance;

import spi.SpiLoader;

public class LoadBalancerFactory {
    static{
        SpiLoader.load(LoadBalancer.class);
    }
    private static final LoadBalancer DEFAULT_LOAD_BALANCER = new RoundRobinLoadBalancer();

    public static LoadBalancer getInstance(String loadBalancerName){
        return SpiLoader.getInstance(LoadBalancer.class, loadBalancerName);
    }

}
