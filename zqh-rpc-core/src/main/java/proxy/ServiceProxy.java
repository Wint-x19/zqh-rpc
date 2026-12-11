package proxy;


import cn.hutool.core.collection.CollUtil;
import config.RpcApplication;
import config.RpcConfig;
import constant.RpcConstant;
import filter.consumer.ConsumerFilterContext;
import filter.consumer.ConsumerFilterPipeline;
import loadbalance.LoadBalancer;
import loadbalance.LoadBalancerFactory;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import protocol.annotation.RpcIdempotent;
import registry.Registry;
import registry.RegistryFactory;
import retry.RetryStrategy;
import retry.RetryStrategyFactory;
import tolerant.TolerantStrategy;
import tolerant.TolerantStrategyFactory;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.util.List;

/**
 * 服务代理（JDK 动态代理）
 */
public class ServiceProxy implements InvocationHandler {

    /**
     * 调用代理
     *
     * @return
     * @throws Throwable
     */
    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        RpcConfig rpcConfig = RpcApplication.getRpcConfig();
        // 构造请求
        String serviceName = method.getDeclaringClass().getName();
        long timeoutMillis = rpcConfig.getRequestTimeoutMillis() > 0L
                ? rpcConfig.getRequestTimeoutMillis() : 5000L;
        long now = System.currentTimeMillis();
        RpcRequest rpcRequest = RpcRequest.builder()
                .serviceName(serviceName)
                .methodName(method.getName())
                .parameterTypes(method.getParameterTypes())
                .args(args)
                .deadlineEpochMillis(now > Long.MAX_VALUE - timeoutMillis
                        ? Long.MAX_VALUE : now + timeoutMillis)
                .idempotent(method.isAnnotationPresent(RpcIdempotent.class))
                .build();
        try {
            // 发现服务
            Registry registry = RegistryFactory.getInstance(rpcConfig.getRegistryConfig().getRegistry());
            ServiceMetaInfo serviceMetaInfo = new ServiceMetaInfo();
            serviceMetaInfo.setServiceName(serviceName);
            serviceMetaInfo.setServiceVersion(RpcConstant.DEFAULT_SERVICE_VERSION);
            List<ServiceMetaInfo> serviceMetaInfoList = registry.serviceDiscovery(serviceMetaInfo.getServiceKey());
            if(CollUtil.isEmpty(serviceMetaInfoList)){
                throw new RuntimeException("没有可用服务");
            }
            LoadBalancer loadBalancer = LoadBalancerFactory.getInstance(rpcConfig.getLoadBalancer());
            RetryStrategy retryStrategy = RetryStrategyFactory.getInstance(rpcConfig.getRetryStrategy());
            ConsumerFilterContext context = new ConsumerFilterContext(
                    rpcRequest, rpcConfig, serviceMetaInfoList, loadBalancer, retryStrategy);
            RpcResponse rpcResponse = ConsumerFilterPipeline.invoke(
                    context,
                    invocation -> server.tcp.VertxTcpClient.doRequest(
                            invocation.getRequest(), invocation.getSelectedInstance()));
            return rpcResponse.getData();

        } catch (Exception e) {
            TolerantStrategy tolerantStrategy = TolerantStrategyFactory.getInstance(rpcConfig.getTolerantStrategy());
            RpcResponse rpcResponse = tolerantStrategy.doTolerant(null, e);
            return rpcResponse.getData();
        }
    }
}
