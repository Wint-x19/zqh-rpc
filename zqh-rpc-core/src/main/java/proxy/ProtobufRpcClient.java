package proxy;

import cn.hutool.core.collection.CollUtil;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import config.RpcApplication;
import config.RpcConfig;
import constant.RpcConstant;
import filter.consumer.ConsumerFilterContext;
import filter.consumer.ConsumerFilterPipeline;
import loadbalance.LoadBalancer;
import loadbalance.LoadBalancerFactory;
import model.ServiceMetaInfo;
import protocol.RpcCallMode;
import registry.Registry;
import registry.RegistryFactory;
import retry.RetryStrategy;
import retry.RetryStrategyFactory;
import server.tcp.VertxProtobufClient;

import java.util.List;
import java.util.concurrent.ExecutionException;

/**
 * Protobuf 跨语言高层客户端：服务发现 -> 统一消费端治理责任链 -> Protobuf TCP 请求。
 */
public final class ProtobufRpcClient {

    private ProtobufRpcClient() {
    }

    public static <Resp extends Message> Resp call(
            Descriptors.MethodDescriptor methodDescriptor,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        return call(methodDescriptor, request, responsePrototype, false);
    }

    public static <Resp extends Message> Resp call(
            Descriptors.MethodDescriptor methodDescriptor,
            Message request,
            Resp responsePrototype,
            boolean idempotent) throws InterruptedException, ExecutionException {
        if (methodDescriptor == null || request == null || responsePrototype == null) {
            throw new IllegalArgumentException("方法描述、请求和响应原型不能为空");
        }
        String requestType = request.getDescriptorForType().getFullName();
        String responseType = responsePrototype.getDescriptorForType().getFullName();
        if (!methodDescriptor.getInputType().getFullName().equals(requestType)
                || !methodDescriptor.getOutputType().getFullName().equals(responseType)) {
            throw new IllegalArgumentException("请求/响应类型与 Protobuf 方法描述不一致");
        }
        return call(
                methodDescriptor.getService().getFullName(),
                methodDescriptor.getName(),
                request,
                responsePrototype,
                idempotent);
    }

    public static <Resp extends Message> Resp call(
            String service,
            String method,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        return call(service, method, request, responsePrototype, false);
    }

    public static <Resp extends Message> Resp call(
            String service,
            String method,
            Message request,
            Resp responsePrototype,
            boolean idempotent) throws InterruptedException, ExecutionException {
        RpcConfig config = RpcApplication.getRpcConfig();
        Registry registry = RegistryFactory.getInstance(config.getRegistryConfig().getRegistry());

        ServiceMetaInfo query = new ServiceMetaInfo();
        query.setServiceName(service);
        query.setServiceVersion(RpcConstant.DEFAULT_SERVICE_VERSION);
        List<ServiceMetaInfo> discovered = registry.serviceDiscovery(query.getServiceKey());
        if (CollUtil.isEmpty(discovered)) {
            throw new IllegalStateException("没有可用的 Protobuf 服务: " + service);
        }

        LoadBalancer loadBalancer = LoadBalancerFactory.getInstance(config.getLoadBalancer());
        RetryStrategy retryStrategy = RetryStrategyFactory.getInstance(config.getRetryStrategy());
        ConsumerFilterContext context = new ConsumerFilterContext(
                RpcCallMode.PROTOBUF,
                service,
                method,
                0L,
                idempotent,
                config,
                discovered,
                loadBalancer,
                retryStrategy);
        try {
            return ConsumerFilterPipeline.invoke(
                    context,
                    invocation -> VertxProtobufClient.doRequest(
                            invocation.getSelectedInstance(),
                            service,
                            method,
                            request,
                            responsePrototype,
                            invocation.getDeadlineEpochMillis()));
        } catch (InterruptedException | ExecutionException | RuntimeException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new ExecutionException("Protobuf RPC 调用失败", exception);
        }
    }
}
