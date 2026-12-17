package provider;


import cn.hutool.core.net.NetUtil;
import common.service.UserService;
import common.protobuf.GetUserRequest;
import common.protobuf.GetUserResponse;
import common.protobuf.UserServiceProto;
import com.google.protobuf.Descriptors;
import config.RegistryConfig;
import config.RpcApplication;
import config.RpcConfig;
import config.ConfigChangeWatcher;
import model.ServiceMetaInfo;
import lifecycle.ProviderShutdownManager;
import protocol.ProtocolNegotiator;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.ProtobufServiceRegistry;
import registry.LocalRegistry;
import registry.Registry;
import registry.RegistryFactory;
import server.HttpServer;
import server.VertxHttpServer;
import server.VertxTcpServer;

public class ProviderExample {

    private static final Descriptors.MethodDescriptor GET_USER_METHOD =
            UserServiceProto.getDescriptor()
                    .findServiceByName("UserService")
                    .findMethodByName("GetUser");
    private static final String PROTOBUF_USER_SERVICE =
            GET_USER_METHOD.getService().getFullName();

    public static void main(String[] args) {
        // RPC 框架初始化
        RpcApplication.init();
        // 注册服务
        String serviceName = UserService.class.getName();
        // 本地注册
        LocalRegistry.register(serviceName, UserServiceImpl.class);
        // Protobuf 跨语言模式使用显式处理器表，不从网络请求中接收 Java Class。
        ProtobufServiceRegistry.register(
                GET_USER_METHOD,
                GetUserRequest.getDefaultInstance(),
                GetUserResponse.getDefaultInstance(),
                request -> GetUserResponse.newBuilder()
                        .setName(request.getName())
                        .build());

        // 启动 TCP 服务
        RpcConfig rpcConfig = RpcApplication.getRpcConfig();
        VertxTcpServer vertxTcpServer = new VertxTcpServer();
        vertxTcpServer.doStart(rpcConfig.getServerPort());
        // 记录当前服务器实例用于热应用
        ConfigChangeWatcher.setServer(vertxTcpServer);

        // 服务启动后再注册到注册中心（避免未启动或端口冲突时注册无效地址）
        RegistryConfig registryConfig = rpcConfig.getRegistryConfig();
        Registry registry = RegistryFactory.getInstance(registryConfig.getRegistry());
        ServiceMetaInfo serviceMetaInfo = new ServiceMetaInfo();
        serviceMetaInfo.setServiceName(serviceName);
        serviceMetaInfo.setServiceHost(rpcConfig.getServerHost());
        serviceMetaInfo.setServicePort(rpcConfig.getServerPort());
        ProtocolNegotiator.applyProviderCapabilities(serviceMetaInfo, rpcConfig);
        try {
            registry.register(serviceMetaInfo);
            ProviderShutdownManager.getInstance().trackRegisteredService(serviceMetaInfo);

            ServiceMetaInfo protobufServiceMetaInfo = new ServiceMetaInfo();
            protobufServiceMetaInfo.setServiceName(PROTOBUF_USER_SERVICE);
            protobufServiceMetaInfo.setServiceHost(rpcConfig.getServerHost());
            protobufServiceMetaInfo.setServicePort(rpcConfig.getServerPort());
            ProtobufProtocolSupport.applyProviderCapabilities(protobufServiceMetaInfo);
            registry.register(protobufServiceMetaInfo);
            ProviderShutdownManager.getInstance().trackRegisteredService(protobufServiceMetaInfo);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
