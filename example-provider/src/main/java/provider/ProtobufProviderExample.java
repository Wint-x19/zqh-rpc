package provider;

import common.protobuf.GetUserRequest;
import common.protobuf.GetUserResponse;
import common.protobuf.UserServiceProto;
import com.google.protobuf.Descriptors;
import config.ConfigChangeWatcher;
import config.RpcApplication;
import config.RpcConfig;
import lifecycle.ProviderShutdownManager;
import protocol.protobuf.ProtobufServiceRegistry;
import server.VertxTcpServer;

/**
 * 不依赖注册中心的 Protobuf 演示服务，便于直接使用 Python 客户端验证跨语言调用。
 */
public class ProtobufProviderExample {

    private static final Descriptors.MethodDescriptor GET_USER_METHOD =
            UserServiceProto.getDescriptor()
                    .findServiceByName("UserService")
                    .findMethodByName("GetUser");

    public static void main(String[] args) {
        int port = Integer.parseInt(System.getProperty("rpc.port", "8087"));
        RpcConfig config = new RpcConfig();
        config.setServerPort(port);
        RpcApplication.initLocal(config);

        ProtobufServiceRegistry.register(
                GET_USER_METHOD,
                GetUserRequest.getDefaultInstance(),
                GetUserResponse.getDefaultInstance(),
                request -> GetUserResponse.newBuilder()
                        .setName(request.getName())
                        .build());

        VertxTcpServer server = new VertxTcpServer();
        server.doStart(port);
        ConfigChangeWatcher.setServer(server);
        ProviderShutdownManager.getInstance().installShutdownHook();
    }
}
