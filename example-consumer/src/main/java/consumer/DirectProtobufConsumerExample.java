package consumer;

import common.protobuf.GetUserRequest;
import common.protobuf.GetUserResponse;
import common.protobuf.UserServiceProto;
import com.google.protobuf.Descriptors;
import config.RpcApplication;
import config.RpcConfig;
import model.ServiceMetaInfo;
import protocol.protobuf.ProtobufProtocolSupport;
import server.tcp.VertxProtobufClient;

/**
 * 不依赖注册中心的 Protobuf Java 直连消费者，用于快速验证网络调用。
 */
public class DirectProtobufConsumerExample {

    private static final Descriptors.MethodDescriptor GET_USER_METHOD =
            UserServiceProto.getDescriptor()
                    .findServiceByName("UserService")
                    .findMethodByName("GetUser");

    public static void main(String[] args) throws Exception {
        String host = System.getProperty("rpc.host", "127.0.0.1");
        int port = Integer.parseInt(System.getProperty("rpc.port", "8087"));
        RpcConfig config = new RpcConfig();
        config.setServerHost(host);
        config.setServerPort(port);
        RpcApplication.initLocal(config);

        ServiceMetaInfo provider = new ServiceMetaInfo();
        provider.setServiceName(GET_USER_METHOD.getService().getFullName());
        provider.setServiceHost(host);
        provider.setServicePort(port);
        ProtobufProtocolSupport.applyProviderCapabilities(provider);

        try {
            GetUserRequest request = GetUserRequest.newBuilder()
                    .setName("java-client")
                    .build();
            GetUserResponse response = VertxProtobufClient.doRequest(
                    provider,
                    GET_USER_METHOD.getService().getFullName(),
                    GET_USER_METHOD.getName(),
                    request,
                    GetUserResponse.getDefaultInstance());
            System.out.println("Protobuf response: " + response.getName());
        } finally {
            VertxProtobufClient.shutdown().get();
        }
    }
}
