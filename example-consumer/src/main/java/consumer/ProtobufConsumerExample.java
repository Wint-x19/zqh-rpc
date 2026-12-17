package consumer;

import common.protobuf.GetUserRequest;
import common.protobuf.GetUserResponse;
import common.protobuf.UserServiceProto;
import com.google.protobuf.Descriptors;
import config.RpcApplication;
import proxy.ProtobufRpcClient;
import registry.Registry;
import registry.RegistryFactory;
import server.tcp.VertxProtobufClient;

/**
 * Wheel-RPC Protobuf Java 消费端。Python 示例使用完全相同的线格式。
 */
public class ProtobufConsumerExample {

    private static final Descriptors.MethodDescriptor GET_USER_METHOD =
            UserServiceProto.getDescriptor()
                    .findServiceByName("UserService")
                    .findMethodByName("GetUser");

    public static void main(String[] args) throws Exception {
        ConsumerBootstrap.init();
        try {
            GetUserRequest request = GetUserRequest.newBuilder()
                    .setName("zqh-protobuf")
                    .build();
            GetUserResponse response = ProtobufRpcClient.call(
                    GET_USER_METHOD,
                    request,
                    GetUserResponse.getDefaultInstance());
            System.out.println("Protobuf response: " + response.getName());
        } finally {
            try {
                Registry registry = RegistryFactory.getInstance(
                        RpcApplication.getRpcConfig().getRegistryConfig().getRegistry());
                registry.destroy();
            } finally {
                VertxProtobufClient.shutdown().get();
            }
        }
    }
}
